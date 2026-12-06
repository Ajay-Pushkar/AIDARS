import hashlib
import math
import os
import re
import shutil
import subprocess
import tempfile
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
import zipfile
from typing import Any, Dict, List, Optional, Sequence, Tuple

from aidars.adapters.base import ApplicationAdapter
from aidars.distributed.models import ExecutionSpec, OutputVerificationPolicy, WorkloadSpec, WorkerResourceProfile
from aidars.distributed.runtime import resolve_executable_path

VIDEO_MEDIA_EXTS = (".mp4", ".mov", ".mkv", ".mxf", ".avi")
IMAGE_SEQ_EXTS = (".png", ".exr", ".dpx", ".tif", ".tiff", ".jpg", ".jpeg")

_PRINTF_SEQ_RE = re.compile(r"%(?:0?(\d+))?d")
_FRAME_NAME_RE = re.compile(r"^(.*?)(\d+)(\.(?:png|exr|dpx|tiff?|jpe?g))$", re.IGNORECASE)
_XML_PATH_KEYS = frozenset({
    "filepath",
    "path",
    "sourcepath",
    "mediapath",
    "clippath",
    "proxymediapath",
    "src",
    "href",
    "url",
    "uri",
    "file",
    "location",
    "filename",
})
_XML_PATH_TAGS = _XML_PATH_KEYS | frozenset({"clip", "mediaref", "media", "asset"})


def _strip_xml_ns(name: str) -> str:
    if "}" in name:
        return name.rsplit("}", 1)[1].lower()
    return name.lower()


def _looks_like_media_ref(value: str) -> bool:
    s = value.strip().split("?", 1)[0].split("#", 1)[0].lower()
    if s.endswith(VIDEO_MEDIA_EXTS) or s.endswith(IMAGE_SEQ_EXTS):
        return True
    if _PRINTF_SEQ_RE.search(s) and any(ext in s for ext in IMAGE_SEQ_EXTS):
        return True
    return False


def _is_safe_zip_member_name(name: str) -> bool:
    if not name or name.endswith(("/", "\\")):
        return False
    if name.startswith(("/", "\\")):
        return False
    parts = [p for p in re.split(r"[/\\]+", name) if p != ""]
    if not parts:
        return False
    if any(p in ("..", ".") for p in parts):
        if ".." in parts:
            return False
    if ":" in parts[0]:
        return False
    return True


def _safe_extract_zip_member(
    zf: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    extract_dir: str,
) -> Optional[str]:
    if info.is_dir() or not _is_safe_zip_member_name(info.filename):
        return None
    parts = [p for p in re.split(r"[/\\]+", info.filename) if p not in ("", ".")]
    if not parts or ".." in parts or ":" in parts[0]:
        return None
    dest_dir = os.path.realpath(extract_dir)
    dest_path = os.path.realpath(os.path.join(dest_dir, *parts))
    try:
        common = os.path.commonpath([dest_dir, dest_path])
    except ValueError:
        return None
    if common != dest_dir or dest_path == dest_dir:
        return None
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    with zf.open(info, "r") as src, open(dest_path, "wb") as dst:
        shutil.copyfileobj(src, dst)
    return dest_path


_PRINTF_PRESERVE_UNQUOTE_RE = re.compile(
    r"%(0\d+d|1\d+d|[1-9]d(?![0-9A-Fa-f])|d(?![0-9A-Fa-f]))"
    r"|((?:%(?!(?:0\d+d|1\d+d|[1-9]d(?![0-9A-Fa-f])|d(?![0-9A-Fa-f])))[0-9A-Fa-f]{2})+)"
)


def _unquote_printf_preserving(text: str) -> str:
    if "%" not in text:
        return text
    if not _PRINTF_SEQ_RE.search(text):
        return urllib.parse.unquote(text)
    return _PRINTF_PRESERVE_UNQUOTE_RE.sub(
        lambda m: (
            f"%{m.group(1)}"
            if m.group(1) is not None
            else urllib.parse.unquote(m.group(2))
        ),
        text,
    )


def _normalize_media_candidate_path(raw_value: str) -> str:
    val = raw_value.strip()
    if not val:
        return ""
    parsed = urllib.parse.urlparse(val)
    if parsed.scheme.lower() == "file":
        path_part = _unquote_printf_preserving(parsed.path or "")
        netloc = _unquote_printf_preserving(parsed.netloc or "")
        if netloc and netloc.lower() != "localhost":
            if len(netloc) == 2 and netloc[1] == ":" and netloc[0].isalpha():
                val = f"{netloc}{path_part}"
            else:
                val = f"//{netloc}{path_part}"
        else:
            if len(path_part) >= 3 and path_part[0] == "/" and path_part[2] == ":" and path_part[1].isalpha():
                path_part = path_part[1:]
            val = path_part
    elif "%" in val:
        val = _unquote_printf_preserving(val)

    if os.name == "nt":
        return val.replace("/", "\\")
    return val.replace("\\", "/")


def _expand_printf_sequence(pattern_path: str) -> Optional[Dict[str, Any]]:
    m = _PRINTF_SEQ_RE.search(pattern_path)
    if not m:
        return None
    seq_dir = os.path.dirname(pattern_path) or "."
    base_pattern = os.path.basename(pattern_path)
    bm = _PRINTF_SEQ_RE.search(base_pattern)
    if not bm:
        return None
    regex_str = "^" + re.escape(base_pattern[: bm.start()]) + r"(\d+)" + re.escape(base_pattern[bm.end() :]) + "$"
    try:
        name_re = re.compile(regex_str, re.IGNORECASE)
    except re.error:
        return None
    frame_pairs: List[Tuple[int, str]] = []
    if os.path.isdir(seq_dir):
        for fname in sorted(os.listdir(seq_dir)):
            fm = name_re.match(fname)
            if fm:
                full = os.path.join(seq_dir, fname)
                if os.path.isfile(full):
                    frame_pairs.append((int(fm.group(1)), full))
    frame_pairs.sort(key=lambda item: item[0])
    return {
        "path": pattern_path,
        "is_image_sequence": True,
        "start_number": frame_pairs[0][0] if frame_pairs else None,
        "frame_count": len(frame_pairs) if frame_pairs else None,
        "frame_files": [p[1] for p in frame_pairs],
    }


def _collect_xml_media_candidates(root: ET.Element) -> List[str]:
    candidates: List[str] = []
    seen = set()
    for elem in root.iter():
        for attr_key, attr_val in elem.attrib.items():
            if not attr_val or not attr_val.strip():
                continue
            if _strip_xml_ns(attr_key) in _XML_PATH_KEYS or _looks_like_media_ref(attr_val):
                cleaned = attr_val.strip()
                if cleaned not in seen:
                    seen.add(cleaned)
                    candidates.append(cleaned)
        if elem.text and elem.text.strip():
            text_val = elem.text.strip()
            if _strip_xml_ns(elem.tag) in _XML_PATH_TAGS or _looks_like_media_ref(text_val):
                if text_val not in seen:
                    seen.add(text_val)
                    candidates.append(text_val)
    return candidates


def _resolve_xml_media_candidate(
    raw_val: str,
    drp_dir: str,
    zf: zipfile.ZipFile,
    get_extract_dir,
) -> Optional[Dict[str, Any]]:
    norm_p = _normalize_media_candidate_path(raw_val)
    if not norm_p:
        return None
    lower_check = norm_p.lower()
    is_printf = bool(_PRINTF_SEQ_RE.search(norm_p)) and any(ext in lower_check for ext in IMAGE_SEQ_EXTS)
    is_video = lower_check.endswith(VIDEO_MEDIA_EXTS)
    is_image = lower_check.endswith(IMAGE_SEQ_EXTS)
    if not (is_video or is_image or is_printf):
        return None

    is_windows_abs = bool(re.match(r"^[A-Za-z]:[\\/]", norm_p)) or norm_p.startswith("\\\\")
    search_paths: List[str] = []
    if os.path.isabs(norm_p) or is_windows_abs:
        search_paths.append(os.path.normpath(norm_p))
    else:
        search_paths.extend([
            os.path.normpath(os.path.join(drp_dir, norm_p)),
            os.path.normpath(os.path.join(drp_dir, "Media", norm_p)),
            os.path.normpath(os.path.join(drp_dir, "MediaFiles", norm_p)),
        ])

    for cand_path in search_paths:
        if is_printf:
            seq_info = _expand_printf_sequence(cand_path)
            if seq_info and seq_info["frame_files"]:
                return seq_info
        elif os.path.isfile(cand_path):
            return {
                "path": cand_path,
                "is_image_sequence": False,
                "start_number": None,
                "frame_count": None,
                "frame_files": [],
            }

    # Check if the XML reference points to an entry inside the .drp ZIP archive
    if not (os.path.isabs(norm_p) or is_windows_abs):
        rel_posix = norm_p.replace("\\", "/")
        while rel_posix.startswith("./"):
            rel_posix = rel_posix[2:]
        zip_lookup = {name.replace("\\", "/"): name for name in zf.namelist()}
        matched_name = zip_lookup.get(rel_posix)
        if matched_name is None:
            for z_posix, orig_name in zip_lookup.items():
                if z_posix.lower() == rel_posix.lower():
                    matched_name = orig_name
                    break
        if matched_name is not None:
            info = zf.getinfo(matched_name)
            extracted = _safe_extract_zip_member(zf, info, get_extract_dir())
            if extracted:
                return {
                    "path": extracted,
                    "is_image_sequence": False,
                    "start_number": None,
                    "frame_count": None,
                    "frame_files": [],
                }
    return None


def _inspect_davinci_or_video_input(input_path: str) -> Dict[str, Any]:
    """Inspect a video file, printf sequence, .drp archive, or .dra directory."""
    empty_result: Dict[str, Any] = {
        "path": input_path,
        "is_image_sequence": False,
        "start_number": None,
        "frame_count": None,
        "frame_files": [],
    }
    if not input_path:
        return empty_result

    # Direct printf image sequence pattern (e.g. frame_%04d.png)
    if _PRINTF_SEQ_RE.search(input_path) and not os.path.exists(input_path):
        expanded = _expand_printf_sequence(input_path)
        if expanded is not None:
            return expanded

    # Directory archive .dra (or any directory)
    if os.path.isdir(input_path):
        first_video: Optional[str] = None
        first_sequence: Optional[Dict[str, Any]] = None
        first_still: Optional[str] = None
        nested_drps: List[str] = []

        for root, dirs, files in os.walk(input_path):
            dirs[:] = sorted(dirs)
            sorted_files = sorted(files)

            dir_seq_groups: Dict[Tuple[str, str], List[Tuple[str, int, str, str]]] = {}
            for file in sorted_files:
                lower_file = file.lower()
                full_path = os.path.join(root, file)
                if lower_file.endswith(VIDEO_MEDIA_EXTS):
                    if first_video is None:
                        first_video = full_path
                elif lower_file.endswith(".drp"):
                    nested_drps.append(full_path)
                elif lower_file.endswith(IMAGE_SEQ_EXTS):
                    if first_still is None:
                        first_still = full_path
                    fm = _FRAME_NAME_RE.match(file)
                    if fm:
                        prefix, num_str, orig_ext = fm.group(1), fm.group(2), fm.group(3)
                        key = (prefix, orig_ext.lower())
                        dir_seq_groups.setdefault(key, []).append((num_str, int(num_str), orig_ext, full_path))

            if first_video is not None:
                return {
                    "path": first_video,
                    "is_image_sequence": False,
                    "start_number": None,
                    "frame_count": None,
                    "frame_files": [],
                }

            if first_sequence is None and dir_seq_groups:
                multi_groups = [
                    (key, items)
                    for key, items in sorted(dir_seq_groups.items())
                    if len(items) >= 2
                ]
                if multi_groups:
                    # Prefer the longest multi-frame sequence in this directory (tie-break deterministically)
                    (prefix, _), items = max(multi_groups, key=lambda kv: (len(kv[1]), kv[0]))
                    items_sorted = sorted(items, key=lambda it: (it[1], it[0]))
                    widths = {len(it[0]) for it in items_sorted}
                    min_width = min(widths)
                    has_leading_zero = any(len(it[0]) > 1 and it[0].startswith("0") for it in items_sorted)
                    orig_ext = items_sorted[0][2]
                    if (len(widths) == 1 and min_width > 1) or (has_leading_zero and min_width >= 2):
                        token = f"%0{min_width}d"
                    else:
                        token = "%d"
                    pattern_path = os.path.join(root, f"{prefix}{token}{orig_ext}")
                    first_sequence = {
                        "path": pattern_path,
                        "is_image_sequence": True,
                        "start_number": items_sorted[0][1],
                        "frame_count": len(items_sorted),
                        "frame_files": [it[3] for it in items_sorted],
                    }

        if first_sequence is not None:
            return first_sequence

        for drp_path in nested_drps:
            resolved = _inspect_davinci_or_video_input(drp_path)
            if resolved["path"] != drp_path and (
                resolved["is_image_sequence"] or os.path.isfile(resolved["path"])
            ):
                return resolved

        if first_still is not None:
            return {
                "path": first_still,
                "is_image_sequence": False,
                "start_number": None,
                "frame_count": 1,
                "frame_files": [first_still],
            }

        return empty_result

    # Project file .drp (ZIP archive containing project.xml / XMLs and/or embedded media)
    if input_path.lower().endswith(".drp") and os.path.isfile(input_path):
        abs_drp = os.path.abspath(input_path)
        drp_dir = os.path.dirname(abs_drp)
        extract_dir_holder: List[str] = []

        def _get_extract_dir() -> str:
            if extract_dir_holder:
                return extract_dir_holder[0]
            candidate_dir = os.path.join(drp_dir, "_drp_extracted")
            try:
                os.makedirs(candidate_dir, exist_ok=True)
                extract_dir_holder.append(candidate_dir)
            except OSError:
                fallback_dir = tempfile.mkdtemp(prefix="aidar_drp_")
                extract_dir_holder.append(fallback_dir)
            return extract_dir_holder[0]

        try:
            if zipfile.is_zipfile(abs_drp):
                with zipfile.ZipFile(abs_drp, "r") as zf:
                    names = zf.namelist()
                    xml_names = [n for n in names if n.lower().endswith(".xml")]
                    xml_names.sort(
                        key=lambda n: (
                            0 if os.path.basename(n.replace("\\", "/")).lower() == "project.xml" else 1,
                            n.replace("\\", "/").count("/"),
                            n.lower(),
                        )
                    )

                    fallback_still: Optional[Dict[str, Any]] = None
                    for xml_name in xml_names:
                        try:
                            raw_xml = zf.read(xml_name)
                            root = ET.fromstring(raw_xml)
                        except Exception:
                            continue
                        for cand in _collect_xml_media_candidates(root):
                            resolved = _resolve_xml_media_candidate(cand, drp_dir, zf, _get_extract_dir)
                            if resolved is None:
                                continue
                            if resolved["is_image_sequence"] or resolved["path"].lower().endswith(VIDEO_MEDIA_EXTS):
                                return resolved
                            if fallback_still is None:
                                fallback_still = resolved

                    if fallback_still is not None:
                        return fallback_still

                    # Fallback: embedded media directly inside the .drp ZIP archive
                    for ext_group in (VIDEO_MEDIA_EXTS, IMAGE_SEQ_EXTS):
                        for name in sorted(names):
                            if name.lower().endswith(ext_group):
                                info = zf.getinfo(name)
                                extracted = _safe_extract_zip_member(zf, info, _get_extract_dir())
                                if extracted:
                                    return {
                                        "path": extracted,
                                        "is_image_sequence": False,
                                        "start_number": None,
                                        "frame_count": None,
                                        "frame_files": [],
                                    }
        except Exception:
            pass

    return empty_result


def resolve_davinci_or_video_input(input_path: str) -> str:
    """Resolve a DaVinci Resolve .drp project file or .dra archive directory
    to the underlying playable media clip or image sequence."""
    return _inspect_davinci_or_video_input(input_path)["path"]


def resolve_ffprobe_executable(ffmpeg_executable: Optional[str] = None) -> Optional[str]:
    """Resolve ffprobe via env override, PATH, or sibling directory of ffmpeg."""
    env_bin = os.environ.get("AIDAR_FFPROBE_EXECUTABLE", "").strip()
    if env_bin:
        if os.path.isfile(env_bin):
            return env_bin
        found_env = shutil.which(env_bin)
        if found_env:
            return found_env

    found_path = shutil.which("ffprobe")
    if found_path:
        return found_path

    ffmpeg_hint = (ffmpeg_executable or os.environ.get("AIDAR_FFMPEG_EXECUTABLE") or "ffmpeg").strip()
    if os.path.isfile(ffmpeg_hint):
        resolved_ffmpeg = ffmpeg_hint
    else:
        resolved_ffmpeg = resolve_executable_path(ffmpeg_hint)
        if resolved_ffmpeg == ffmpeg_hint and not os.path.isfile(resolved_ffmpeg):
            which_ffmpeg = shutil.which(ffmpeg_hint)
            if which_ffmpeg:
                resolved_ffmpeg = which_ffmpeg

    ffmpeg_dir = os.path.dirname(resolved_ffmpeg) if resolved_ffmpeg else ""
    if ffmpeg_dir and os.path.isdir(ffmpeg_dir):
        probe_names = ("ffprobe.exe", "ffprobe") if os.name == "nt" else ("ffprobe", "ffprobe.exe")
        for probe_name in probe_names:
            cand = os.path.join(ffmpeg_dir, probe_name)
            if os.path.isfile(cand):
                return cand

    fallback = resolve_executable_path("ffprobe")
    if fallback:
        if os.path.isfile(fallback):
            return fallback
        which_fb = shutil.which(fallback)
        if which_fb:
            return which_fb
    return None


def _parse_ffprobe_duration_output(stdout: str) -> Optional[float]:
    for line in (stdout or "").splitlines():
        text = line.strip()
        if not text or text.upper() == "N/A":
            continue
        try:
            val = float(text)
        except ValueError:
            continue
        if math.isfinite(val) and val > 0.0:
            return val
    return None


def probe_video_duration(
    input_path: str,
    *,
    is_image_sequence: bool = False,
    framerate: float = 24.0,
    start_number: Optional[int] = None,
    ffmpeg_executable: Optional[str] = None,
    timeout: float = 10.0,
) -> Optional[float]:
    """Probe media duration in seconds via ffprobe, returning None on unavailability or error."""
    if not input_path:
        return None
    ffprobe_bin = resolve_ffprobe_executable(ffmpeg_executable=ffmpeg_executable)
    if not ffprobe_bin:
        return None

    if is_image_sequence:
        input_args: List[str] = ["-f", "image2", "-framerate", str(framerate)]
        if start_number is not None:
            input_args.extend(["-start_number", str(start_number)])
        input_args.extend(["-i", input_path])
    else:
        input_args = [input_path]

    base_cmd = [ffprobe_bin, "-v", "error"]
    format_cmd = [
        *base_cmd,
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        *input_args,
    ]
    try:
        proc = subprocess.run(format_cmd, capture_output=True, text=True, timeout=timeout, check=False)
    except (subprocess.TimeoutExpired, OSError, ValueError):
        return None

    if proc.returncode != 0:
        return None

    duration = _parse_ffprobe_duration_output(proc.stdout)
    if duration is not None:
        return duration

    stream_cmd = [
        *base_cmd,
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        *input_args,
    ]
    try:
        stream_proc = subprocess.run(stream_cmd, capture_output=True, text=True, timeout=timeout, check=False)
    except (subprocess.TimeoutExpired, OSError, ValueError):
        return None

    if stream_proc.returncode != 0:
        return None
    return _parse_ffprobe_duration_output(stream_proc.stdout)


def _extract_eligible_worker_profiles(
    raw_workers: Sequence[Any],
) -> List[WorkerResourceProfile]:
    eligible: List[WorkerResourceProfile] = []
    for w in raw_workers:
        if isinstance(w, dict):
            status_val = w.get("status")
            can_exec = w.get("can_execute_workloads", True)
            tags = w.get("tags") or {}
            prof_raw = w.get("resource_profile", w)
        else:
            status_val = getattr(w, "status", None)
            can_exec = getattr(w, "can_execute_workloads", True)
            tags = getattr(w, "tags", None) or {}
            prof_raw = getattr(w, "resource_profile", w)

        if isinstance(prof_raw, dict):
            if status_val is None:
                status_val = prof_raw.get("status")
            if can_exec is True and prof_raw.get("can_execute_workloads") is False:
                can_exec = False
            if not tags:
                tags = prof_raw.get("tags") or {}
            prof_dict = dict(prof_raw)
            if "worker_id" not in prof_dict and isinstance(w, dict) and "worker_id" in w:
                prof_dict["worker_id"] = w["worker_id"]
            prof = WorkerResourceProfile.model_validate(prof_dict)
        elif prof_raw is None and not isinstance(w, dict):
            ram_total = max(1, int(getattr(w, "capacity_bytes", 0) or 8 * 1024**3))
            ram_avail = max(0, int(getattr(w, "available_bytes", 0) or ram_total // 2))
            prof = WorkerResourceProfile(
                worker_id=str(getattr(w, "worker_id", "worker")),
                endpoint_url=str(getattr(w, "endpoint_url", "http://127.0.0.1:9000")),
                ip_address=str(getattr(w, "ip_address", "127.0.0.1")),
                cpu_cores_total=4,
                cpu_utilization_percent=0.0,
                ram_total_bytes=ram_total,
                ram_available_bytes=ram_avail,
            )
        else:
            prof = prof_raw
            if prof is None:
                continue
            if status_val is None:
                status_val = getattr(prof, "status", None)
            if getattr(prof, "can_execute_workloads", True) is False:
                can_exec = False
            if not tags:
                tags = getattr(prof, "tags", None) or {}

        status_str = str(getattr(status_val, "value", status_val) or "").strip().lower()
        if status_str in ("offline", "draining"):
            continue
        if can_exec is False:
            continue
        if isinstance(tags, dict) and str(tags.get("cap:ffmpeg", "")).strip().lower() == "false":
            continue
        eligible.append(prof)
    return eligible


class FFmpegAdapter(ApplicationAdapter):
    """FFmpeg video processing adapter implementing the generic contract.

    Executes real FFmpeg binary workloads, physically tracking video
    assets through CAS.
    """

    def __init__(self, asset_manager=None) -> None:
        self.asset_manager = asset_manager

    def validate(self, request: dict) -> bool:
        """Validate FFmpeg specific request."""
        if "input_video_path" not in request:
            return False
        return True

    def _hash_and_upload_file(self, file_path: str) -> str:
        hasher = hashlib.sha256()
        with open(file_path, "rb") as f:
            while chunk_data := f.read(65536):
                hasher.update(chunk_data)
        file_hash = hasher.hexdigest()
        if self.asset_manager:
            self.asset_manager.upload_asset_file(file_path, file_hash)
        return file_hash

    def evaluate_request(
        self,
        request: dict,
        active_workers: Optional[Sequence[Any]] = None,
    ) -> List[WorkloadSpec]:
        """Parse FFmpeg request, calculate requirements, and output WorkloadSpec."""
        raw_video_path = request.get("input_video_path")
        resolved_info = (
            _inspect_davinci_or_video_input(raw_video_path)
            if raw_video_path
            else {
                "path": None,
                "is_image_sequence": False,
                "start_number": None,
                "frame_count": None,
                "frame_files": [],
            }
        )
        input_video_path = resolved_info["path"]
        is_image_sequence = bool(resolved_info["is_image_sequence"])
        output_format = request.get("output_format", "mp4")
        requires_gpu = bool(request.get("requires_gpu", False))
        framerate = float(request.get("framerate", request.get("fps", 24.0)))

        # Physical asset resolution
        input_asset_hashes = set()
        video_hash = None

        if is_image_sequence and resolved_info.get("frame_files"):
            for frame_path in resolved_info["frame_files"]:
                if os.path.isfile(frame_path):
                    input_asset_hashes.add(self._hash_and_upload_file(frame_path))
        elif input_video_path and os.path.exists(input_video_path) and os.path.isfile(input_video_path):
            video_hash = self._hash_and_upload_file(input_video_path)
            input_asset_hashes.add(video_hash)

        job_id = f"ffmpeg-{uuid.uuid4().hex[:16]}"

        # CPU/RAM/GPU/VRAM requirements estimation
        min_vram_bytes = int(request.get("min_vram_bytes", 2 * 1024 * 1024 * 1024 if requires_gpu else 0))
        min_ram_bytes = int(request.get("min_ram_bytes", 4 * 1024 * 1024 * 1024))
        min_cpu_cores = int(request.get("min_cpu_cores", 4))

        params: Dict[str, Any] = {
            "input_video_path": (
                os.path.abspath(input_video_path)
                if is_image_sequence and input_video_path
                else (input_video_path or "input.mp4")
            ),
            "video_hash": video_hash,
            "output_format": output_format,
        }
        if is_image_sequence:
            params["is_image_sequence"] = True
            params["image_sequence_pattern"] = os.path.abspath(input_video_path) if input_video_path else ""
            params["framerate"] = framerate
            if resolved_info.get("start_number") is not None:
                params["start_number"] = resolved_info["start_number"]
            if resolved_info.get("frame_count") is not None:
                params["frame_count"] = resolved_info["frame_count"]

        excluded_keys = {
            "min_ram_bytes",
            "min_cpu_cores",
            "min_vram_bytes",
            "requires_gpu",
            "workers",
            "active_workers",
        }
        for k, v in request.items():
            if k not in params and k not in excluded_keys:
                params[k] = v

        # Resolve active/eligible workers dynamically (zero hardcoded worker IDs)
        if active_workers is not None:
            raw_workers = list(active_workers)
        elif request.get("active_workers") is not None:
            raw_workers = list(request.get("active_workers") or [])
        else:
            raw_workers = list(request.get("workers") or [])

        eligible_workers = _extract_eligible_worker_profiles(raw_workers) if raw_workers else []
        worker_count = int(request.get("worker_count", 1))

        explicit_duration = request.get("duration")
        if explicit_duration is None:
            explicit_duration = request.get("total_duration")

        if explicit_duration is not None:
            total_duration = float(explicit_duration)
        else:
            probed_duration = probe_video_duration(
                input_video_path or "",
                is_image_sequence=is_image_sequence,
                framerate=framerate,
                start_number=resolved_info.get("start_number"),
                ffmpeg_executable=request.get("ffmpeg_executable"),
            )
            if probed_duration is not None and probed_duration > 0.0:
                total_duration = probed_duration
            elif is_image_sequence and resolved_info.get("frame_count") and framerate > 0.0:
                total_duration = float(resolved_info["frame_count"]) / framerate
            else:
                total_duration = 60.0

        split_count = len(eligible_workers) if eligible_workers else worker_count

        if split_count > 1 and total_duration > 0.0:
            from aidars.distributed.placement import compute_worker_throughput_score

            max_chunks = max(1, int(math.floor(total_duration / 0.001 + 1e-9)))
            if split_count > max_chunks:
                split_count = max_chunks
                if eligible_workers:
                    eligible_workers = sorted(
                        eligible_workers,
                        key=lambda prof: compute_worker_throughput_score(prof, requires_gpu=requires_gpu),
                        reverse=True,
                    )[:split_count]

        if split_count > 1 and total_duration > 0.0:
            from aidars.distributed.placement import compute_worker_throughput_score

            if eligible_workers:
                scores = [
                    compute_worker_throughput_score(prof, requires_gpu=requires_gpu)
                    for prof in eligible_workers
                ]
            else:
                scores = [1.0] * split_count

            total_score = sum(scores) or 1.0
            raw_durations = [total_duration * (s / total_score) for s in scores]

            specs: List[WorkloadSpec] = []
            curr_start = 0.0
            n_chunks = len(raw_durations)
            for idx, raw_dur in enumerate(raw_durations):
                start_i = round(curr_start, 3)
                remaining_after = n_chunks - 1 - idx
                if idx == n_chunks - 1:
                    dur_i = round(max(0.001, total_duration - start_i), 3)
                else:
                    max_allowed = round(total_duration - start_i - 0.001 * remaining_after, 3)
                    dur_i = round(min(max(0.001, raw_dur), max(0.001, max_allowed)), 3)

                chunk_params = dict(params)
                chunk_params["start_time"] = start_i
                chunk_params["duration"] = dur_i
                chunk_params["chunk_index"] = idx
                spec = WorkloadSpec(
                    workload_id=f"{job_id}-chunk-{idx}",
                    job_id=job_id,
                    task_type="video_transcoding",
                    input_asset_hashes=input_asset_hashes,
                    min_cpu_cores=min_cpu_cores,
                    min_ram_bytes=min_ram_bytes,
                    requires_gpu=requires_gpu,
                    min_vram_bytes=min_vram_bytes,
                    estimated_duration_seconds=max(0.1, float(dur_i) * 0.5),
                    parameters=chunk_params,
                )
                spec.execution_spec = self.build_execution_spec(spec)
                spec.parameters["ffmpeg_command"] = subprocess.list2cmdline(
                    [spec.execution_spec.executable, *spec.execution_spec.args]
                )
                specs.append(spec)
                curr_start = round(start_i + dur_i, 3)
            return specs

        if explicit_duration is not None and "duration" not in params:
            params["duration"] = total_duration
        default_est = max(0.1, total_duration * 0.5) if explicit_duration is None else 30.0
        est_duration = max(0.1, float(request.get("estimated_duration_seconds", default_est)))
        spec = WorkloadSpec(
            workload_id=f"{job_id}-chunk-0",
            job_id=job_id,
            task_type="video_transcoding",
            input_asset_hashes=input_asset_hashes,
            min_cpu_cores=min_cpu_cores,
            min_ram_bytes=min_ram_bytes,
            requires_gpu=requires_gpu,
            min_vram_bytes=min_vram_bytes,
            estimated_duration_seconds=est_duration,
            parameters=params,
        )
        spec.execution_spec = self.build_execution_spec(spec)
        spec.parameters["ffmpeg_command"] = subprocess.list2cmdline(
            [spec.execution_spec.executable, *spec.execution_spec.args]
        )
        return [spec]

    def build_execution_spec(self, spec: WorkloadSpec) -> ExecutionSpec:
        """Build the generic subprocess execution specification for FFmpeg."""
        input_hashes = sorted(spec.input_asset_hashes)
        input_hash = input_hashes[0] if input_hashes else "missing_input"
        codec = str(spec.parameters.get("codec", "libx264"))
        resolution = str(spec.parameters.get("resolution", "1920x1080"))
        output_format = str(spec.parameters.get("output_format", "mp4"))
        ffmpeg_exec = str(
            spec.parameters.get("ffmpeg_executable")
            or os.environ.get("AIDAR_FFMPEG_EXECUTABLE")
            or "ffmpeg"
        )

        start_time = spec.parameters.get("start_time")
        duration = spec.parameters.get("duration")

        input_video_path = str(
            spec.parameters.get("image_sequence_pattern")
            or spec.parameters.get("input_video_path")
            or ""
        )
        is_image_sequence = bool(spec.parameters.get("is_image_sequence")) or bool(
            _PRINTF_SEQ_RE.search(input_video_path)
        )

        args: List[str] = ["-y"]
        if start_time is not None:
            args.extend(["-ss", str(start_time)])

        if is_image_sequence and input_video_path:
            framerate = spec.parameters.get("framerate", spec.parameters.get("fps", 24.0))
            start_number = spec.parameters.get("start_number")
            args.extend(["-f", "image2", "-framerate", str(framerate)])
            if start_number is not None:
                args.extend(["-start_number", str(start_number)])
            args.extend(["-i", input_video_path])
        else:
            args.extend(["-i", f"inputs/{input_hash}"])

        if duration is not None and float(duration) > 0:
            args.extend(["-t", str(duration)])

        args.extend([
            "-c:v", codec,
            "-vf", f"scale={resolution}",
            f"outputs/output_{spec.workload_id}.{output_format}",
        ])

        return ExecutionSpec(
            command=ffmpeg_exec,
            executable=ffmpeg_exec,
            args=args,
            env={"AIDAR_ADAPTER": "ffmpeg"},
        )

    def describe_expected_outputs(self, workload: WorkloadSpec) -> OutputVerificationPolicy:
        return OutputVerificationPolicy(
            expected_output_count=1  # Expect transcoded video output
        )

