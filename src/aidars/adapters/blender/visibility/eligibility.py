from __future__ import annotations

from typing import TYPE_CHECKING, Any, List, Optional, Set

from .models import VisibilityReport, VisibilityState

if TYPE_CHECKING:
    from aidars.adapters.blender.intelligence.models import AnimationCurveInfo, SceneObject, SceneSnapshot

_HIDE_RENDER_DATA_PATH = "hide_render"
_HIDDEN_THRESHOLD = 0.5


class EligibilityAnalyzer:
    """Evaluates whether scene objects are eligible to be rendered across a frame range.
    
    Checks static hide_render flags as well as animated hide_render F-curves.
    """

    def evaluate_static(self, object_data: dict[str, Any]) -> VisibilityState:
        visibility = object_data.get("visibility", {})
        hidden = bool(visibility.get("hide_render", False))
        return VisibilityState(
            hidden=hidden,
            render_disabled=hidden,
            viewport_disabled=bool(visibility.get("hide_viewport", False)),
            selectable=True,
        )

    def analyze(self, snapshot: SceneSnapshot, frame_start: int, frame_end: int) -> VisibilityReport:
        """Compute which objects are eligible (not hidden) anywhere in [frame_start, frame_end]."""
        report = VisibilityReport(frame_start=frame_start, frame_end=frame_end)
        for obj in snapshot.objects:
            if self._is_eligible_in_range(obj, frame_start, frame_end):
                report.visible_object_ids.add(obj.id)
            else:
                report.hidden_object_ids.add(obj.id)
        return report

    def _is_eligible_in_range(self, obj: SceneObject, frame_start: int, frame_end: int) -> bool:
        static_hidden = obj.visibility.hide_render

        curve = self._find_hide_render_curve(obj)
        if curve is None:
            return not static_hidden

        return self._curve_indicates_visible_in_range(curve, frame_start, frame_end, static_hidden)

    @staticmethod
    def _find_hide_render_curve(obj: SceneObject) -> Optional[AnimationCurveInfo]:
        if obj.animation is None:
            return None
        return next((curve for curve in obj.animation.curves if curve.data_path == _HIDE_RENDER_DATA_PATH), None)

    @staticmethod
    def _curve_indicates_visible_in_range(
        curve: Any,
        frame_start: int,
        frame_end: int,
        static_hidden: bool = False,
        interpolation: str = "BEZIER",
    ) -> bool:
        if frame_end < frame_start:
            frame_start, frame_end = frame_end, frame_start

        if isinstance(curve, dict):
            raw_kfs = curve.get("keyframes", []) or []
            curve_interp = str(curve.get("interpolation") or interpolation or "BEZIER")
        elif isinstance(curve, (list, tuple)):
            raw_kfs = list(curve)
            curve_interp = str(interpolation or "BEZIER")
        elif hasattr(curve, "keyframes"):
            raw_kfs = list(getattr(curve, "keyframes") or [])
            curve_interp = str(getattr(curve, "interpolation", "") or interpolation or "BEZIER")
        else:
            return not static_hidden

        if not raw_kfs:
            return not static_hidden

        normalized_kfs: List[tuple[float, float, str]] = []
        for kf in raw_kfs:
            if isinstance(kf, dict):
                if "frame" not in kf and "value" not in kf:
                    continue
                frame_val = float(kf.get("frame", 0.0))
                val = float(kf.get("value", 0.0))
                kf_interp = str(kf.get("interpolation") or curve_interp)
                normalized_kfs.append((frame_val, val, kf_interp))
            elif isinstance(kf, (tuple, list)) and len(kf) >= 2:
                frame_val = float(kf[0])
                val = float(kf[1])
                kf_interp = str(kf[2] if len(kf) >= 3 and kf[2] else curve_interp)
                normalized_kfs.append((frame_val, val, kf_interp))
            elif hasattr(kf, "frame") and hasattr(kf, "value"):
                frame_val = float(kf.frame)
                val = float(kf.value)
                kf_interp = str(getattr(kf, "interpolation", "") or curve_interp)
                normalized_kfs.append((frame_val, val, kf_interp))

        if not normalized_kfs:
            return not static_hidden

        sorted_kfs = sorted(normalized_kfs, key=lambda kv: kv[0])

        # 1. Any keyframe inside [frame_start, frame_end] indicating visible -> KEEP
        in_range = [val for frame, val, _ in sorted_kfs if frame_start <= frame <= frame_end]
        if any(val <= _HIDDEN_THRESHOLD for val in in_range):
            return True

        # 2. Check bounding / straddling keyframes across [frame_start, frame_end]
        prev_kfs = [kf for kf in sorted_kfs if kf[0] <= frame_start]
        next_kfs = [kf for kf in sorted_kfs if kf[0] >= frame_end]
        le_end_kfs = [kf for kf in sorted_kfs if kf[0] <= frame_end]

        prev_kf = prev_kfs[-1] if prev_kfs else sorted_kfs[0]
        next_kf = next_kfs[0] if next_kfs else sorted_kfs[-1]
        crossing_left_kf = le_end_kfs[-1] if le_end_kfs else sorted_kfs[0]

        # Held / left-straddling value entering [frame_start, frame_end]
        if prev_kf[1] <= _HIDDEN_THRESHOLD:
            return True

        # Right-straddling segment under LINEAR/BEZIER interpolation transitions
        # continuously toward next_kf inside [frame_start, frame_end]
        if crossing_left_kf[2].upper() != "CONSTANT" and next_kf[1] <= _HIDDEN_THRESHOLD:
            return True

        return False


def _curve_indicates_visible_in_range(
    keyframes: Any,
    frame_start: int,
    frame_end: int,
    interpolation: str = "BEZIER",
) -> bool:
    """Module-level conservative F-curve visibility check over [frame_start, frame_end]."""
    return EligibilityAnalyzer._curve_indicates_visible_in_range(
        keyframes,
        frame_start,
        frame_end,
        static_hidden=False,
        interpolation=interpolation,
    )
