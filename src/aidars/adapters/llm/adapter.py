import hashlib
import json
import uuid
import os
from typing import Any, List, Dict, Optional
from aidars.adapters.base import ApplicationAdapter
from aidars.distributed.models import WorkloadSpec, ExecutionSpec, OutputVerificationPolicy
_LLM_WORKER_RUNNER_CODE = (
    "import json, os, sys, urllib.request, re\n"
    "os.makedirs('outputs', exist_ok=True)\n"
    "params = json.loads(os.environ.get('AIDAR_LLM_PARAMS_JSON', '{}'))\n"
    "prompts = json.loads(os.environ.get('AIDAR_LLM_PROMPTS_JSON', '[\"Hello\"]'))\n"
    "model = str(params.get('model_identifier') or params.get('model') or os.environ.get('AIDAR_LLM_MODEL', 'llama3'))\n"
    "_raw_max_tokens = params.get('max_tokens')\n"
    "if _raw_max_tokens is None:\n"
    "    _raw_max_tokens = params.get('num_predict')\n"
    "max_tokens = int(_raw_max_tokens if _raw_max_tokens is not None else os.environ.get('AIDAR_LLM_MAX_TOKENS', '128'))\n"
    "_raw_num_ctx = params.get('num_ctx')\n"
    "num_ctx = int(_raw_num_ctx if _raw_num_ctx is not None else os.environ.get('AIDAR_LLM_NUM_CTX', '1024'))\n"
    "_raw_temp = params.get('temperature')\n"
    "temperature = float(_raw_temp if _raw_temp is not None else os.environ.get('AIDAR_LLM_TEMPERATURE', '0.3'))\n"
    "_raw_chunk = params.get('chunk_index')\n"
    "chunk_idx = str(_raw_chunk if _raw_chunk is not None else os.environ.get('AIDAR_LLM_CHUNK_INDEX', '0'))\n"
    "live = os.environ.get('AIDAR_LLM_LIVE', '0').strip() in ('1', 'true', 'yes')\n"
    "ollama_url = os.environ.get('AIDAR_OLLAMA_URL', 'http://127.0.0.1:11434').rstrip('/')\n"
    "fast_reasoning = bool(params.get('fast_reasoning', os.environ.get('AIDAR_LLM_FAST_REASONING', '1').strip() in ('1', 'true', 'yes')))\n"
    "ollama_endpoint = str(params.get('ollama_endpoint') or os.environ.get('AIDAR_LLM_OLLAMA_ENDPOINT', 'generate')).strip().lower()\n"
    "if params.get('use_chat') is not None:\n"
    "    use_chat = bool(params.get('use_chat'))\n"
    "elif ollama_endpoint in ('chat', '/api/chat'):\n"
    "    use_chat = True\n"
    "elif 'ollama_endpoint' in params or 'AIDAR_LLM_OLLAMA_ENDPOINT' in os.environ:\n"
    "    use_chat = False\n"
    "else:\n"
    "    use_chat = os.environ.get('AIDAR_LLM_USE_CHAT', '0').strip().lower() in ('1', 'true', 'yes')\n"
    "_raw_threads = params.get('num_thread')\n"
    "threads = int(_raw_threads) if _raw_threads is not None else max(1, (os.cpu_count() or 4) - 1)\n"
    "options = {'num_ctx': num_ctx, 'num_predict': max_tokens, 'temperature': temperature, 'num_thread': threads}\n"
    "available_models = []\n"
    "if live:\n"
    "    try:\n"
    "        tags_req = urllib.request.Request(f'{ollama_url}/api/tags', method='GET')\n"
    "        with urllib.request.urlopen(tags_req, timeout=5.0) as r_tags:\n"
    "            tags_data = json.loads(r_tags.read().decode('utf-8'))\n"
    "            available_models = [m.get('name', '') for m in tags_data.get('models', []) if m.get('name')]\n"
    "    except Exception:\n"
    "        pass\n"
    "target_model = model\n"
    "if live and available_models:\n"
    "    matched = False\n"
    "    for m in available_models:\n"
    "        if model == m or model == m.split(':')[0] or f'{model}:latest' == m:\n"
    "            target_model = m\n"
    "            matched = True\n"
    "            break\n"
    "    if not matched:\n"
    "        target_model = available_models[0]\n"
    "results = []\n"
    "for p in prompts:\n"
    "    resp_text = f'simulated_response:{model}:{p}'\n"
    "    if live:\n"
    "        try:\n"
    "            is_deepseek_r1 = 'deepseek-r1' in model.lower() or 'deepseek-r1' in target_model.lower()\n"
    "            use_fast = is_deepseek_r1 or fast_reasoning\n"
    "            if use_chat:\n"
    "                if use_fast:\n"
    "                    messages = [\n"
    "                        {'role': 'user', 'content': p},\n"
    "                        {'role': 'assistant', 'content': '<think>\\n</think>\\n'},\n"
    "                    ]\n"
    "                else:\n"
    "                    messages = [{'role': 'user', 'content': p}]\n"
    "                payload = {'model': target_model, 'messages': messages, 'stream': True, 'keep_alive': '15m', 'options': options}\n"
    "                endpoint_url = f'{ollama_url}/api/chat'\n"
    "            else:\n"
    "                if use_fast:\n"
    "                    raw_prompt = f'<\\uff5cUser\\uff5c>{p}<\\uff5cAssistant\\uff5c><think>\\n</think>\\n'\n"
    "                    payload = {'model': target_model, 'prompt': raw_prompt, 'raw': True, 'stream': True, 'keep_alive': '15m', 'options': options}\n"
    "                else:\n"
    "                    payload = {'model': target_model, 'prompt': p, 'stream': True, 'keep_alive': '15m', 'options': options}\n"
    "                endpoint_url = f'{ollama_url}/api/generate'\n"
    "            req_body = json.dumps(payload).encode('utf-8')\n"
    "            req = urllib.request.Request(endpoint_url, data=req_body, headers={'Content-Type': 'application/json'}, method='POST')\n"
    "            chunks = []\n"
    "            with urllib.request.urlopen(req, timeout=120.0) as r:\n"
    "                for line in r:\n"
    "                    line_str = line.decode('utf-8').strip()\n"
    "                    if not line_str: continue\n"
    "                    try:\n"
    "                        chunk_json = json.loads(line_str)\n"
    "                        token = (chunk_json.get('message') or {}).get('content', '') or chunk_json.get('response', '')\n"
    "                        if token: chunks.append(token)\n"
    "                    except Exception: pass\n"
    "            resp_text = ''.join(chunks).strip()\n"
    "            if resp_text and ('<think>' in resp_text or '</think>' in resp_text):\n"
    "                resp_text = re.sub(r'<think>.*?</think>', '', resp_text, flags=re.DOTALL)\n"
    "                if '<think>' in resp_text:\n"
    "                    resp_text = re.sub(r'<think>.*$', '', resp_text, flags=re.DOTALL)\n"
    "                if '</think>' in resp_text and (use_fast or fast_reasoning):\n"
    "                    resp_text = re.sub(r'^.*?</think>', '', resp_text, count=1, flags=re.DOTALL)\n"
    "                    resp_text = resp_text.replace('</think>', '')\n"
    "                elif '</think>' in resp_text:\n"
    "                    resp_text = re.sub(r'^\\s*</think>\\s*', '', resp_text)\n"
    "                resp_text = resp_text.strip()\n"
    "        except Exception as exc:\n"
    "            if os.environ.get('AIDAR_LLM_REQUIRE_LIVE', '0') == '1':\n"
    "                raise\n"
    "            resp_text = f'fallback_response:{model}:{exc}'\n"
    "    results.append({'prompt': p, 'response': resp_text})\n"
    "out_path = f'outputs/llm_chunk_{chunk_idx}.json'\n"
    "with open(out_path, 'w', encoding='utf-8') as f:\n"
    "    json.dump({'model': model, 'target_model': target_model, 'chunk_index': chunk_idx, 'results': results}, f)\n"
    "print(f'LLM inference completed: {len(results)} prompts -> {out_path}')\n"
)


class LLMAdapter(ApplicationAdapter):
    """LLM inference adapter implementing the generic contract.
    
    Targets llama-cli (llama.cpp) as the local inference engine.
    """
    
    def __init__(self, asset_manager=None) -> None:
        self.asset_manager = asset_manager

    def validate(self, request: dict) -> bool:
        """Validate LLM specific request."""
        if "prompt" not in request and "prompts" not in request:
            return False
        return True

    def evaluate_request(self, request: Any) -> List[WorkloadSpec]:
        """Parse LLM request, calculate requirements, and output WorkloadSpec."""
        def _get_field(key: str, default: Any = None) -> Any:
            if hasattr(request, "get"):
                return request.get(key, default)
            return getattr(request, key, default)

        model_identifier = (
            _get_field("model_identifier")
            or _get_field("model")
            or _get_field("model_path")
            or "default-model"
        )
        model_path = _get_field("model_path")
        prompt = _get_field("prompt", "")
        raw_prompts = _get_field("prompts")

        raw_max_tokens = _get_field("max_tokens")
        if raw_max_tokens is None:
            raw_max_tokens = _get_field("num_predict")
        max_tokens = int(raw_max_tokens if raw_max_tokens is not None else 128)
        raw_num_thread = _get_field("num_thread")
        raw_temperature = _get_field("temperature")
        temperature = float(raw_temperature if raw_temperature is not None else 0.3)
        raw_num_ctx = _get_field("num_ctx")
        num_ctx = int(raw_num_ctx if raw_num_ctx is not None else 1024)
        raw_fast_reasoning = _get_field("fast_reasoning")
        fast_reasoning = bool(True if raw_fast_reasoning is None else raw_fast_reasoning)
        raw_requires_gpu = _get_field("requires_gpu")
        requires_gpu = bool(True if raw_requires_gpu is None else raw_requires_gpu)
        raw_worker_count = _get_field("worker_count")
        worker_count = int(raw_worker_count if raw_worker_count is not None else 1)
        raw_min_cpu = _get_field("min_cpu_cores")
        min_cpu_cores = int(raw_min_cpu if raw_min_cpu is not None else 1)
        raw_min_ram = _get_field("min_ram_bytes")
        min_ram_bytes = int(raw_min_ram if raw_min_ram is not None else 1024 * 1024 * 1024)
        raw_min_vram = _get_field("min_vram_bytes")
        min_vram_bytes = int(raw_min_vram if raw_min_vram is not None else 0)

        raw_use_chat = _get_field("use_chat")
        raw_endpoint = _get_field("ollama_endpoint")
        if raw_use_chat is None and raw_endpoint is None:
            use_chat = True
            ollama_endpoint = "chat"
        elif raw_use_chat is not None:
            use_chat = bool(raw_use_chat)
            ollama_endpoint = str(raw_endpoint or ("chat" if use_chat else "generate")).strip().lower()
        else:
            ollama_endpoint = str(raw_endpoint).strip().lower()
            use_chat = ollama_endpoint in ("chat", "/api/chat")

        if raw_prompts and isinstance(raw_prompts, list):
            prompt_list = [str(p) for p in raw_prompts]
        elif prompt:
            prompt_list = [str(prompt)]
        else:
            prompt_list = ["Hello"]

        # M4: Physical asset resolution
        input_asset_hashes = set()
        model_hash = None
        if model_path and os.path.exists(model_path) and os.path.isfile(model_path):
            hasher = hashlib.sha256()
            with open(model_path, "rb") as f:
                while chunk_data := f.read(65536):
                    hasher.update(chunk_data)
            model_hash = hasher.hexdigest()
            input_asset_hashes.add(model_hash)
            if self.asset_manager:
                self.asset_manager.upload_asset_file(model_path, model_hash)

        job_id = f"llm-job-{uuid.uuid4().hex[:16]}"
        est_duration = max(0.1, float(max_tokens) * 0.5)

        if len(prompt_list) > 1 and worker_count > 1:
            specs = []
            for idx, p in enumerate(prompt_list):
                wid = f"{job_id}-chunk-{idx}"
                spec = WorkloadSpec(
                    workload_id=wid,
                    job_id=job_id,
                    task_type="llm_inference",
                    input_asset_hashes=input_asset_hashes,
                    min_cpu_cores=min_cpu_cores,
                    min_ram_bytes=min_ram_bytes,
                    requires_gpu=requires_gpu,
                    min_vram_bytes=min_vram_bytes,
                    estimated_duration_seconds=est_duration,
                    parameters={
                        "model": model_identifier,
                        "model_identifier": model_identifier,
                        "model_hash": model_hash,
                        "prompt": p,
                        "prompts": [p],
                        "max_tokens": max_tokens,
                        "temperature": temperature,
                        "num_ctx": num_ctx,
                        "fast_reasoning": fast_reasoning,
                        "use_chat": use_chat,
                        "ollama_endpoint": ollama_endpoint,
                        "chunk_index": idx,
                        **({"num_thread": int(raw_num_thread)} if raw_num_thread is not None else {}),
                    },
                )
                spec.execution_spec = self.build_execution_spec(spec)
                specs.append(spec)
            return specs

        prompt_hash = hashlib.md5(prompt_list[0].encode()).hexdigest()[:8]
        spec = WorkloadSpec(
            workload_id=f"{job_id}-{prompt_hash}",
            job_id=job_id,
            task_type="llm_inference",
            input_asset_hashes=input_asset_hashes,
            min_cpu_cores=min_cpu_cores,
            min_ram_bytes=min_ram_bytes,
            requires_gpu=requires_gpu,
            min_vram_bytes=min_vram_bytes,
            estimated_duration_seconds=est_duration,  # ~2 tok/sec fallback estimate
            parameters={
                "model": model_identifier,
                "model_identifier": model_identifier,
                "model_hash": model_hash,
                "prompt": prompt_list[0],
                "prompts": prompt_list,
                "max_tokens": max_tokens,
                "temperature": temperature,
                "num_ctx": num_ctx,
                "fast_reasoning": fast_reasoning,
                "use_chat": use_chat,
                "ollama_endpoint": ollama_endpoint,
                **({"num_thread": int(raw_num_thread)} if raw_num_thread is not None else {}),
            },
        )
        spec.execution_spec = self.build_execution_spec(spec)
        return [spec]

    def build_execution_spec(self, spec: WorkloadSpec) -> ExecutionSpec:
        """Build the generic subprocess execution specification for LLM inference."""
        params = spec.parameters or {}
        model_id = params.get("model_identifier") or params.get("model", "llama3")
        batch_size = params.get("batch_size", 1)
        raw_max_tokens = params.get("max_tokens")
        if raw_max_tokens is None:
            raw_max_tokens = params.get("num_predict")
        max_tokens = raw_max_tokens if raw_max_tokens is not None else 128
        raw_temperature = params.get("temperature")
        temperature = raw_temperature if raw_temperature is not None else 0.3
        raw_num_ctx = params.get("num_ctx")
        num_ctx = raw_num_ctx if raw_num_ctx is not None else 1024
        raw_fast_reasoning = params.get("fast_reasoning")
        fast_reasoning = True if raw_fast_reasoning is None else bool(raw_fast_reasoning)
        prompts = params.get("prompts") or ([params["prompt"]] if params.get("prompt") else ["Hello"])
        chunk_index = params.get("chunk_index", 0)

        raw_use_chat = params.get("use_chat")
        raw_endpoint = params.get("ollama_endpoint")
        if raw_use_chat is not None:
            use_chat = bool(raw_use_chat)
            ollama_endpoint = str(raw_endpoint or ("chat" if use_chat else "generate")).strip().lower()
        elif raw_endpoint is not None:
            ollama_endpoint = str(raw_endpoint).strip().lower()
            use_chat = ollama_endpoint in ("chat", "/api/chat")
        else:
            env_ep = os.environ.get("AIDAR_LLM_OLLAMA_ENDPOINT")
            if env_ep is not None:
                ollama_endpoint = env_ep.strip().lower()
                use_chat = ollama_endpoint in ("chat", "/api/chat")
            else:
                use_chat = os.environ.get("AIDAR_LLM_USE_CHAT", "1").strip().lower() in ("1", "true", "yes")
                ollama_endpoint = "chat" if use_chat else "generate"

        args = [
            "-c",
            _LLM_WORKER_RUNNER_CODE,
            "--model",
            str(model_id),
            "--batch-size",
            str(batch_size),
            "--max-tokens",
            str(max_tokens),
            "--temperature",
            str(temperature),
        ]

        env = {
            "AIDAR_ADAPTER": "llm",
            "AIDAR_LLM_MODEL": str(model_id),
            "AIDAR_LLM_BATCH_SIZE": str(batch_size),
            "AIDAR_LLM_MAX_TOKENS": str(max_tokens),
            "AIDAR_LLM_NUM_CTX": str(num_ctx),
            "AIDAR_LLM_TEMPERATURE": str(temperature),
            "AIDAR_LLM_FAST_REASONING": "1" if fast_reasoning else "0",
            "AIDAR_LLM_USE_CHAT": "1" if use_chat else "0",
            "AIDAR_LLM_OLLAMA_ENDPOINT": "chat" if use_chat else "generate",
            "AIDAR_LLM_PROMPTS_JSON": json.dumps(list(prompts)),
            "AIDAR_LLM_CHUNK_INDEX": str(chunk_index),
            "AIDAR_LLM_PARAMS_JSON": json.dumps(params),
        }

        return ExecutionSpec(
            command="python",
            args=args,
            env=env,
        )

    def describe_expected_outputs(self, workload: WorkloadSpec) -> OutputVerificationPolicy:
        return OutputVerificationPolicy(
            expected_output_count=1 # Expect one text output file
        )
