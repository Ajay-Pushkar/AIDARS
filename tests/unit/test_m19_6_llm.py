import pytest
import os
import shutil
import tempfile
import asyncio
from aidars.adapters.llm.adapter import LLMAdapter
from aidars.distributed.models import WorkloadSpec
from aidars.distributed.cas_adapter import LocalCASAdapter
from aidars.distributed.worker import DistributedWorker
from aidars.core.assets.manager import AssetManager

def is_llama_installed():
    return shutil.which("llama-cli") is not None

@pytest.fixture
def mock_model_file():
    fd, path = tempfile.mkstemp(suffix=".gguf")
    with os.fdopen(fd, 'w') as f:
        f.write("mock_model_data")
    yield path
    os.remove(path)

@pytest.mark.asyncio
async def test_m19_6_llm_distributed_orchestration(mock_model_file):
    if not is_llama_installed():
        pytest.skip("ENVIRONMENT-GATED: llama-cli not found")
        
    coord_cas_dir = tempfile.mkdtemp()
    coord_cas = LocalCASAdapter(coord_cas_dir)
    coord_asset_manager = AssetManager(coord_cas)
    
    adapter = LLMAdapter(asset_manager=coord_asset_manager)
    
    # 1. Submit multiple independent prompts (Distributed Orchestration)
    prompts = ["Tell me a joke", "What is AI?", "Translate hello"]
    all_specs = []
    
    for prompt in prompts:
        req = {
            "model_path": mock_model_file,
            "prompt": prompt,
            "max_tokens": 10,
            "requires_gpu": False
        }
        assert adapter.validate(req)
        specs = adapter.evaluate_request(req)
        spec = specs[0]
        spec.execution_spec = adapter.build_execution_spec(spec)
        all_specs.append(spec)
        
    assert len(all_specs) == 3
    # Check that job_ids and workload_ids are distinct for independent workloads
    job_ids = {s.job_id for s in all_specs}
    assert len(job_ids) == 3
    
    # 2. Worker setup
    worker_cas_dir = tempfile.mkdtemp()
    worker_cas = LocalCASAdapter(worker_cas_dir)
    
    # Simulate single_flight_sync for Worker A
    spec_a = all_specs[0]
    for h in spec_a.input_asset_hashes:
        source_path = coord_cas.get_asset_path(h)
        worker_cas.store_file(source_path, expected_sha256=h)
        
    worker_a = DistributedWorker(
        coordinator_url="http://localhost:dummy",
        port=0,
        cas_adapter=worker_cas
    )
    
    # 3. Physical Execution Validation
    result = await worker_a.execute_workload(spec_a)
    
    assert result.success is True
    assert len(result.output_asset_hashes) == 1


def test_m19_6_llm_adapter_evaluation_parameters():
    adapter = LLMAdapter()
    req = {
        "model_identifier": "deepseek-r1:8b",
        "prompt": "What is the capital of France?",
        "max_tokens": 512,
        "temperature": 0.3,
        "requires_gpu": True,
    }
    assert adapter.validate(req)
    specs = adapter.evaluate_request(req)
    assert len(specs) == 1
    spec = specs[0]
    
    # Requirement 2: Ensure spec.parameters includes model, model_identifier, max_tokens, temperature
    assert spec.parameters["model"] == "deepseek-r1:8b"
    assert spec.parameters["model_identifier"] == "deepseek-r1:8b"
    assert spec.parameters["max_tokens"] == 512
    assert spec.parameters["temperature"] == 0.3
    
    # Requirement 2: Ensure spec.execution_spec is populated before returning
    assert spec.execution_spec is not None
    assert spec.execution_spec.command == "python"
    assert "-c" in spec.execution_spec.args
    assert spec.execution_spec.env["AIDAR_LLM_MODEL"] == "deepseek-r1:8b"
    assert spec.execution_spec.env["AIDAR_LLM_MAX_TOKENS"] == "512"
    assert spec.execution_spec.env["AIDAR_LLM_TEMPERATURE"] == "0.3"


def test_m19_6_llm_multi_prompt_chunking():
    adapter = LLMAdapter()
    req = {
        "model": "deepseek-r1:8b",
        "prompts": ["Prompt A", "Prompt B", "Prompt C"],
        "max_tokens": 256,
        "temperature": 0.2,
        "worker_count": 3,
    }
    specs = adapter.evaluate_request(req)
    assert len(specs) == 3
    for idx, spec in enumerate(specs):
        assert spec.parameters["model"] == "deepseek-r1:8b"
        assert spec.parameters["model_identifier"] == "deepseek-r1:8b"
        assert spec.parameters["max_tokens"] == 256
        assert spec.parameters["temperature"] == 0.2
        assert spec.parameters["chunk_index"] == idx
        assert spec.execution_spec is not None


def test_m19_6_llm_runner_simulated_execution(tmp_path):
    import subprocess
    import json
    from aidars.adapters.llm.adapter import _LLM_WORKER_RUNNER_CODE
    
    env = os.environ.copy()
    env["AIDAR_LLM_MODEL"] = "deepseek-r1:8b"
    env["AIDAR_LLM_PROMPTS_JSON"] = json.dumps(["Hello from test"])
    env["AIDAR_LLM_MAX_TOKENS"] = "256"
    env["AIDAR_LLM_TEMPERATURE"] = "0.3"
    env["AIDAR_LLM_CHUNK_INDEX"] = "0"
    env["AIDAR_LLM_LIVE"] = "0"
    
    res = subprocess.run(
        [shutil.which("python") or "python", "-c", _LLM_WORKER_RUNNER_CODE],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, f"Runner failed:\nSTDOUT: {res.stdout}\nSTDERR: {res.stderr}"
    
    out_file = tmp_path / "outputs" / "llm_chunk_0.json"
    assert out_file.exists()
    data = json.loads(out_file.read_text(encoding="utf-8"))
    assert data["model"] == "deepseek-r1:8b"
    assert data["chunk_index"] == "0"
    assert len(data["results"]) == 1
    assert "simulated_response:deepseek-r1:8b:Hello from test" in data["results"][0]["response"]


def test_m19_6_llm_runner_live_streaming_fast_reasoning_and_fallback(tmp_path):
    import http.server
    import threading
    import subprocess
    import json
    from aidars.adapters.llm.adapter import _LLM_WORKER_RUNNER_CODE

    recorded_requests = []

    class MockOllamaHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/api/tags":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                # Return available models (missing deepseek-r1:8b to trigger fallback)
                self.wfile.write(json.dumps({
                    "models": [{"name": "qwen2.5:7b"}, {"name": "llama3:latest"}]
                }).encode("utf-8"))
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length)
            payload = json.loads(body.decode("utf-8"))
            recorded_requests.append(payload)

            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.end_headers()
            # Stream line-by-line NDJSON chunks with thinking tags
            chunks = [
                {"response": "<think>\nStep-by-step thinking...\n</think>\n", "done": False},
                {"response": "Hello ", "done": False},
                {"response": "from ", "done": False},
                {"response": "stream!", "done": True},
            ]
            for c in chunks:
                self.wfile.write((json.dumps(c) + "\n").encode("utf-8"))
                self.wfile.flush()

        def log_message(self, format, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), MockOllamaHandler)
    port = server.server_port
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    try:
        env = os.environ.copy()
        env["AIDAR_LLM_MODEL"] = "deepseek-r1:8b"
        env["AIDAR_LLM_PROMPTS_JSON"] = json.dumps(["Explain quantum computing in 5 words"])
        env["AIDAR_LLM_MAX_TOKENS"] = "128"
        env["AIDAR_LLM_NUM_CTX"] = "2048"
        env["AIDAR_LLM_TEMPERATURE"] = "0.2"
        env["AIDAR_LLM_CHUNK_INDEX"] = "0"
        env["AIDAR_LLM_LIVE"] = "1"
        env["AIDAR_LLM_FAST_REASONING"] = "1"
        env["AIDAR_OLLAMA_URL"] = f"http://127.0.0.1:{port}"

        res = subprocess.run(
            [shutil.which("python") or "python", "-c", _LLM_WORKER_RUNNER_CODE],
            cwd=str(tmp_path),
            env=env,
            capture_output=True,
            text=True,
        )
        assert res.returncode == 0, f"Runner failed:\nSTDOUT: {res.stdout}\nSTDERR: {res.stderr}"

        # 1. Verify fallback model was selected because deepseek-r1:8b was missing from /api/tags
        assert len(recorded_requests) == 1
        req = recorded_requests[0]
        assert req["model"] == "qwen2.5:7b"

        # 2. Verify options and keep_alive
        assert req["keep_alive"] == "15m"
        assert req["stream"] is True
        assert req["raw"] is True
        assert req["options"]["num_ctx"] == 2048
        assert req["options"]["num_predict"] == 128
        assert req["options"]["temperature"] == 0.2
        assert "num_thread" in req["options"]
        assert req["options"]["num_thread"] >= 1

        # 3. Verify fast reasoning prompt formatting
        assert "<｜User｜>" in req["prompt"]
        assert "<｜Assistant｜><think>\n</think>\n" in req["prompt"]

        # 4. Verify output file has response without <think> tags
        out_file = tmp_path / "outputs" / "llm_chunk_0.json"
        assert out_file.exists()
        data = json.loads(out_file.read_text(encoding="utf-8"))
        assert len(data["results"]) == 1
        resp = data["results"][0]["response"]
        assert "<think>" not in resp
        assert "</think>" not in resp
        assert "Hello from stream!" in resp
    finally:
        server.shutdown()
        server.server_close()


def test_m19_6_llm_fix25_defaults_and_api_chat_preclosed_think(tmp_path):
    import http.server
    import json
    import subprocess
    import threading

    adapter = LLMAdapter()
    specs = adapter.evaluate_request({"model": "deepseek-r1:8b", "prompt": "Say hi"})
    assert len(specs) == 1
    spec = specs[0]

    # Unified Fix #25 defaults
    assert spec.parameters["max_tokens"] == 128
    assert spec.parameters["num_ctx"] == 1024
    assert spec.parameters["use_chat"] is True
    assert spec.parameters["ollama_endpoint"] == "chat"
    assert spec.min_ram_bytes == 1024 * 1024 * 1024
    assert spec.min_cpu_cores == 1
    assert spec.min_vram_bytes == 0
    assert spec.execution_spec is not None
    assert spec.execution_spec.env["AIDAR_LLM_MAX_TOKENS"] == "128"
    assert spec.execution_spec.env["AIDAR_LLM_NUM_CTX"] == "1024"
    assert spec.execution_spec.env["AIDAR_LLM_USE_CHAT"] == "1"

    recorded = []

    class MockChatHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/api/tags":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"models": [{"name": "deepseek-r1:8b"}]}).encode("utf-8"))
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            recorded.append((self.path, payload))

            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.end_headers()
            chunks = [
                {"message": {"role": "assistant", "content": "<think>\n</think>\n"}, "done": False},
                {"message": {"role": "assistant", "content": "Hello "}, "done": False},
                {"message": {"role": "assistant", "content": "chat!"}, "done": True},
            ]
            for c in chunks:
                self.wfile.write((json.dumps(c) + "\n").encode("utf-8"))
                self.wfile.flush()

        def log_message(self, format, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), MockChatHandler)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        env = os.environ.copy()
        env.update(spec.execution_spec.env)
        env["AIDAR_LLM_LIVE"] = "1"
        env["AIDAR_OLLAMA_URL"] = f"http://127.0.0.1:{port}"

        res = subprocess.run(
            [shutil.which("python") or "python", *spec.execution_spec.args],
            cwd=str(tmp_path),
            env=env,
            capture_output=True,
            text=True,
        )
        assert res.returncode == 0, f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"

        assert len(recorded) == 1
        path, payload = recorded[0]
        assert path == "/api/chat"
        assert payload["messages"] == [
            {"role": "user", "content": "Say hi"},
            {"role": "assistant", "content": "<think>\n</think>\n"},
        ]
        assert payload["options"]["num_ctx"] == 1024
        assert payload["options"]["num_predict"] == 128
        assert payload["options"]["num_thread"] == max(1, (os.cpu_count() or 4) - 1)

        out_data = json.loads((tmp_path / "outputs" / "llm_chunk_0.json").read_text(encoding="utf-8"))
        assert out_data["results"][0]["response"] == "Hello chat!"
    finally:
        server.shutdown()
        server.server_close()


def test_m19_6_llm_adapter_generate_opt_out_and_low_ram_placement():
    import time
    from aidars.distributed.models import WorkerResourceProfile, WorkerStatus
    from aidars.distributed.placement import PlacementEngine

    adapter = LLMAdapter()

    # Opt-out to /api/generate works via either use_chat=False or ollama_endpoint="generate"
    spec_gen = adapter.evaluate_request({
        "model": "llama3",
        "prompt": "Ping",
        "use_chat": False,
        "requires_gpu": False,
    })[0]
    assert spec_gen.parameters["use_chat"] is False
    assert spec_gen.parameters["ollama_endpoint"] == "generate"
    assert spec_gen.execution_spec.env["AIDAR_LLM_USE_CHAT"] == "0"

    # Low-RAM 4 GB CPU worker & 4 GB VRAM GPU worker are admitted for default specs
    now = time.time()
    low_ram_cpu_worker = WorkerResourceProfile(
        worker_id="worker-lowram-cpu",
        endpoint_url="http://127.0.0.1:9101",
        ip_address="127.0.0.1",
        status=WorkerStatus.ACTIVE,
        timestamp_utc=now,
        cpu_cores_total=2,
        cpu_cores_logical=2,
        cpu_utilization_percent=15.0,
        ram_total_bytes=4 * 1024**3,
        ram_available_bytes=int(2.2 * 1024**3),
        gpu_available=False,
    )
    low_ram_gpu_worker = WorkerResourceProfile(
        worker_id="worker-lowram-gpu",
        endpoint_url="http://127.0.0.1:9102",
        ip_address="127.0.0.1",
        status=WorkerStatus.ACTIVE,
        timestamp_utc=now,
        cpu_cores_total=4,
        cpu_cores_logical=4,
        cpu_utilization_percent=20.0,
        ram_total_bytes=4 * 1024**3,
        ram_available_bytes=int(2.0 * 1024**3),
        gpu_available=True,
        vram_total_bytes=4 * 1024**3,
        vram_available_bytes=int(2.5 * 1024**3),
    )

    engine = PlacementEngine()
    decision_cpu = engine.evaluate(spec_gen, [low_ram_cpu_worker], now_utc=now)
    assert decision_cpu is not None
    assert decision_cpu.selected_worker_id == "worker-lowram-cpu"

    default_gpu_spec = adapter.evaluate_request({"model": "qwen2.5:3b", "prompt": "Hi"})[0]
    decision_gpu = engine.evaluate(default_gpu_spec, [low_ram_gpu_worker], now_utc=now)
    assert decision_gpu is not None
    assert decision_gpu.selected_worker_id == "worker-lowram-gpu"

    # Explicit min_ram_bytes = 8 GiB still rejects the 4 GB worker
    heavy_spec = adapter.evaluate_request({
        "model": "llama3:70b",
        "prompt": "Heavy",
        "requires_gpu": False,
        "min_ram_bytes": 8 * 1024**3,
    })[0]
    assert engine.evaluate(heavy_spec, [low_ram_cpu_worker], now_utc=now) is None

    # num_predict alias and explicit num_thread forwarding (omitted by default so worker adapts dynamically)
    assert "num_thread" not in heavy_spec.parameters
    explicit_spec = adapter.evaluate_request({
        "model": "llama3",
        "prompt": "Custom",
        "num_predict": 64,
        "num_thread": 3,
    })[0]
    assert explicit_spec.parameters["max_tokens"] == 64
    assert explicit_spec.parameters["num_thread"] == 3
    assert explicit_spec.execution_spec.env["AIDAR_LLM_MAX_TOKENS"] == "64"


def test_m19_6_llm_strips_unpaired_closing_and_unclosed_think_tags(tmp_path):
    import http.server
    import json
    import subprocess
    import threading
    from aidars.adapters.llm.adapter import _LLM_WORKER_RUNNER_CODE

    responses = [
        [{"message": {"role": "assistant", "content": "</think>\nClean answer."}, "done": True}],
        [{"message": {"role": "assistant", "content": "Stray reasoning\n</think>\nFinal answer."}, "done": True}],
        [{"message": {"role": "assistant", "content": "Prefix <think>truncated reasoning"}, "done": True}],
    ]
    call_idx = {"i": 0}

    class MockThinkEdgeHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/api/tags":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"models": [{"name": "deepseek-r1:8b"}]}).encode("utf-8"))
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            _ = self.rfile.read(length)
            chunks = responses[call_idx["i"]]
            call_idx["i"] += 1
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.end_headers()
            for c in chunks:
                self.wfile.write((json.dumps(c) + "\n").encode("utf-8"))
                self.wfile.flush()

        def log_message(self, format, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), MockThinkEdgeHandler)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        adapter = LLMAdapter()
        spec = adapter.evaluate_request({
            "model": "deepseek-r1:8b",
            "prompts": ["p1", "p2", "p3"],
        })[0]
        env = os.environ.copy()
        env.update(spec.execution_spec.env)
        env["AIDAR_LLM_LIVE"] = "1"
        env["AIDAR_OLLAMA_URL"] = f"http://127.0.0.1:{port}"

        res = subprocess.run(
            [shutil.which("python") or "python", *spec.execution_spec.args],
            cwd=str(tmp_path),
            env=env,
            capture_output=True,
            text=True,
        )
        assert res.returncode == 0, f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"

        out_data = json.loads((tmp_path / "outputs" / "llm_chunk_0.json").read_text(encoding="utf-8"))
        got = [item["response"] for item in out_data["results"]]
        assert got == ["Clean answer.", "Final answer.", "Prefix"]
    finally:
        server.shutdown()
        server.server_close()




