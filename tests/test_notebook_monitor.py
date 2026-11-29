"""Exercise the notebook's safe sample through an actual loopback receiver."""
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from pipeline.langfuse_sample import launch_sample


@pytest.mark.parametrize("available", [True, False])
def test_sample_exports_live_and_preserves_result(tmp_path, monkeypatch, available):
    root = Path(__file__).resolve().parents[1]
    monkeypatch.setenv("PYTHONPATH", str(root))
    monkeypatch.setenv("TEST_SAMPLE_SECRET", "secret-sample-value")
    monkeypatch.setenv("LANGFUSE_PROJECT_ID", "sample-project")
    pi = tmp_path / "pi"
    pi.write_text(f"#!{sys.executable}\n" + """
import json
import time
from pathlib import Path

def emit(kind, **values):
    print(json.dumps({'type': kind, **values}), flush=True)

emit('tool_execution_start', toolName='read_sample', toolCallId='r1')
emit('tool_execution_end', toolCallId='r1', result={'content': [
    {'type': 'text', 'text': Path('sample.txt').read_text()}]})
if Path.cwd().parents[2].joinpath('expect-live').exists():
    deadline = time.monotonic() + 3
    while not Path('observed').exists():
        if time.monotonic() >= deadline:
            raise SystemExit('tool observation did not arrive during the run')
        time.sleep(0.01)
emit('message_end', message={'role': 'assistant', 'content': [
    {'type': 'thinking', 'thinking': 'Reasoning with secret-sample-value'},
    {'type': 'text', 'text': 'The library opens at 9 am.'}]})
""", encoding="utf-8")
    pi.chmod(0o700)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    if available:
        (tmp_path / "expect-live").touch()
    spans = []

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            [span] = body["resourceSpans"][0]["scopeSpans"][0]["spans"]
            spans.append(span)
            if span["name"] == "read_sample":
                (tmp_path / "runs" / "langfuse-sample" / span["traceId"] / "observed").touch()
            self.send_response(200 if available else 503)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Receiver) as server:
        base = f"http://127.0.0.1:{server.server_port}"
        monkeypatch.setenv("LANGFUSE_BASE_URL", base)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            run = launch_sample(tmp_path)
            path = run["report_path"]
            deadline = time.monotonic() + 5
            while not path.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            report = json.loads(path.read_text(encoding="utf-8"))
        finally:
            server.shutdown()
            thread.join()

    assert run["trace_url"] == f"{base}/project/sample-project/traces/{run['run_id']}"
    assert report["ok"] and report["answer"] == "The library opens at 9 am."
    assert "secret-sample-value" in path.with_name("pi.jsonl").read_text()
    if available:
        assert not report["warnings"]
        assert {span["traceId"] for span in spans} == {run["run_id"]}
        assert [span["name"] for span in spans][1:] == ["read_sample", "Model response", "Result"]
        assert all(span["parentSpanId"] == spans[0]["spanId"] for span in spans[1:])
        assert "Reasoning with [REDACTED]" in json.dumps(spans)
        assert "secret-sample-value" not in json.dumps(spans)
    else:
        assert report["warnings"] == ["Langfuse: HTTP 503"]
        assert len(spans) == 1
