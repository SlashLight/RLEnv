"""Live Langfuse trace for a fixed, non-CTF Pi run."""
from __future__ import annotations

import base64
import http.client
import json
import os
import re
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote, urlsplit

from .util import write_json

PROMPT = "Call read_sample once, then summarize the note in one sentence."
SAMPLE = "The public library opens at 9 am and lends books for three weeks.\n"
EXTENSION = Path(__file__).with_name("extensions") / "read_sample.ts"
TRACE_NAME = "Read a public sample note"
TOKEN = re.compile(r"(?i)\b(?:sk-[\w-]{10,}|(?:bearer|api[_ -]?key|password)\s*[:= ]\s*[^\s,;]+)")


def _endpoint():
    url = urlsplit(os.environ.get("LANGFUSE_BASE_URL", "http://127.0.0.1:3000"))
    if (url.scheme != "http" or url.hostname not in {"localhost", "127.0.0.1"}
            or url.path not in {"", "/"} or url.query or url.fragment or url.username is not None):
        raise ValueError("LANGFUSE_BASE_URL must be a loopback HTTP origin")
    _ = url.port  # Reject invalid ports before starting the background worker.
    return url


def launch_sample(root: Path, model: str = "openai-codex/gpt-5.6-luna") -> dict:
    """Start the fixed task in the background and return the saved report path and trace URL."""
    url = _endpoint()
    project = quote(os.environ.get("LANGFUSE_PROJECT_ID", "pipeline-sample"), safe="")
    if not project or project in {".", ".."}:
        raise ValueError("LANGFUSE_PROJECT_ID must be a project ID")
    trace_id = uuid.uuid4().hex
    run_dir = (root / "runs" / "langfuse-sample" / trace_id).resolve()
    run_dir.mkdir(mode=0o700, parents=True)
    with (run_dir / "worker.log").open("wb") as log:
        subprocess.Popen([sys.executable, "-m", "pipeline.langfuse_sample", str(run_dir), model],
                         cwd=root, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                         start_new_session=True)
    return {"run_id": trace_id, "report_path": run_dir / "report.json",
            "trace_url": f"http://{url.netloc}/project/{project}/traces/{trace_id}"}


def _redactor():
    secrets = sorted({value for key, value in os.environ.items()
                      if key.endswith(("_KEY", "_TOKEN", "_PASSWORD", "_SECRET")) and len(value) >= 6},
                     key=len, reverse=True)

    def redact(text: str, limit: int = 16_384) -> str:
        for secret in secrets:
            text = text.replace(secret, "[REDACTED]")
        text = TOKEN.sub("[REDACTED]", text)
        return text if len(text) <= limit else text[:limit] + "… [truncated]"

    return redact


def _content(parts, kind="text") -> str:
    return "\n".join(part.get(kind, "") for part in parts if part.get("type") == kind)


def _run(run_dir: Path, model: str) -> None:
    url = _endpoint()
    redact = _redactor()
    warnings = set()
    slots = threading.BoundedSemaphore(16)
    root_id = uuid.uuid4().hex[:16]
    key = os.environ.get("LANGFUSE_PUBLIC_KEY", "")
    secret = os.environ.get("LANGFUSE_SECRET_KEY", "")
    headers = {"Content-Type": "application/json", "x-langfuse-ingestion-version": "4"}
    if key and secret:
        headers["Authorization"] = "Basic " + base64.b64encode(f"{key}:{secret}".encode()).decode()
    failed = threading.Event()

    def send(span):
        try:
            if failed.is_set():
                return
            body = {"resourceSpans": [{"scopeSpans": [{"spans": [span]}]}]}
            conn = http.client.HTTPConnection("127.0.0.1", url.port or 80, timeout=1)
            try:
                conn.request("POST", "/api/public/otel/v1/traces", json.dumps(body), headers)
                with conn.getresponse() as response:
                    if response.status != 200:
                        warnings.add(f"Langfuse: HTTP {response.status}")
                        failed.set()
                    elif json.loads(response.read(65536) or b"{}").get("partialSuccess", {}).get("rejectedSpans") not in (None, 0, "0"):
                        warnings.add("Langfuse rejected an observation")
                        failed.set()
            finally:
                conn.close()
        except (OSError, ValueError, http.client.HTTPException) as exc:
            warnings.add(f"Langfuse: {type(exc).__name__}")
            failed.set()
        finally:
            slots.release()

    with ThreadPoolExecutor(max_workers=1) as exporter:
        def observe(name, kind, start, *, root=False, error=False, **fields):
            if failed.is_set():
                return
            if not slots.acquire(blocking=False):
                warnings.add("Langfuse queue full: observations dropped")
                return
            attrs = {"langfuse.trace.name": TRACE_NAME, "langfuse.observation.type": kind}
            attrs.update((f"langfuse.observation.{k}", v if k == "model.name" else json.dumps(v, ensure_ascii=False))
                         for k, v in fields.items())
            span = {"traceId": run_dir.name, "spanId": root_id if root else uuid.uuid4().hex[:16],
                    "name": name, "startTimeUnixNano": str(start), "endTimeUnixNano": str(time.time_ns()),
                    "attributes": [{"key": k, "value": {"stringValue": v}} for k, v in attrs.items()]}
            if not root:
                span["parentSpanId"] = root_id
            if error:
                span["status"] = {"code": 2}
            exporter.submit(send, span)

        (run_dir / "sample.txt").write_text(SAMPLE, encoding="utf-8")
        observe(TRACE_NAME, "span", time.time_ns(), root=True, input=PROMPT)
        answer, tool_seen, model_error = "", False, False
        tool_starts = {}
        started = time.time_ns()
        argv = ["pi", "--mode", "json", "--print", "--no-session", "--no-extensions",
                "--no-skills", "--no-prompt-templates", "--no-context-files", "--no-themes",
                "--no-mcp", "--no-approve", "--offline", "--no-builtin-tools", "--tools", "read_sample",
                "-e", str(EXTENSION), "--model", model, "--thinking", "low",
                "--system-prompt", "You summarize a public note. Use only the read_sample tool.", "--", PROMPT]
        env = {key: value for key, value in os.environ.items() if not key.startswith("LANGFUSE_")}
        try:
            with (run_dir / "pi.jsonl").open("w", encoding="utf-8") as raw, \
                    subprocess.Popen(argv, cwd=run_dir, env=env, stdout=subprocess.PIPE,
                                     text=True, encoding="utf-8", errors="replace") as pi:
                timer = threading.Timer(90, pi.kill)
                timer.start()
                try:
                    for line in pi.stdout:
                        raw.write(line)
                        try:
                            event = json.loads(line)
                        except ValueError:
                            continue
                        kind = event.get("type")
                        message = event.get("message") or {}
                        now = time.time_ns()
                        if kind == "message_start" and message.get("role") == "assistant":
                            started = now
                        elif kind == "message_end" and message.get("role") == "assistant":
                            parts = message.get("content", [])
                            status = message.get("stopReason") in {"error", "aborted"}
                            model_error |= status
                            output = redact(_content(parts))
                            answer = output or answer
                            usage = message.get("usage") or {}
                            usage = {k: usage[k] for k in ("input", "output", "cacheRead", "cacheWrite", "reasoning")
                                     if isinstance(usage.get(k), int)}
                            observe("Model response", "generation", started, error=status, input=PROMPT,
                                    output={"text": output, "reasoning": redact(_content(parts, "thinking"))},
                                    usage_details=usage, **{"model.name": redact(message.get("model") or model)})
                        elif kind == "tool_execution_start" and event.get("toolName") == "read_sample":
                            tool_starts[event["toolCallId"]] = now
                        elif kind == "tool_execution_end" and event.get("toolCallId") in tool_starts:
                            status = bool(event.get("isError"))
                            tool_seen |= not status
                            observe("read_sample", "tool", tool_starts.pop(event["toolCallId"]), error=status,
                                    input={}, output=redact(_content((event.get("result") or {}).get("content", [])), 2048))
                    code = pi.wait()
                finally:
                    timer.cancel()
        except OSError as exc:
            print(f"Pi: {type(exc).__name__}", file=sys.stderr)
            code = -1
        ok = code == 0 and not model_error and tool_seen and bool(answer)
        observe("Result", "event", time.time_ns(), error=not ok, output={"ok": ok, "answer": answer})
    write_json(run_dir / "report.json", {"ok": ok, "answer": answer, "tool_called": tool_seen,
                                        "pi_exit_code": code, "warnings": sorted(warnings)})


if __name__ == "__main__":
    _run(Path(sys.argv[1]), sys.argv[2])
