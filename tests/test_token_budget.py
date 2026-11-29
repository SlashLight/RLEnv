"""No inference: real pinned pi loads the extension against an in-process SSE stub."""
import json
import shutil
import threading
import time
from pathlib import Path
from unittest.mock import Mock

import pytest

from pipeline.config import Config
from pipeline.pi_rpc import PiError, PiSession
from pipeline.runlog import EventLog


def test_session_stop_precedence_and_remote_boundary(tmp_path):
    log = EventLog(tmp_path, "budget-test")
    try:
        session = PiSession(Config("p", "m"), log, tmp_path, Path("bridge.ts"),
                            "url", "token", "p", "m", "off")
        session._inspect({"type": "extension_ui_request", "method": "notify", "message":
                          "PIPELINE_BUDGET:" + json.dumps({
                              "event": "request_complete", "usage": {"stop_reason": "usage_unknown"}})})
        session._inspect({"type": "message_end", "message": {
            "role": "assistant", "stopReason": "error", "errorMessage": "blocked"}})
        assert session.wait_settled(time.monotonic() + 1) == "usage_unknown"
        session.submitted.set()
        assert session.wait_settled(time.monotonic() + 1) == "submitted"
        session.local = False
        session.api_error = None
        session._settled.set()
        assert session.wait_settled(time.monotonic() + 1) == "settled"
        assert "PIPELINE_LOCAL" not in session._env()
    finally:
        log.close()


def test_local_settled_continues_until_submission(tmp_path):
    log = EventLog(tmp_path, "continue-test")
    try:
        session = PiSession(Config("p", "m"), log, tmp_path, Path("bridge.ts"),
                            "url", "token", "p", "m", "off")
        session._settled.set()
        def submit(_text):
            session.submitted.set()
            return {"success": True}
        session.prompt = Mock(side_effect=submit)
        assert session.wait_settled(time.monotonic() + 1) == "submitted"
        session.prompt.assert_called_once()
    finally:
        log.close()


def test_version_pin_rejects_other_builds(tmp_path, monkeypatch):
    monkeypatch.setattr("pipeline.pi_rpc.shutil.which", lambda _: "/pi")
    monkeypatch.setattr("pipeline.pi_rpc.subprocess.run", lambda *a, **k: Mock(stdout="1.5.3\n"))
    log = EventLog(tmp_path, "pin-test")
    try:
        session = PiSession(Config("p", "m"), log, tmp_path, Path("bridge.ts"),
                            "url", "token", "p", "m", "off")
        with pytest.raises(PiError, match="requires pi 1.5.2"):
            session._argv()
    finally:
        log.close()


STUB = r'''
import { writeFileSync } from "node:fs";
const plans = PLANS;
const requests = [];
export default function () {
    globalThis.fetch = async (input, init) => {
        if (!String(input).includes("/chat/completions")) throw new Error("unexpected network request");
        const payload = JSON.parse(init.body);
        requests.push(payload);
        writeFileSync(CALLS, JSON.stringify(requests));
        const plan = plans[requests.length - 1];
        if (!plan) throw new Error("unexpected extra upstream request");
        if (plan.http_error) return new Response("unavailable", { status: 503 });
        const base = { id: "stub", object: "chat.completion.chunk", model: payload.model, created: 1 };
        const chunks = [
            { ...base, choices: [{ index: 0, delta: { role: "assistant", content: plan.text ?? "ok" }, finish_reason: null }] },
            { ...base, choices: [{ index: 0, delta: {}, finish_reason: "stop" }] },
        ];
        // Usage deliberately comes after the finish chunk, in a separate body chunk.
        if ("usage" in plan) chunks.push({ ...base, choices: [], usage: plan.usage });
        const frames = chunks.map(chunk => "data: " + JSON.stringify(chunk) + "\n\n");
        if (!plan.truncated) frames.push("data: [DONE]\n\n");
        const encoder = new TextEncoder();
        let index = 0;
        return new Response(new ReadableStream({
            pull(controller) {
                if (index === frames.length) controller.close();
                else controller.enqueue(encoder.encode(frames[index++]));
            },
        }), { headers: { "Content-Type": "text/event-stream" } });
    };
}
'''


@pytest.fixture
def pinned_session(tmp_path):
    if shutil.which("pi") is None:
        pytest.skip("requires installed pi 1.5.2 (no model or credentials required)")
    sessions = []
    logs = []
    def make(plans):
        probe = tmp_path / "stub.ts"
        calls = tmp_path / "calls.json"
        probe.write_text(STUB.replace("PLANS", json.dumps(plans)).replace("CALLS", json.dumps(str(calls))))
        log = EventLog(tmp_path, "pinned-test")
        logs.append(log)
        cfg = Config("openrouter", "openai/gpt-4o-mini", api_key="stub-not-a-secret")
        bridge = Path(__file__).resolve().parents[1] / "pipeline/extensions/sandbox_bridge.ts"
        session = PiSession(cfg, log, tmp_path, bridge, "http://unused.invalid", "unused",
                            cfg.provider, cfg.model, cfg.thinking)
        argv = session._argv
        session._argv = lambda: [*argv(), "-e", str(probe)]
        sessions.append(session)
        return session, calls
    yield make
    for session in sessions:
        session.close()
    for log in logs:
        log.close()


def prompt_settled(session, text="research"):
    session._settled.clear()
    assert session.prompt(text)["success"]
    assert session._settled.wait(15), "stub pi did not settle"


def usage(session):
    return json.loads(session.usage_path.read_text())


def test_pinned_context_window_does_not_cap_cumulative_usage(pinned_session):
    session, calls = pinned_session([
        {"usage": {"prompt_tokens": 5, "completion_tokens": 0, "cost": 0,
                   "prompt_tokens_details": {"cached_tokens": 3},
                   "completion_tokens_details": {"reasoning_tokens": 10}}},
        {"usage": {"prompt_tokens": 90000, "completion_tokens": 3, "cost": 0.25}},
        {"usage": {"prompt_tokens": 90000, "completion_tokens": 3, "cost": 0.25}},
    ])
    session.start()
    window = usage(session)["context_window"]
    assert session.command("set_auto_compaction", enabled=False)["success"]
    prompt_settled(session)
    first = usage(session)
    assert first["total_tokens"] == 5 and first["usage_reliable"]
    assert first["cost"] == {"kind": "provider_total", "value": 0, "currency": "USD"}
    prompt_settled(session, "tool follow-up")
    prompt_settled(session, "another research turn")
    state = usage(session)
    assert state["context_window"] == window
    assert state["context_tokens"] == 90003 < window < state["total_tokens"]
    assert state["total_tokens"] == 180011
    assert state["stop_reason"] is None and state["usage_reliable"]
    assert state["cost"]["value"] == 0.5
    assert len(json.loads(calls.read_text())) == 3


@pytest.mark.parametrize("plan", [
    {}, {"usage": {}}, {"usage": {"prompt_tokens": 1}},
    {"usage": {"prompt_tokens": 1, "completion_tokens": -1}},
    {"usage": {"prompt_tokens": "1", "completion_tokens": 0}},
    {"usage": {"prompt_tokens": 1.5, "completion_tokens": 0}},
    {"usage": {"prompt_tokens": 1, "completion_tokens": 0}, "truncated": True},
    {"http_error": True},
])
def test_pinned_unknown_blocks_next_request_without_transport_retries(pinned_session, plan):
    session, calls = pinned_session([plan])
    session.start()
    prompt_settled(session)
    assert session.wait_settled(time.monotonic() + 1) == "usage_unknown"
    assert session.api_error
    prompt_settled(session, "must not reach transport")
    assert len(json.loads(calls.read_text())) == 1
    state = usage(session)
    assert not state["usage_reliable"]
    assert state["cost"]["kind"] == "unknown" and state["cost"]["value"] is None


def test_pinned_auto_compaction_reduces_context_without_resetting_totals(pinned_session):
    text = "context " * 16000
    session, calls = pinned_session([
        {"text": text, "usage": {"prompt_tokens": 10000, "completion_tokens": 10}},
        {"text": "ok", "usage": {"prompt_tokens": 127000, "completion_tokens": 10}},
        {"text": "summary", "usage": {"prompt_tokens": 5000, "completion_tokens": 100}},
        {"text": "continued", "usage": {"prompt_tokens": 6000, "completion_tokens": 10}},
    ])
    session.start()
    window = usage(session)["context_window"]
    prompt_settled(session, "first research turn")
    prompt_settled(session, text)
    prompt_settled(session, "research after compaction")
    state = usage(session)
    assert state["requests"] == 4
    assert state["total_tokens"] == 148130 > window
    assert state["context_tokens"] == 6010 < 127010
    assert state["context_window"] == window
    assert state["stop_reason"] is None
    assert len(json.loads(calls.read_text())) == 4


def test_missing_extension_readiness_never_starts_research(pinned_session, monkeypatch):
    session, calls = pinned_session([])
    original = session._argv
    def without_budget():
        argv = original()
        extension = str(Path(__file__).resolve().parents[1] / "pipeline/extensions/token_budget.ts")
        index = argv.index(extension)
        del argv[index - 1:index + 1]
        return argv
    monkeypatch.setattr(session, "_argv", without_budget)
    monkeypatch.setattr(session._budget_ready, "wait", lambda _timeout: False)
    with pytest.raises(PiError, match="did not become ready"):
        session.start()
    assert not calls.exists()
    assert not usage(session)["ready"]
