"""Importable, type-checked fake SDK worker for Python SDK tests."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    import pytest

    from orno import JsonValue

    Frame = dict[str, JsonValue]

TESTS_DIR = Path(__file__).resolve().parent
SRC_DIR = TESTS_DIR.parent / "src"
SCHEMA_VERSION = 10
DEFAULT_USAGE: dict[str, JsonValue] = {
    "input_tokens": 0,
    "output_tokens": 0,
    "total_tokens": 0,
}


def send(message: Mapping[str, JsonValue]) -> None:
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


def read_stdin_frame() -> Frame | None:
    line = sys.stdin.readline()
    if not line:
        return None
    decoded = cast("JsonValue", json.loads(line))
    if not isinstance(decoded, dict):
        raise ValueError(f"expected JSON object frame, got {decoded!r}")
    return decoded


def ready_frame(
    *,
    run_id: str = "run_stub",
    version: str = "0.0.0",
    capabilities: list[str] | None = None,
    env: Mapping[str, JsonValue] | None = None,
) -> Frame:
    frame: Frame = {
        "type": "ready",
        "run_id": run_id,
        "version": version,
        "protocol": 1,
    }
    if capabilities is not None:
        frame["capabilities"] = list(capabilities)
    if env is not None:
        frame["env"] = dict(env)
    return frame


def event_frame(
    body: Mapping[str, JsonValue],
    *,
    seq: int = 1,
    timestamp: str = "2026-12-11T00:00:00Z",
) -> Frame:
    return {
        "type": "event",
        "event": {
            "schema_version": SCHEMA_VERSION,
            "seq": seq,
            "timestamp": timestamp,
            "event": dict(body),
        },
    }


def run_finished_event(
    *,
    run_id: str = "run_stub",
    ok: bool = True,
    output: JsonValue = None,
    error: Mapping[str, JsonValue] | None = None,
    usage: Mapping[str, JsonValue] | None = DEFAULT_USAGE,
    seq: int = 1,
    timestamp: str = "2026-12-11T00:00:00Z",
) -> Frame:
    body: Frame = {
        "type": "run_finished",
        "run_id": run_id,
        "ok": ok,
        "failed_nodes": [],
    }
    if usage is not None:
        body["usage"] = dict(usage)
    if error is not None:
        body["error"] = dict(error)
    else:
        body["output"] = output
    return event_frame(body, seq=seq, timestamp=timestamp)


def answer_value(text: str) -> Frame:
    return {
        "text": text,
        "state": {},
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }


def wait_for_file(path: Path, *, timeout_secs: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_secs
    while not path.exists():
        if time.monotonic() > deadline:
            sys.exit(f"stub: gave up waiting for {path}")
        time.sleep(0.01)


class ScriptedWorker:
    """Declarative step builder executed by `fake_worker.py`."""

    def __init__(self) -> None:
        self._steps: list[Frame] = []

    def send(self, frame: Mapping[str, JsonValue]) -> ScriptedWorker:
        self._steps.append({"op": "send", "frame": dict(frame)})
        return self

    def ready(
        self,
        *,
        run_id: str = "run_stub",
        version: str = "3.0.0",
        capabilities: list[str] | None = None,
        env: Mapping[str, JsonValue] | None = None,
    ) -> ScriptedWorker:
        return self.send(
            ready_frame(
                run_id=run_id,
                version=version,
                capabilities=capabilities,
                env=env,
            )
        )

    def refused(self, kind: str, message: str) -> ScriptedWorker:
        return self.send({"type": "refused", "kind": kind, "message": message})

    def read(self, *, save_env: str | None = None) -> ScriptedWorker:
        step: Frame = {"op": "read"}
        if save_env is not None:
            step["save_env"] = save_env
        self._steps.append(step)
        return self

    def started(self) -> ScriptedWorker:
        return self.send({"type": "started"})

    def close_stdin(self) -> ScriptedWorker:
        self._steps.append({"op": "close_stdin"})
        return self

    def sleep(self, seconds: float) -> ScriptedWorker:
        self._steps.append({"op": "sleep", "seconds": seconds})
        return self

    def stderr(self, text: str) -> ScriptedWorker:
        self._steps.append({"op": "stderr", "text": text})
        return self

    def finished(self, *, ok: bool = True, error: str | None = None) -> ScriptedWorker:
        frame: Frame = {"type": "finished", "ok": ok}
        if error is not None:
            frame["error"] = error
        return self.send(frame)

    def exit(self, code: int) -> ScriptedWorker:
        self._steps.append({"op": "exit", "code": code})
        return self

    def install(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
        return install_fake_worker(
            monkeypatch, tmp_path, "script", {"steps": list(self._steps)}
        )


def install_fake_worker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    mode: str,
    config: Mapping[str, JsonValue] | None = None,
) -> Path:
    """Install a launcher pointing ORNO_BINARY at `fake_worker.py` in `mode`."""
    config_path = tmp_path / "fake-worker-config.json"
    payload: Frame = {"workdir": str(tmp_path)}
    if config is not None:
        payload.update(config)
    config_path.write_text(json.dumps(payload), encoding="utf-8")
    launcher = tmp_path / "fake-worker"
    launcher.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        f"sys.path[:0] = [{str(TESTS_DIR)!r}, {str(SRC_DIR)!r}]\n"
        "import fake_worker\n"
        f"fake_worker.main({mode!r}, {str(config_path)!r})\n",
        encoding="utf-8",
    )
    launcher.chmod(0o700)
    monkeypatch.setenv("ORNO_BINARY", str(launcher))
    return tmp_path


def _run_script(config: Frame) -> None:
    raw_steps = config.get("steps", [])
    assert isinstance(raw_steps, list)
    for raw_step in raw_steps:
        assert isinstance(raw_step, dict)
        op = raw_step["op"]
        if op == "send":
            frame = raw_step["frame"]
            assert isinstance(frame, dict)
            send(frame)
        elif op == "read":
            line = sys.stdin.readline()
            save_env = raw_step.get("save_env")
            if line and isinstance(save_env, str):
                Path(os.environ[save_env]).write_text(line, encoding="utf-8")
        elif op == "close_stdin":
            os.close(0)
        elif op == "sleep":
            seconds = raw_step["seconds"]
            assert isinstance(seconds, (int, float))
            time.sleep(float(seconds))
        elif op == "stderr":
            text = raw_step["text"]
            assert isinstance(text, str)
            print(text, file=sys.stderr, flush=True)
        elif op == "exit":
            code = raw_step["code"]
            assert isinstance(code, int)
            sys.exit(code)


def _run_start_frame() -> None:
    pid_path = os.environ.get("ORNO_TEST_STALLED_START_PID")
    if pid_path is not None:
        Path(pid_path).write_text(str(os.getpid()), encoding="utf-8")
    send(ready_frame(version="0.0.0"))
    if pid_path is not None:
        time.sleep(10)
        sys.exit(0)
    start = read_stdin_frame()
    assert start is not None
    Path(os.environ["ORNO_TEST_START_FILE"]).write_text(
        json.dumps(start), encoding="utf-8"
    )
    send({"type": "started"})
    mode = os.environ.get("ORNO_TEST_RUN_FINISHED", "ok")
    usage_raw = os.environ.get("ORNO_TEST_RUN_USAGE")
    body: Frame = {
        "type": "run_finished",
        "run_id": "run_stub",
        "ok": True,
        "failed_nodes": [],
    }
    if usage_raw != "absent":
        body["usage"] = (
            cast("JsonValue", json.loads(usage_raw))
            if usage_raw
            else dict(DEFAULT_USAGE)
        )
    if mode == "failed":
        body["ok"] = False
        body["error"] = {"kind": "budget_exceeded", "budget_kind": "tokens"}
    else:
        body["output"] = None
    while (frame := read_stdin_frame()) is not None:
        if frame.get("type") in ("finish", "fail"):
            if mode != "omit":
                send(event_frame(body, seq=1, timestamp="2026-12-06T00:00:01Z"))
            if mode == "failed":
                send(
                    {
                        "type": "finished",
                        "ok": False,
                        "error": "the run budget was exceeded (tokens)",
                    }
                )
                sys.exit(1)
            send({"type": "finished", "ok": True})
            break


def _run_hung() -> None:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    Path(os.environ["ORNO_TEST_PID_FILE"]).write_text(
        str(os.getpid()), encoding="utf-8"
    )
    time.sleep(float(os.environ.get("ORNO_TEST_READY_DELAY", "0")))
    if os.environ.get("ORNO_TEST_SILENT") != "1":
        send(ready_frame(run_id="run_hung", version="0.0.0"))
    while True:
        time.sleep(1)


def _run_inherited_pipes(workdir: Path, escaped: bool) -> None:
    subprocess.Popen(
        [sys.executable, str(Path(__file__).resolve()), "--pipe-descendant"],
        cwd=workdir,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        start_new_session=escaped,
    )
    wait_for_file(workdir / "child-ready")
    send(ready_frame(version="3.0.0"))
    sys.stdin.readline()
    send({"type": "started"})
    sys.stdin.readline()
    print("worker final diagnostic", file=sys.stderr, flush=True)
    sys.exit(23)


def _run_pipe_descendant() -> None:
    def terminate(*_args: object) -> None:
        Path("terminated").touch()
        sys.exit(0)

    signal.signal(signal.SIGTERM, terminate)
    Path("child-ready").touch()
    while not Path("release-child").exists():
        time.sleep(0.02)
    Path("child-exited").touch()


def main(mode: str, config_path: str) -> None:
    config = cast("Frame", json.loads(Path(config_path).read_text(encoding="utf-8")))
    workdir = Path(cast(str, config["workdir"]))
    if mode == "script":
        _run_script(config)
    elif mode == "start_frame":
        _run_start_frame()
    elif mode == "hung":
        _run_hung()
    elif mode == "inherited_pipes":
        _run_inherited_pipes(workdir, bool(config.get("escaped")))
    else:
        import fake_worker_scenarios

        fake_worker_scenarios.run_scenario(mode, workdir)


if __name__ == "__main__":
    if len(sys.argv) == 2 and sys.argv[1] == "--pipe-descendant":
        _run_pipe_descendant()
    else:
        sys.exit(f"unexpected arguments: {sys.argv[1:]!r}")
