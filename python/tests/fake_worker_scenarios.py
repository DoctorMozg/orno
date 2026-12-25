"""Stateful fake worker scenarios for cancel, delta, drain, and hook tests."""

from __future__ import annotations

import json
import os
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, cast

from fake_worker import (
    answer_value,
    event_frame,
    read_stdin_frame,
    ready_frame,
    run_finished_event,
    send,
    wait_for_file,
)

if TYPE_CHECKING:
    from fake_worker import Frame
    from orno import JsonValue


def _send_deltas(call_id: int, node_id: str, texts: Sequence[str]) -> None:
    # One write and one flush, so the host reads every delta from one buffer.
    sys.stdout.write(
        "".join(
            json.dumps(
                {
                    "type": "delta",
                    "id": call_id,
                    "node_id": node_id,
                    "kind": "text",
                    "text": text,
                }
            )
            + "\n"
            for text in texts
        )
    )
    sys.stdout.flush()


def _cancelled_reply(call_id: int, node_id: str) -> Frame:
    return {
        "type": "reply",
        "id": call_id,
        "ok": False,
        "value": {
            "kind": "cancelled",
            "message": "cancelled by the embedder",
            "node_id": node_id,
        },
    }


def _substitute(value: JsonValue, call_id: int, second_id: int | None) -> JsonValue:
    if value == "$call":
        return call_id
    if value == "$second":
        return second_id
    if isinstance(value, dict):
        return {k: _substitute(v, call_id, second_id) for k, v in value.items()}
    return value


def _run_cancel() -> None:
    seq = 0

    def emit_event(body: Frame) -> None:
        nonlocal seq
        seq += 1
        send(event_frame(body, seq=seq))

    capabilities = (
        None if os.environ.get("ORNO_TEST_CAPABILITIES") == "absent" else ["cancel"]
    )
    send(ready_frame(version="0.0.0", capabilities=capabilities))
    with Path(os.environ["ORNO_TEST_FRAMES"]).open("a", encoding="utf-8") as record:

        def note(frame: Frame) -> None:
            keys = ("type", "id", "kind", "name")
            summary = {k: frame[k] for k in keys if k in frame}
            record.write(json.dumps(summary) + "\n")
            record.flush()

        start = read_stdin_frame()
        if start is None:
            return
        note(start)
        send({"type": "started"})
        # Not reading stdin keeps the host's call write stuck in drain() until go exists.
        go = os.environ.get("ORNO_TEST_GO_FILE")
        if go:
            deadline = time.monotonic() + 10
            while not os.path.exists(go) and time.monotonic() < deadline:
                time.sleep(0.01)
        counts: dict[str, int] = {}
        open_calls: dict[int, str] = {}
        while (frame := read_stdin_frame()) is not None:
            note(frame)
            kind = frame["type"]
            if kind == "call":
                name = cast(str, frame["name"])
                call_id = cast(int, frame["id"])
                counts[name] = counts.get(name, 0) + 1
                node = f"{name}#{counts[name]}"
                open_calls[call_id] = node
                emit_event({"type": "node_started", "node_id": node})
            elif kind == "cancel":
                call_id = cast(int, frame["id"])
                if call_id in open_calls:
                    node = open_calls.pop(call_id)
                    send(_cancelled_reply(call_id, node))
            elif kind in ("finish", "fail"):
                for call_id in open_calls:
                    send({"type": "reply", "id": call_id, "ok": True, "value": {}})
                emit_event(
                    {
                        "type": "run_finished",
                        "run_id": "run_stub",
                        "ok": True,
                        "failed_nodes": [],
                        "output": None,
                        "usage": {
                            "input_tokens": 0,
                            "output_tokens": 0,
                            "total_tokens": 0,
                        },
                    }
                )
                send({"type": "finished", "ok": True})
                break


def _run_delta() -> None:
    raw_caps = os.environ.get("ORNO_TEST_CAPABILITIES", '["cancel", "deltas"]')
    ready = ready_frame(version="0.0.0-stub")
    if raw_caps != "absent":
        ready["capabilities"] = cast("JsonValue", json.loads(raw_caps))
    send(ready)
    with Path(os.environ["ORNO_TEST_FRAMES"]).open("a", encoding="utf-8") as record:

        def read_and_note() -> Frame | None:
            frame = read_stdin_frame()
            if frame is None:
                return None
            record.write(json.dumps(frame) + "\n")
            record.flush()
            return frame

        read_and_note()
        send({"type": "started"})
        steps = cast(
            "list[Frame]",
            json.loads(os.environ.get("ORNO_TEST_STEPS", '[{"reply": "done"}]')),
        )
        counts: dict[str, int] = {}
        calls_seen = 0
        while (frame := read_and_note()) is not None:
            kind = frame["type"]
            if kind == "call":
                call_id = cast(int, frame["id"])
                name = cast(str, frame["name"])
                counts[name] = counts.get(name, 0) + 1
                node = f"{name}#{counts[name]}"
                calls_seen += 1
                second_id: int | None = None
                plan_steps: list[Frame] = (
                    steps if calls_seen == 1 else [{"reply": "again"}]
                )
                for step in plan_steps:
                    if "delta" in step:
                        send(
                            {
                                "type": "delta",
                                "id": call_id,
                                "node_id": node,
                                "kind": "text",
                                "text": step["delta"],
                            }
                        )
                    elif "deltas" in step:
                        _send_deltas(call_id, node, cast(list[str], step["deltas"]))
                    elif "frame" in step:
                        substituted = _substitute(step["frame"], call_id, second_id)
                        assert isinstance(substituted, dict)
                        send(substituted)
                    elif "wait_call" in step:
                        second = read_and_note()
                        assert second is not None and second["type"] == "call", second
                        second_id = cast(int, second["id"])
                    elif "wait_file" in step:
                        wait_for_file(Path(cast(str, step["wait_file"])))
                    elif "wait_cancel" in step:
                        while (seen := read_and_note()) is not None:
                            if seen["type"] == "cancel" and seen["id"] == call_id:
                                break
                    elif "reply" in step:
                        send(
                            {
                                "type": "reply",
                                "id": call_id,
                                "ok": True,
                                "value": answer_value(cast(str, step["reply"])),
                            }
                        )
                    elif "cancelled" in step:
                        send(_cancelled_reply(call_id, node))
            elif kind in ("finish", "fail"):
                if kind == "fail":
                    send({"type": "finished", "ok": False, "error": frame["message"]})
                    break
                send(run_finished_event())
                send({"type": "finished", "ok": True})
                break


def _run_drain() -> None:
    send(ready_frame(version="0.0.0-stub", capabilities=["cancel", "deltas"]))
    with Path(os.environ["ORNO_TEST_FRAMES"]).open("a", encoding="utf-8") as record:

        def read_and_note() -> Frame | None:
            frame = read_stdin_frame()
            if frame is None:
                return None
            keys = ("type", "id", "name", "stream")
            summary = {k: frame[k] for k in keys if k in frame}
            record.write(json.dumps(summary) + "\n")
            record.flush()
            return frame

        read_and_note()
        send({"type": "started"})
        for step in cast("list[Frame]", json.loads(os.environ["ORNO_TEST_STEPS"])):
            if "wait_file" in step:
                wait_for_file(Path(cast(str, step["wait_file"])))
            elif "deltas" in step:
                _send_deltas(1, "helper#1", cast(list[str], step["deltas"]))
        probe = os.environ.get("ORNO_TEST_PROBE")
        counts: dict[str, int] = {}
        open_calls: dict[int, str] = {}
        while (frame := read_and_note()) is not None:
            kind = frame["type"]
            if kind == "call":
                name = cast(str, frame["name"])
                call_id = cast(int, frame["id"])
                counts[name] = counts.get(name, 0) + 1
                node = f"{name}#{counts[name]}"
                if call_id == 1:
                    open_calls[1] = node
                    continue
                if frame.get("stream"):
                    _send_deltas(call_id, node, ["later"])
                send(
                    {
                        "type": "reply",
                        "id": call_id,
                        "ok": True,
                        "value": answer_value(f"{name} {call_id} done"),
                    }
                )
            elif kind == "cancel":
                call_id = cast(int, frame["id"])
                if call_id in open_calls:
                    if probe:
                        wait_for_file(Path(probe))
                    node = open_calls.pop(call_id)
                    send(_cancelled_reply(call_id, node))
            elif kind in ("finish", "fail"):
                for call_id in open_calls:
                    send(
                        {
                            "type": "reply",
                            "id": call_id,
                            "ok": True,
                            "value": answer_value("late"),
                        }
                    )
                send(run_finished_event())
                send({"type": "finished", "ok": True})
                break


def _run_hooks(workdir: Path) -> None:
    config = cast("Frame", json.loads((workdir / "scenario.json").read_text()))
    with (workdir / "received.jsonl").open("w", encoding="utf-8") as record:

        def read_and_note() -> Frame | None:
            line = sys.stdin.readline()
            if not line:
                return None
            record.write(line)
            record.flush()
            return cast("Frame", json.loads(line))

        def expect(kind: str) -> Frame:
            frame = read_and_note()
            if frame is None:
                sys.exit(0)
            assert frame["type"] == kind, frame
            return frame

        def answer(call: Frame, text: str) -> None:
            send(
                {
                    "type": "reply",
                    "id": call["id"],
                    "ok": True,
                    "value": answer_value(text),
                }
            )

        ready_extra = cast("Frame", config.get("ready", {"capabilities": ["hooks"]}))
        send(
            {
                "type": "ready",
                "run_id": "run_stub",
                "version": "0.0.0-stub",
                "protocol": 1,
                **ready_extra,
            }
        )
        expect("start")
        if "early_hook" in config:
            send(cast("Frame", config["early_hook"]))
        else:
            send({"type": "started"})
            if "concurrent_asks" in config:
                hooks = cast("list[Frame]", config["concurrent_asks"])
                calls = [expect("call") for _ in hooks]
                for hook in hooks:
                    send(hook)
                for _ in hooks:
                    expect("hook_result")
                for call in calls:
                    payload = cast("Frame", call["payload"])
                    answer(call, cast(str, payload["prompt"]))
            else:
                call = expect("call")
                for hook in cast("list[Frame]", config.get("asks", [])):
                    send(hook)
                    if config.get("disconnect_during_hook"):
                        while not (workdir / "disconnect").exists():
                            time.sleep(0.02)
                        sys.exit(7)
                    expect("hook_result")
                answer(call, "done")
        finish = read_and_note()
        if finish is not None:
            assert finish["type"] == "finish", finish
            send(
                run_finished_event(
                    output=finish["output"], timestamp="2026-12-12T00:00:00Z"
                )
            )
            send({"type": "finished", "ok": True})


def run_scenario(mode: str, workdir: Path) -> None:
    if mode == "cancel":
        _run_cancel()
    elif mode == "delta":
        _run_delta()
    elif mode == "drain":
        _run_drain()
    elif mode == "hooks":
        _run_hooks(workdir)
    else:
        raise ValueError(f"unknown fake worker scenario: {mode!r}")
