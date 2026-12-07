import asyncio
import subprocess
import sys
from pathlib import Path
from typing import get_args

import orno
from orno import (
    EventEnvelope,
    EventType,
    KnownEvent,
    PlanContext,
    PlanSpec,
    RunContext,
    _events,
    is_event,
    run,
)

ROOT = Path(__file__).resolve().parents[2]
GENERATED = {
    get_args(cls.__annotations__["type"])[0]: cls for cls in get_args(KnownEvent)
}


def plan(_ctx: PlanContext) -> PlanSpec:
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 5},
        "commands": {"python": {"argv": [sys.executable, "-c"]}},
    }


async def succeed_then_fail(ctx: RunContext) -> bool:
    await ctx.cmd["python"](["print('ok')"])
    failed = await ctx.cmd["python"](["import sys; sys.exit(3)"])
    return failed.ok


def test_generated_files_match_the_schema() -> None:
    script = ROOT / "scripts" / "generate_event_types.py"
    checked = subprocess.run(
        [sys.executable, str(script), "--check"], capture_output=True, text=True
    )
    assert checked.returncode == 0, checked.stderr


def test_every_generated_name_is_exported() -> None:
    assert set(_events.__all__) <= set(orno.__all__)
    assert set(GENERATED) == set(get_args(EventType))


def test_emitted_events_match_their_generated_types() -> None:
    events: list[EventEnvelope] = []
    asyncio.run(run(plan, succeed_then_fail, on_event=events.append))
    seen = set()
    for envelope in events:
        event = envelope["event"]
        event_type = event["type"]
        assert event_type in GENERATED, f"no generated type for {event_type!r}"
        assert isinstance(event_type, str)
        cls = GENERATED[event_type]
        keys = set(event)
        assert cls.__required_keys__ <= keys, event
        assert keys <= cls.__required_keys__ | cls.__optional_keys__, event
        seen.add(event_type)
    assert {"run_started", "node_started", "node_finished", "run_finished"} <= seen
    failure = next(
        e["event"]["failure"]
        for e in events
        if e["event"]["type"] == "node_finished" and e["event"]["failure"] is not None
    )
    assert isinstance(failure, dict)
    assert failure["kind"] == "node_payload_failure"


def test_is_event_compares_the_type_tag() -> None:
    finished = {"type": "run_finished", "run_id": "r", "ok": True, "failed_nodes": []}
    assert is_event(finished, "run_finished")
    assert not is_event(finished, "run_started")
    assert not is_event({"type": "from_a_newer_engine"}, "run_finished")
