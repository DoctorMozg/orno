"""Run Python callbacks against Orno's native worker."""

from collections.abc import Callable, Mapping

from ._callback_tools import CallbackToolContext, CallbackToolFn
from ._hooks import LoopHooks
from ._options import (
    EventCallback,
    EventErrorPolicy,
    Plan,
    RunCallback,
    parse_options,
)
from ._session import _Session
from ._types import OutputT, RunResult
from ._worker import (
    DEFAULT_TIMEOUTS,
    PathInput,
    WorkerTimeouts,
    WorkerTransport,
    _Worker,
)

__all__ = [
    "CallbackToolContext",
    "CallbackToolFn",
    "EventCallback",
    "EventErrorPolicy",
    "PathInput",
    "Plan",
    "RunCallback",
    "run",
]


async def _run_with_timeouts(
    plan: Plan,
    callback: RunCallback[OutputT],
    *,
    cwd: PathInput | None = None,
    env: Mapping[str, str] | None = None,
    worker_env: Mapping[str, str] | None = None,
    secrets: Mapping[str, str] | None = None,
    on_event: EventCallback | None = None,
    on_event_error: EventErrorPolicy = "log",
    timeout_secs: float | None = None,
    max_parallel: int | None = None,
    excerpt_bytes: int | None = None,
    max_node_output_bytes: int | None = None,
    tools: Mapping[str, CallbackToolFn] | None = None,
    hooks: LoopHooks | None = None,
    record: PathInput | None = None,
    replay: PathInput | None = None,
    resume: PathInput | None = None,
    timeouts: WorkerTimeouts = DEFAULT_TIMEOUTS,
    on_stderr_line: Callable[[bytes], None] | None = None,
    wrap_worker: Callable[[_Worker], WorkerTransport] | None = None,
) -> RunResult[OutputT]:
    if not callable(plan) or not callable(callback):
        raise TypeError("orno.run() requires plan and run callbacks")
    cwd_path, worker_args, options = parse_options(
        cwd=cwd,
        env=env,
        secrets=secrets,
        on_event=on_event,
        on_event_error=on_event_error,
        timeout_secs=timeout_secs,
        max_parallel=max_parallel,
        excerpt_bytes=excerpt_bytes,
        max_node_output_bytes=max_node_output_bytes,
        tools=tools,
        hooks=hooks,
        record=record,
        replay=replay,
        resume=resume,
    )
    worker = await _Worker.start(
        cwd_path,
        worker_env,
        worker_args,
        timeouts=timeouts,
        on_stderr_line=on_stderr_line,
    )
    transport: WorkerTransport = worker
    try:
        if wrap_worker is not None:
            transport = wrap_worker(worker)
        return await _Session(
            transport,
            options.hooks,
            handshake_timeout_secs=timeouts.handshake,
        ).run(plan, callback, options)
    finally:
        await transport.close()


async def run(
    plan: Plan,
    callback: RunCallback[OutputT],
    *,
    cwd: PathInput | None = None,
    env: Mapping[str, str] | None = None,
    worker_env: Mapping[str, str] | None = None,
    secrets: Mapping[str, str] | None = None,
    on_event: EventCallback | None = None,
    on_event_error: EventErrorPolicy = "log",
    timeout_secs: float | None = None,
    max_parallel: int | None = None,
    excerpt_bytes: int | None = None,
    max_node_output_bytes: int | None = None,
    tools: Mapping[str, CallbackToolFn] | None = None,
    hooks: LoopHooks | None = None,
    record: PathInput | None = None,
    replay: PathInput | None = None,
    resume: PathInput | None = None,
) -> RunResult[OutputT]:
    """Validate a plan and execute a Python callback with the native Orno engine.

    A supplied worker_env replaces the worker's inherited process environment.
    The env mapping remains the pipeline data exposed in ctx.env. secrets maps
    each declared secret name to its value. timeout_secs bounds a hung worker
    and defaults to the budget's timeout_secs + 60. tools maps each of the
    plan's callback_tools to the function that serves it. hooks gates agent
    loop steps with handlers that allow by returning or abort by raising.
    record writes an NDJSON tape, replay executes strictly from a recorded tape,
    and resume replays a matching prefix before continuing live.
    """
    return await _run_with_timeouts(
        plan,
        callback,
        cwd=cwd,
        env=env,
        worker_env=worker_env,
        secrets=secrets,
        on_event=on_event,
        on_event_error=on_event_error,
        timeout_secs=timeout_secs,
        max_parallel=max_parallel,
        excerpt_bytes=excerpt_bytes,
        max_node_output_bytes=max_node_output_bytes,
        tools=tools,
        hooks=hooks,
        record=record,
        replay=replay,
        resume=resume,
    )
