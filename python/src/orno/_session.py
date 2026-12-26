"""SDK session handshake, frame routing loop, and terminal outcome resolution."""

from __future__ import annotations

import asyncio
import inspect
import logging
import traceback
import warnings
from collections.abc import Awaitable, Mapping
from types import MappingProxyType
from typing import cast

from ._binary import UNKNOWN_VERSION, compatible, sdk_version
from ._callback_tools import _ToolServer, check_tools
from ._calls import _CallRegistry
from ._context import RunContext, create_run_context
from ._deadline import _RunDeadline, handshake_timeout
from ._events import RunUsage
from ._hooks import LoopHooks, _HookRunner
from ._options import Plan, RunCallback, _Options
from ._protocol import Finished, encode_frame
from ._types import (
    EventEnvelope,
    JsonValue,
    OrnoError,
    OutputT,
    PlanContext,
    PlanSpec,
    RunInfo,
    RunResult,
    is_run_usage,
)
from ._worker import DEFAULT_TIMEOUTS, WorkerTransport, _WorkerInputError

_LOG = logging.getLogger("orno._run")


def _protocol_error(message: str) -> OrnoError:
    return OrnoError(message, kind="protocol", details={"kind": "protocol"})


def _invalid_usage(
    event: Mapping[str, JsonValue], failure: dict[str, JsonValue] | None
) -> OrnoError:
    message = "Orno sent a run_finished event without valid usage"
    kind = failure.get("kind") if failure is not None else None
    # A failed run's own failure is the more useful error; the bad usage only adds context.
    if event.get("ok") is False and isinstance(kind, str):
        return OrnoError(message, kind=kind, details=failure)
    return _protocol_error(message)


def _hook_before_started() -> OrnoError:
    return _protocol_error("Orno requested a hook before the SDK session started")


def _warn_on_version_mismatch(worker: str) -> None:
    sdk = sdk_version()
    # A source checkout has no release version to compare.
    if sdk != UNKNOWN_VERSION and not compatible(sdk, worker):
        warnings.warn(
            f"Orno worker version {worker} does not match the SDK version {sdk}; "
            "their major.minor should be equal",
            RuntimeWarning,
            stacklevel=2,
        )


def _deliver_event(options: _Options, envelope: EventEnvelope) -> None:
    if options.on_event is None:
        return
    try:
        result: object = options.on_event(envelope)
        if inspect.isawaitable(result):
            if inspect.iscoroutine(result):
                result.close()
            raise TypeError("on_event must be synchronous; it returned an awaitable")
    except Exception:
        if options.on_event_error == "raise":
            raise
        _LOG.warning(
            "on_event raised for a %s event; the run continues",
            envelope["event"].get("type"),
            exc_info=True,
        )


class _Session:
    def __init__(
        self,
        worker: WorkerTransport,
        hooks: LoopHooks,
        *,
        handshake_timeout_secs: float = DEFAULT_TIMEOUTS.handshake,
    ) -> None:
        self._worker = worker
        self._calls = _CallRegistry(worker)
        self._tools = _ToolServer(worker.write)
        self._hooks = _HookRunner(hooks, worker.send)
        self._handshake_timeout = handshake_timeout_secs
        self._callback_error: Exception | None = None

    async def _invoke(
        self, callback: RunCallback[OutputT], ctx: RunContext
    ) -> tuple[OutputT] | None:
        try:
            try:
                candidate = callback(ctx)
                output = (
                    await candidate if isinstance(candidate, Awaitable) else candidate
                )
                frame = encode_frame({"type": "finish", "output": output})
            except _WorkerInputError:
                raise
            except Exception as exc:
                self._callback_error = exc
                self._hooks.stop()
                # The worker keeps the stack's last lines, the innermost frames.
                await self._worker.send(
                    {
                        "type": "fail",
                        "message": str(exc),
                        "error_type": type(exc).__name__,
                        "stack": "".join(traceback.format_exception(exc)),
                    }
                )
                return None
            self._hooks.stop()
            await self._worker.write(frame)
            # Engine events contain a redacted copy. Preserve the caller's actual value.
            return (output,)
        except BaseException:
            self._hooks.stop()
            self._worker.disconnect()
            raise

    async def _start(
        self, plan: Plan, options: _Options
    ) -> tuple[RunContext, dict[str, object], _RunDeadline]:
        try:
            async with asyncio.timeout(self._handshake_timeout):
                frame = await self._worker.read()
        except TimeoutError:
            raise handshake_timeout(
                self._worker.elapsed(), self._handshake_timeout
            ) from None
        if frame is None:
            status = await self._worker.close()
            raise OrnoError(self._worker.failure_message(status))
        if frame["type"] == "refused":
            await self._worker.close()
            raise OrnoError(
                frame["message"],
                kind=frame["kind"],
                details={"kind": frame["kind"]},
            )
        if frame["type"] == "hook":
            raise _hook_before_started()
        if frame["type"] != "ready":
            raise OrnoError("Orno did not open the SDK session")
        _warn_on_version_mismatch(frame["version"])
        self._calls.configure(frozenset(frame["capabilities"]), frame["version"])
        if options.hooks and "hooks" not in self._calls.capabilities:
            raise OrnoError(
                f"Orno worker {self._calls.worker_version} does not support loop hooks; "
                "upgrade orno to match the SDK",
                kind="protocol",
                details={
                    "kind": "protocol",
                    "capability": "hooks",
                    "worker_version": self._calls.worker_version,
                },
            )
        ready_env = frame.get("env")
        effective_env: Mapping[str, str] = (
            MappingProxyType(dict(ready_env)) if ready_env is not None else options.env
        )
        base = PlanContext(effective_env, RunInfo(frame["run_id"]))
        candidate: object = plan(base)
        if inspect.iscoroutine(candidate):
            candidate.close()
        if not isinstance(candidate, dict):
            raise TypeError("plan() must return a plan object synchronously")
        spec = cast(PlanSpec, candidate)
        if not options.replay or options.tools_explicit:
            check_tools(spec, options.tools)
        self._tools.configure(options.tools)
        start_frame: dict[str, object] = {
            "type": "start",
            "plan": spec,
            "env": dict(effective_env),
            "secrets": dict(options.secrets),
            **options.limits,
        }
        if options.hooks:
            start_frame["hooks"] = list(options.hooks)
        context = create_run_context(base, spec, self._calls.dispatch)
        run_deadline = _RunDeadline.arm(
            spec, options.timeout_secs, self._worker.elapsed()
        )
        return context, start_frame, run_deadline

    def _record_event(
        self,
        envelope: EventEnvelope,
        options: _Options,
        failure_details: dict[str, JsonValue] | None,
        run_usage: RunUsage | None,
    ) -> tuple[dict[str, JsonValue] | None, RunUsage | None]:
        event = envelope["event"]
        usage_error = None
        if event.get("type") == "run_finished":
            details = event.get("error")
            if isinstance(details, dict):
                failure_details = details.copy()
            usage = event.get("usage")
            if is_run_usage(usage):
                run_usage = usage.copy()
            else:
                usage_error = _invalid_usage(event, failure_details)
        _deliver_event(options, envelope)
        if usage_error is not None:
            raise usage_error
        return failure_details, run_usage

    async def _finish_run(
        self,
        run_id: str,
        invocation: asyncio.Task[tuple[OutputT] | None] | None,
        terminal: Finished | None,
        failure_details: dict[str, JsonValue] | None,
        run_usage: RunUsage | None,
    ) -> RunResult[OutputT]:
        status = await self._worker.close()
        kind = failure_details.get("kind") if failure_details is not None else None
        if terminal is not None and not terminal["ok"]:
            message = terminal["error"]
        elif terminal is None or status != 0 or invocation is None:
            message = self._worker.failure_message(status)
        else:
            returned = await invocation
            if returned is None:
                raise OrnoError("Orno finished without a callback result")
            if run_usage is None:
                raise _protocol_error("Orno finished without a run_finished event")
            return RunResult(run_id, returned[0], run_usage)

        if failure_details is not None and run_usage is not None:
            # A RunUsage is a JSON object; dict invariance hides that from mypy.
            failure_details["spend"] = cast(JsonValue, run_usage)
        error = (
            OrnoError(message, kind=kind, details=failure_details)
            if isinstance(kind, str)
            else OrnoError(message)
        )
        if self._callback_error is not None:
            raise error from self._callback_error
        raise error

    async def run(
        self, plan: Plan, callback: RunCallback[OutputT], options: _Options
    ) -> RunResult[OutputT]:
        ctx, start_frame, run_deadline = await self._start(plan, options)
        invocation: asyncio.Task[tuple[OutputT] | None] | None = None
        terminal: Finished | None = None
        failure_details: dict[str, JsonValue] | None = None
        run_usage: RunUsage | None = None
        deadline = asyncio.timeout(run_deadline.timeout)
        try:
            try:
                async with deadline:
                    try:
                        await self._worker.send(start_frame)
                    except _WorkerInputError:
                        self._worker.disconnect()
                    while frame := await self._worker.read():
                        match frame["type"]:
                            case "event":
                                failure_details, run_usage = self._record_event(
                                    frame["event"], options, failure_details, run_usage
                                )
                            case "started" if invocation is None:
                                invocation = asyncio.create_task(
                                    self._invoke(callback, ctx)
                                )
                            case "refused":
                                if invocation is not None:
                                    raise _protocol_error(
                                        "Orno refused an already-started SDK run"
                                    )
                                raise OrnoError(
                                    frame["message"],
                                    kind=frame["kind"],
                                    details={"kind": frame["kind"]},
                                )
                            case "reply" if invocation is not None:
                                self._calls.on_reply(frame)
                            case "delta":
                                self._calls.on_delta(frame)
                            case "tool_call" if invocation is not None:
                                self._tools.start(frame)
                            case "hook":
                                if invocation is None:
                                    raise _hook_before_started()
                                self._hooks.start(frame)
                            case "finished":
                                if invocation is None and frame["ok"]:
                                    raise _protocol_error(
                                        "Orno finished before the run started"
                                    )
                                terminal = frame
                                break
                            case _:
                                raise OrnoError(
                                    f"Unexpected Orno SDK message {frame['type']!r}"
                                )
            except TimeoutError:
                if not deadline.expired():
                    raise
                raise run_deadline.expired(self._worker.elapsed()) from None
            finally:
                # No hook reply should race the worker shutdown.
                self._hooks.stop()

            return await self._finish_run(
                ctx.run.id, invocation, terminal, failure_details, run_usage
            )
        finally:
            # Cancel the task first so callbacks see a real task cancellation.
            if invocation is not None:
                invocation.cancel()
            tool_tasks = self._tools.cancel_pending()
            self._calls.stop()
            if invocation is not None:
                await asyncio.gather(invocation, return_exceptions=True)
            await asyncio.gather(*tool_tasks, return_exceptions=True)
