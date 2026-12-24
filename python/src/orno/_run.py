"""Run Python callbacks against Orno's native worker."""

import asyncio
import inspect
import logging
import math
import os
import signal
import time
import traceback
import warnings
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import Context
from dataclasses import dataclass
from functools import partial
from os import PathLike
from types import MappingProxyType
from typing import Literal, TypeAlias, TypeVar, cast

from ._binary import UNKNOWN_VERSION, binary_path, compatible, sdk_version
from ._context import RunContext, create_run_context
from ._events import RunUsage
from ._hooks import LoopHooks, _HookRunner, _hook_map
from ._protocol import (
    CallFrame,
    CallRequest,
    Delta,
    DeltaCallback,
    EngineFrame,
    Finished,
    Reply,
    StreamDelta,
    ToolCall,
    call_error,
    decode_frame,
    encode_frame,
)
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

Plan: TypeAlias = Callable[[PlanContext], PlanSpec]
RunCallback: TypeAlias = Callable[[RunContext], OutputT | Awaitable[OutputT]]
EventCallback: TypeAlias = Callable[[EventEnvelope], None]


@dataclass(frozen=True, slots=True)
class CallbackToolContext:
    """The agent node that requested a callback tool."""

    agent_node_id: str


# JsonValue is a recursive string alias, so the return union stays a forward reference.
_LegacyCallbackTool: TypeAlias = Callable[
    [dict[str, JsonValue]], "JsonValue | Awaitable[JsonValue]"
]
_ContextCallbackTool: TypeAlias = Callable[
    [dict[str, JsonValue], CallbackToolContext], "JsonValue | Awaitable[JsonValue]"
]
CallbackToolFn: TypeAlias = _LegacyCallbackTool | _ContextCallbackTool
EventErrorPolicy: TypeAlias = Literal["log", "raise"]
PathInput: TypeAlias = str | PathLike[str]

_LOG = logging.getLogger(__name__)
# JSON can escape each byte of the worker's two 8 MiB command streams.
_FRAME_LIMIT = 128 * 1024**2
_STDERR_LIMIT = 8 * 1024
_SHUTDOWN_TIMEOUT: float = 10
_TERMINATE_TIMEOUT: float = 3
_KILL_TIMEOUT: float = 3
_HANDSHAKE_TIMEOUT: float = 30
# The worker enforces the budget itself; this margin covers MCP setup and drain.
_TIMEOUT_MARGIN = 60
_DELTA_OUTCOME_POLL_SECS = 0.01


class _WorkerInputError(OrnoError):
    """The worker's stdin closed before a frame was delivered."""


class _Worker:
    def __init__(
        self, process: asyncio.subprocess.Process, spawned: float, grouped: bool
    ) -> None:
        stdin, stdout, stderr = process.stdin, process.stdout, process.stderr
        assert stdin is not None and stdout is not None and stderr is not None
        self._process = process
        self._spawned = spawned
        self._grouped = grouped
        self._closed = False
        self._stdin = stdin
        self._stdout = stdout
        self._stderr_tail = b""
        self._diagnostics = asyncio.create_task(self._read_diagnostics(stderr))

    @classmethod
    async def start(
        cls,
        cwd: PathInput | None,
        worker_env: Mapping[str, str] | None,
        worker_args: Sequence[str] = (),
    ) -> "_Worker":
        spawned = time.monotonic()
        grouped = os.name == "posix"
        try:
            binary = binary_path()
            process = await asyncio.create_subprocess_exec(
                binary,
                "sdk-run",
                *worker_args,
                cwd=cwd,
                env=None if worker_env is None else dict(worker_env),
                # Keep terminal signals away so only the SDK stops the worker.
                start_new_session=grouped,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                limit=_FRAME_LIMIT,
            )
        except OSError as exc:
            _LOG.debug("Could not start Orno: %s", exc)
            raise OrnoError(f"Could not start Orno: {exc}") from exc
        _LOG.debug("Started Orno worker with PID %s", process.pid)
        return cls(process, spawned, grouped)

    def elapsed(self) -> float:
        """Seconds since the worker was spawned."""
        return time.monotonic() - self._spawned

    async def _read_diagnostics(self, stderr: asyncio.StreamReader) -> None:
        while chunk := await stderr.read(_STDERR_LIMIT):
            self._stderr_tail = (self._stderr_tail + chunk)[-_STDERR_LIMIT:]

    async def read(self) -> EngineFrame | None:
        try:
            line = await self._stdout.readline()
        except ValueError as exc:
            raise OrnoError("The Orno SDK frame exceeded the pipe limit") from exc
        return decode_frame(line) if line else None

    async def send(self, frame: Mapping[str, object]) -> None:
        await self.write(encode_frame(frame))

    def send_nowait(self, frame: Mapping[str, object]) -> None:
        """Buffer a frame without waiting for drain(); never raises."""
        if self._stdin.is_closing():
            _LOG.debug("Orno worker input is closed; dropped a %s frame", frame["type"])
            return
        try:
            self._stdin.write(encode_frame(frame))
        except ConnectionError as exc:
            _LOG.debug("Could not send a %s frame to Orno: %s", frame["type"], exc)

    async def write(self, frame: bytes) -> None:
        self.enqueue(frame)
        await self.drain()

    def enqueue(self, frame: bytes) -> None:
        """Buffer a frame now, so it precedes any frame written after it."""
        if self._stdin.is_closing():
            raise _WorkerInputError("The Orno worker is disconnected")
        try:
            self._stdin.write(frame)
        except ConnectionError as exc:
            raise _WorkerInputError("The Orno worker closed its input") from exc

    async def drain(self) -> None:
        try:
            await self._stdin.drain()
        except ConnectionError as exc:
            raise _WorkerInputError("The Orno worker closed its input") from exc

    def disconnect(self) -> None:
        self._stdin.close()

    async def _drain_exit(self) -> int:
        while await self._stdout.read(64 * 1024):
            pass
        status = await self._process.wait()
        await asyncio.shield(self._diagnostics)
        return status

    async def _exit_within(self, seconds: float) -> int | None:
        try:
            async with asyncio.timeout(seconds):
                return await self._drain_exit()
        except TimeoutError:
            return None

    def _signal(self, *, force: bool) -> None:
        try:
            if self._grouped:
                os.killpg(
                    self._process.pid, signal.SIGKILL if force else signal.SIGTERM
                )
            elif force:
                self._process.kill()
            else:
                self._process.terminate()
        except ProcessLookupError:
            _LOG.debug("Orno worker PID %s already exited", self._process.pid)

    async def close(self) -> int | None:
        """Stop the worker: stdin EOF, then SIGTERM (POSIX), then SIGKILL."""
        if self._closed:
            return self._process.returncode
        pid = self._process.pid
        try:
            self.disconnect()
            status = await self._exit_within(_SHUTDOWN_TIMEOUT)
            if status is None and self._grouped:
                _LOG.warning(
                    "Orno worker PID %s ignored stdin EOF, sending SIGTERM", pid
                )
                self._signal(force=False)
                status = await self._exit_within(_TERMINATE_TIMEOUT)
            if status is None:
                _LOG.warning("Orno worker PID %s did not stop, killing it", pid)
                self._signal(force=True)
                status = await self._exit_within(_KILL_TIMEOUT)
            return status if status is not None else self._process.returncode
        except asyncio.CancelledError:
            self._signal(force=True)
            raise
        finally:
            self._closed = True
            # A descendant can retain stdout/stderr after the worker exits.
            # asyncio.Process has no public method to close its read pipes.
            stdin_transport = self._stdin.transport
            if stdin_transport.get_write_buffer_size():
                stdin_transport.abort()
            transport = cast(
                asyncio.SubprocessTransport, getattr(self._process, "_transport")
            )
            transport.close()
            self._diagnostics.cancel()

    def failure_message(self, status: int | None) -> str:
        diagnostics = self._stderr_tail.decode("utf-8", errors="replace").strip()
        if diagnostics:
            return diagnostics
        if status is None:
            return "Orno worker did not exit during SDK shutdown"
        return f"Orno stopped with exit code {status} before finishing"


@dataclass(frozen=True, slots=True)
class _Options:
    env: Mapping[str, str]
    secrets: Mapping[str, str]
    limits: Mapping[str, int]
    on_event: EventCallback | None
    on_event_error: EventErrorPolicy
    timeout_secs: float | None
    tools: Mapping[str, _ContextCallbackTool]
    hooks: LoopHooks
    replay: bool
    tools_explicit: bool


def _handshake_timeout(elapsed: float) -> OrnoError:
    return OrnoError(
        "The Orno worker did not open the SDK session "
        f"within {_HANDSHAKE_TIMEOUT:g} seconds",
        kind="worker_timeout",
        details={
            "kind": "worker_timeout",
            "phase": "handshake",
            "elapsed_secs": elapsed,
            "timeout_secs": _HANDSHAKE_TIMEOUT,
        },
    )


class _DeltaSink:
    """An on_delta handler and the future its caller awaits."""

    def __init__(
        self, handler: DeltaCallback, caller: asyncio.Future[JsonValue]
    ) -> None:
        self.handler = handler
        # Task.cancel() cancels this future at once, and uncancel() cannot undo that.
        self.caller = caller


@dataclass(frozen=True, slots=True)
class _RunDeadline:
    """The run-phase timer, armed once the start frame is sent."""

    timeout: float
    budget: int | None
    armed_at: float

    @classmethod
    def arm(
        cls, spec: PlanSpec, requested: float | None, armed_at: float
    ) -> "_RunDeadline":
        budget_spec = spec.get("budget")
        seconds = (
            budget_spec.get("timeout_secs") if isinstance(budget_spec, dict) else None
        )
        # The worker rejects an invalid budget before the run starts.
        budget = (
            seconds
            if isinstance(seconds, int)
            and not isinstance(seconds, bool)
            and seconds > 0
            else None
        )
        if requested is not None:
            timeout = requested
        else:
            timeout = (budget or 0) + _TIMEOUT_MARGIN
        return cls(timeout, budget, armed_at)

    def expired(self, elapsed: float) -> OrnoError:
        details: dict[str, JsonValue] = {
            "kind": "worker_timeout",
            "phase": "run",
            "elapsed_secs": elapsed,
            "timeout_secs": self.timeout,
            "margin_secs": _TIMEOUT_MARGIN,
        }
        if self.budget is not None:
            details["budget_secs"] = self.budget
        total = self.armed_at + self.timeout
        return OrnoError(
            f"The Orno worker did not finish the run within {total:.1f} seconds "
            f"of starting ({self.timeout:g} s run timeout after a "
            f"{self.armed_at:.1f} s handshake)",
            kind="worker_timeout",
            details=details,
        )


_FutureResult = TypeVar("_FutureResult")


def _outcome(future: asyncio.Future[_FutureResult]) -> BaseException | None:
    """The exception a finished, uncancelled future holds, marked as retrieved."""
    if not future.done() or future.cancelled():
        return None
    return future.exception()


def _warn_delta_failure(node_id: str, error: BaseException) -> None:
    _LOG.warning("on_delta raised for %s; the call continues", node_id, exc_info=error)


def _report_delta_outcome(node_id: str, future: asyncio.Future[_FutureResult]) -> None:
    if (error := _outcome(future)) is not None:
        _warn_delta_failure(node_id, error)


def _poll_delta_outcome(node_id: str, future: asyncio.Future[_FutureResult]) -> None:
    if future.done():
        _report_delta_outcome(node_id, future)
        return
    asyncio.get_running_loop().call_later(
        _DELTA_OUTCOME_POLL_SECS, _poll_delta_outcome, node_id, future
    )


def _observe_delta_outcome(node_id: str, future: asyncio.Future[_FutureResult]) -> None:
    if future.done():
        _report_delta_outcome(node_id, future)
        return
    loop = asyncio.get_running_loop()
    if future.get_loop() is loop:
        future.add_done_callback(partial(_report_delta_outcome, node_id))
        return
    # An owner may already be closed or close later. Registering on it can
    # make the producer's set_exception() raise while scheduling the callback.
    loop.call_soon(_poll_delta_outcome, node_id, future, context=Context())


def _invalid_usage(
    event: Mapping[str, JsonValue], failure: dict[str, JsonValue] | None
) -> OrnoError:
    message = "Orno sent a run_finished event without valid usage"
    kind = failure.get("kind") if failure is not None else None
    # A failed run's own failure is the more useful error; the bad usage only adds context.
    if event.get("ok") is False and isinstance(kind, str):
        return OrnoError(message, kind=kind, details=failure)
    return OrnoError(message, kind="protocol", details={"kind": "protocol"})


def _hook_before_started() -> OrnoError:
    return OrnoError(
        "Orno requested a hook before the SDK session started",
        kind="protocol",
        details={"kind": "protocol"},
    )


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


def _check_tools(spec: PlanSpec, tools: Mapping[str, _ContextCallbackTool]) -> None:
    """Every declared callback tool needs a handler, and every handler a declaration."""
    declared_tools = spec.get("callback_tools")
    declared = set(declared_tools) if isinstance(declared_tools, dict) else set()
    missing = sorted(declared - set(tools))
    extra = sorted(set(tools) - declared)
    if not missing and not extra:
        return
    problems = []
    if missing:
        problems.append(f"no handler in tools= for callback_tools {missing}")
    if extra:
        problems.append(f"tools= handlers {extra} have no callback_tools declaration")
    raise ValueError("The tools do not match the plan: " + "; ".join(problems))


class _Session:
    def __init__(self, worker: _Worker, hooks: LoopHooks) -> None:
        self._worker = worker
        self._pending: dict[int, asyncio.Future[JsonValue]] = {}
        self._delta_sinks: dict[int, _DeltaSink] = {}
        self._next_id = 0
        self._stopped = False
        self._capabilities: frozenset[str] = frozenset()
        self._worker_version = ""
        self._warned_no_cancel = False
        self._callback_error: Exception | None = None
        self._tools: Mapping[str, _ContextCallbackTool] = MappingProxyType({})
        self._tool_tasks: set[asyncio.Task[None]] = set()
        self._hooks = _HookRunner(hooks, worker.send)

    async def _call_tool(self, call: ToolCall) -> None:
        name = call["tool"]
        try:
            candidate = self._tools[name](
                call["args"], CallbackToolContext(call["agent_node_id"])
            )
            content = await candidate if isinstance(candidate, Awaitable) else candidate
            reply = encode_frame(
                {
                    "type": "tool_result",
                    "id": call["id"],
                    "ok": True,
                    "content": content,
                }
            )
        except Exception as exc:
            _LOG.warning(
                "Callback tool %r raised; the model receives the error",
                name,
                exc_info=True,
            )
            reply = encode_frame(
                {
                    "type": "tool_result",
                    "id": call["id"],
                    "ok": False,
                    "content": f"{type(exc).__name__}: {exc}",
                }
            )
        try:
            await self._worker.write(reply)
        except OrnoError:
            _LOG.debug("Orno ended before callback tool %r answered", name)

    def _start_tool(self, call: ToolCall) -> None:
        task = asyncio.create_task(self._call_tool(call))
        self._tool_tasks.add(task)
        task.add_done_callback(self._tool_tasks.discard)

    async def _dispatch(
        self, request: CallRequest, *, on_delta: DeltaCallback | None = None
    ) -> JsonValue:
        if self._stopped:
            raise OrnoError("The Orno run has already ended")
        if on_delta is not None and "deltas" not in self._capabilities:
            raise OrnoError(
                f"Orno worker {self._worker_version} does not support "
                "streamed text deltas (on_delta); upgrade orno to match the SDK",
                kind="protocol",
                details={
                    "kind": "protocol",
                    "capability": "deltas",
                    "worker_version": self._worker_version,
                },
            )
        self._next_id += 1
        call_id = self._next_id
        frame: CallFrame = {
            "type": "call",
            "id": call_id,
            "kind": request["kind"],
            "name": request["name"],
            "payload": request["payload"],
        }
        if "phase" in request:
            frame["phase"] = request["phase"]
        if "label" in request:
            frame["label"] = request["label"]
        if on_delta is not None:
            frame["stream"] = True
        # Enqueued before any await, so a later cancel frame always follows the call.
        self._worker.enqueue(encode_frame(frame))
        loop = asyncio.get_running_loop()
        pending: asyncio.Future[JsonValue] = loop.create_future()
        self._pending[call_id] = pending
        # The caller awaits one future through drain and reply, so a cancellation in
        # either phase is visible to the reader before the caller unwinds.
        caller: asyncio.Future[JsonValue] = loop.create_future()
        drain = asyncio.create_task(self._worker.drain())
        if on_delta is not None:
            self._delta_sinks[call_id] = _DeltaSink(on_delta, caller)

        def settle(_: object) -> None:
            # Read both outcomes so neither is logged as unretrieved after the caller left.
            failure = _outcome(drain)
            error = _outcome(pending)
            if caller.done() or not drain.done():
                return
            if drain.cancelled() or pending.cancelled():
                caller.cancel()
            elif error is not None:
                caller.set_exception(error)
            elif pending.done():
                caller.set_result(pending.result())
            elif failure is not None:
                caller.set_exception(failure)

        drain.add_done_callback(settle)
        pending.add_done_callback(settle)
        try:
            return await caller
        except asyncio.CancelledError:
            # The request may already be in the pipe, so accept its eventual reply.
            drain.cancel()
            pending.cancel()
            self._delta_sinks.pop(call_id, None)
            self._cancel_call(request, call_id)
            raise
        except _WorkerInputError:
            # The worker may have read the call before its input pipe closed.
            pending.cancel()
            self._delta_sinks.pop(call_id, None)
            raise
        except BaseException:
            self._pending.pop(call_id, None)
            self._delta_sinks.pop(call_id, None)
            pending.cancel()
            raise

    def _cancel_call(self, request: CallRequest, call_id: int) -> None:
        # Run teardown stops the session first, so only a per-call cancellation gets here.
        if request["kind"] != "agent" or self._stopped or call_id not in self._pending:
            return
        if "cancel" in self._capabilities:
            # Shares the stdin buffer with the call frame, so it always follows the call.
            self._worker.send_nowait({"type": "cancel", "id": call_id})
        elif not self._warned_no_cancel:
            self._warned_no_cancel = True
            _LOG.warning(
                "Orno worker %s cannot cancel a call; "
                "cancelled agent calls keep running until they finish",
                self._worker_version,
            )

    def _delta(self, frame: Delta) -> None:
        call_id = frame["id"]
        sink = self._delta_sinks.get(call_id)
        if sink is not None and sink.caller.done():
            # The caller left before its own cleanup ran; this delta must not reach it.
            del self._delta_sinks[call_id]
            sink = None
        if sink is None or call_id not in self._pending:
            _LOG.debug(
                "Dropped a delta for SDK call %s (%s): no live handler",
                call_id,
                frame["node_id"],
            )
            return
        delta: StreamDelta = {
            "kind": frame["kind"],
            "text": frame["text"],
            "node_id": frame["node_id"],
        }
        try:
            result: object = sink.handler(delta)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                elif isinstance(result, asyncio.Future):
                    _observe_delta_outcome(frame["node_id"], result)
                raise TypeError(
                    "on_delta must be synchronous; it returned an awaitable"
                )
            if inspect.isgenerator(result) or inspect.isasyncgen(result):
                raise TypeError("on_delta must be synchronous; it returned a generator")
        # A handler's CancelledError is not the reader's own; it must not end the run.
        except (Exception, asyncio.CancelledError) as error:
            _warn_delta_failure(frame["node_id"], error)

    def _reply(self, frame: Reply) -> None:
        self._delta_sinks.pop(frame["id"], None)
        pending = self._pending.pop(frame["id"], None)
        if pending is None:
            raise OrnoError(f"Orno replied to an unknown SDK call {frame['id']}")
        if pending.cancelled():
            return
        if frame["ok"]:
            pending.set_result(frame["value"])
        else:
            try:
                failure = call_error(frame["value"])
            except OrnoError as exc:
                failure = exc
            pending.set_exception(failure)

    def _stop(self) -> None:
        self._stopped = True
        for pending in self._pending.values():
            pending.cancel()
        self._pending.clear()
        self._delta_sinks.clear()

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
            async with asyncio.timeout(_HANDSHAKE_TIMEOUT):
                frame = await self._worker.read()
        except TimeoutError:
            raise _handshake_timeout(self._worker.elapsed()) from None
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
        self._capabilities = frozenset(frame["capabilities"])
        self._worker_version = frame["version"]
        if options.hooks and "hooks" not in self._capabilities:
            raise OrnoError(
                f"Orno worker {self._worker_version} does not support loop hooks; "
                "upgrade orno to match the SDK",
                kind="protocol",
                details={
                    "kind": "protocol",
                    "capability": "hooks",
                    "worker_version": self._worker_version,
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
            _check_tools(spec, options.tools)
        self._tools = options.tools
        start_frame: dict[str, object] = {
            "type": "start",
            "plan": spec,
            "env": dict(effective_env),
            "secrets": dict(options.secrets),
            **options.limits,
        }
        if options.hooks:
            start_frame["hooks"] = list(options.hooks)
        context = create_run_context(base, spec, self._dispatch)
        run_deadline = _RunDeadline.arm(
            spec, options.timeout_secs, self._worker.elapsed()
        )
        return context, start_frame, run_deadline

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
                                event = frame["event"]["event"]
                                usage_error = None
                                if event.get("type") == "run_finished":
                                    details = event.get("error")
                                    if isinstance(details, dict):
                                        failure_details = details.copy()
                                    usage = event.get("usage")
                                    if is_run_usage(usage):
                                        run_usage = usage.copy()
                                    else:
                                        usage_error = _invalid_usage(
                                            event, failure_details
                                        )
                                _deliver_event(options, frame["event"])
                                if usage_error is not None:
                                    raise usage_error
                            case "started" if invocation is None:
                                invocation = asyncio.create_task(
                                    self._invoke(callback, ctx)
                                )
                            case "refused":
                                if invocation is not None:
                                    raise OrnoError(
                                        "Orno refused an already-started SDK run",
                                        kind="protocol",
                                        details={"kind": "protocol"},
                                    )
                                raise OrnoError(
                                    frame["message"],
                                    kind=frame["kind"],
                                    details={"kind": frame["kind"]},
                                )
                            case "reply" if invocation is not None:
                                self._reply(frame)
                            case "delta":
                                self._delta(frame)
                            case "tool_call" if invocation is not None:
                                self._start_tool(frame)
                            case "hook":
                                if invocation is None:
                                    raise _hook_before_started()
                                self._hooks.start(frame)
                            case "finished":
                                if invocation is None and frame["ok"]:
                                    raise OrnoError(
                                        "Orno finished before the run started",
                                        kind="protocol",
                                        details={"kind": "protocol"},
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
                    raise OrnoError(
                        "Orno finished without a run_finished event",
                        kind="protocol",
                        details={"kind": "protocol"},
                    )
                return RunResult(ctx.run.id, returned[0], run_usage)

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
        finally:
            # Cancel the task first so callbacks see a real task cancellation.
            if invocation is not None:
                invocation.cancel()
            tool_tasks = list(self._tool_tasks)
            for task in tool_tasks:
                task.cancel()
            self._stop()
            if invocation is not None:
                await asyncio.gather(invocation, return_exceptions=True)
            await asyncio.gather(*tool_tasks, return_exceptions=True)


def _secret_map(secrets: object) -> dict[str, str]:
    """Copy and check the secrets; messages name a bad secret, never its value."""
    if not isinstance(secrets, Mapping):
        raise TypeError(
            f"secrets must map secret names to values, got {type(secrets).__name__}"
        )
    checked: dict[str, str] = {}
    for name, value in cast(Mapping[object, object], secrets).items():
        if not isinstance(name, str):
            raise TypeError(f"secret names must be strings, got {type(name).__name__}")
        if not name:
            raise ValueError("a secret name is empty")
        if "=" in name:
            raise ValueError(f"secret name {name!r} contains '='")
        if not isinstance(value, str):
            raise TypeError(
                f"secret {name!r} must have a string value, got {type(value).__name__}"
            )
        checked[name] = value
    return checked


def _adapt_tool(handler: CallbackToolFn) -> _ContextCallbackTool:
    try:
        signature = inspect.signature(handler)
    except (TypeError, ValueError):
        # Some built-ins expose no signature. Keep their original calling convention.
        signature = None
    if signature is not None:
        try:
            signature.bind({})
        except TypeError:
            signature.bind({}, CallbackToolContext(""))
            return cast(_ContextCallbackTool, handler)

    legacy = cast(_LegacyCallbackTool, handler)

    def invoke(
        args: dict[str, JsonValue], _context: CallbackToolContext
    ) -> "JsonValue | Awaitable[JsonValue]":
        return legacy(args)

    return invoke


def _tool_map(tools: object) -> Mapping[str, _ContextCallbackTool]:
    if not isinstance(tools, Mapping):
        raise TypeError(
            f"tools must map callback tool names to functions, got {type(tools).__name__}"
        )
    checked: dict[str, _ContextCallbackTool] = {}
    for name, handler in cast(Mapping[object, object], tools).items():
        if not isinstance(name, str):
            raise TypeError(f"tool names must be strings, got {type(name).__name__}")
        if not callable(handler):
            raise TypeError(f"tool {name!r} must be callable")
        checked[name] = _adapt_tool(cast(CallbackToolFn, handler))
    return MappingProxyType(checked)


def _check_on_event(on_event: EventCallback | None, policy: object) -> None:
    if policy not in ("log", "raise"):
        raise ValueError(f"on_event_error must be 'log' or 'raise', got {policy!r}")
    if on_event is None:
        return
    if not callable(on_event):
        raise TypeError("on_event must be callable")
    # Events are delivered inline from the read loop, which cannot await them.
    if inspect.iscoroutinefunction(on_event) or inspect.iscoroutinefunction(
        type(on_event).__call__
    ):
        raise TypeError("on_event must be a regular function, not a coroutine function")


def _cwd_path(cwd: object) -> str | None:
    if cwd is None:
        return None
    if isinstance(cwd, bool) or not isinstance(cwd, (str, os.PathLike)):
        raise TypeError(
            f"cwd must be a str or str-backed PathLike, got {type(cwd).__name__}"
        )
    raw: object = os.fspath(cwd)
    if not isinstance(raw, str):
        raise TypeError(
            f"cwd must be a str or str-backed PathLike, got {type(raw).__name__}"
        )
    return raw


def _tape_path(name: str, value: object) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, os.PathLike)):
        raise TypeError(
            f"{name} path must be a str or str-backed PathLike, "
            f"got {type(value).__name__}"
        )
    raw: object = os.fspath(value)
    if not isinstance(raw, str):
        raise TypeError(
            f"{name} path must be a str or str-backed PathLike, "
            f"got {type(raw).__name__}"
        )
    if not raw.strip() or "\x00" in raw:
        raise OrnoError(
            f"{name} path must be a non-empty path without NUL bytes",
            kind="invalid_options",
            details={"kind": "invalid_options"},
        )
    return raw


def _tape_args(
    record: object,
    replay: object,
    resume: object,
    cwd: str | None,
) -> tuple[str, ...]:
    record_path = None if record is None else _tape_path("record", record)
    replay_path = None if replay is None else _tape_path("replay", replay)
    resume_path = None if resume is None else _tape_path("resume", resume)
    if replay_path is not None and record_path is not None:
        raise OrnoError(
            "replay cannot be combined with record",
            kind="invalid_options",
            details={"kind": "invalid_options"},
        )
    if replay_path is not None and resume_path is not None:
        raise OrnoError(
            "replay cannot be combined with resume",
            kind="invalid_options",
            details={"kind": "invalid_options"},
        )
    if record_path is not None and resume_path is not None:
        base = os.path.abspath(cwd) if cwd is not None else os.getcwd()
        if os.path.normpath(os.path.join(base, record_path)) == os.path.normpath(
            os.path.join(base, resume_path)
        ):
            raise OrnoError(
                "record and resume paths must be different files",
                kind="invalid_options",
                details={"kind": "invalid_options"},
            )
    args: list[str] = []
    if record_path is not None:
        args.append(f"--record={record_path}")
    if replay_path is not None:
        args.append(f"--replay={replay_path}")
    if resume_path is not None:
        args.append(f"--resume={resume_path}")
    if not args:
        return ()
    return ("--host", "python", *args)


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
    if not callable(plan) or not callable(callback):
        raise TypeError("orno.run() requires plan and run callbacks")
    cwd_path = _cwd_path(cwd)
    worker_args = _tape_args(record, replay, resume, cwd_path)
    secret_values = _secret_map(MappingProxyType({}) if secrets is None else secrets)
    _check_on_event(on_event, on_event_error)
    if timeout_secs is not None and (
        isinstance(timeout_secs, bool)
        or not isinstance(timeout_secs, int | float)
        or not math.isfinite(timeout_secs)
        or timeout_secs <= 0
    ):
        raise ValueError(
            f"timeout_secs must be a positive number of seconds, got {timeout_secs!r}"
        )
    # The worker checks the ranges, exactly as for the matching `orno run` flags.
    limits = {
        name: value
        for name, value in (
            ("max_parallel", max_parallel),
            ("excerpt_bytes", excerpt_bytes),
            ("max_node_output_bytes", max_node_output_bytes),
        )
        if value is not None
    }
    tool_handlers = _tool_map(MappingProxyType({}) if tools is None else tools)
    options = _Options(
        env=MappingProxyType(dict(env or {})),
        secrets=MappingProxyType(secret_values),
        limits=MappingProxyType(limits),
        on_event=on_event,
        on_event_error=on_event_error,
        timeout_secs=timeout_secs,
        tools=tool_handlers,
        hooks=_hook_map(hooks),
        replay=replay is not None,
        tools_explicit=tools is not None,
    )
    worker = await _Worker.start(cwd_path, worker_env, worker_args)
    try:
        return await _Session(worker, options.hooks).run(plan, callback, options)
    finally:
        await worker.close()
