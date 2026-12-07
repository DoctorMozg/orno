"""Run Python callbacks against Orno's native worker."""

import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from os import PathLike
from types import MappingProxyType
from typing import TypeAlias, cast

from ._binary import binary_path
from ._context import RunContext, create_run_context
from ._protocol import (
    CallRequest,
    EngineFrame,
    Finished,
    Reply,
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
)

Plan: TypeAlias = Callable[[PlanContext], PlanSpec]
RunCallback: TypeAlias = Callable[[RunContext], OutputT | Awaitable[OutputT]]
EventCallback: TypeAlias = Callable[[EventEnvelope], None]
PathInput: TypeAlias = str | PathLike[str]

_LOG = logging.getLogger(__name__)
# JSON can escape each byte of the worker's two 8 MiB command streams.
_FRAME_LIMIT = 128 * 1024**2
_STDERR_LIMIT = 8 * 1024
_SHUTDOWN_TIMEOUT = 10


class _Worker:
    def __init__(self, process: asyncio.subprocess.Process) -> None:
        stdin, stdout, stderr = process.stdin, process.stdout, process.stderr
        assert stdin is not None and stdout is not None and stderr is not None
        self._process = process
        self._stdin = stdin
        self._stdout = stdout
        self._diagnostics = asyncio.create_task(self._read_diagnostics(stderr))

    @classmethod
    async def start(
        cls, cwd: PathInput | None, worker_env: Mapping[str, str] | None
    ) -> "_Worker":
        try:
            binary = binary_path()
            process = await asyncio.create_subprocess_exec(
                binary,
                "sdk-run",
                cwd=cwd,
                env=None if worker_env is None else dict(worker_env),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                limit=_FRAME_LIMIT,
            )
        except OSError as exc:
            _LOG.debug("Could not start Orno: %s", exc)
            raise OrnoError(f"Could not start Orno: {exc}") from exc
        _LOG.debug("Started Orno worker with PID %s", process.pid)
        return cls(process)

    @staticmethod
    async def _read_diagnostics(stderr: asyncio.StreamReader) -> str:
        tail = b""
        while chunk := await stderr.read(_STDERR_LIMIT):
            tail = (tail + chunk)[-_STDERR_LIMIT:]
        return tail.decode("utf-8", errors="replace").strip()

    async def read(self) -> EngineFrame | None:
        try:
            line = await self._stdout.readline()
        except ValueError as exc:
            raise OrnoError("The Orno SDK frame exceeded the pipe limit") from exc
        return decode_frame(line) if line else None

    async def send(self, frame: Mapping[str, object]) -> None:
        await self.write(encode_frame(frame))

    async def write(self, frame: bytes) -> None:
        if self._stdin.is_closing():
            raise OrnoError("The Orno worker is disconnected")
        try:
            self._stdin.write(frame)
            await self._stdin.drain()
        except ConnectionError as exc:
            raise OrnoError("The Orno worker closed its input") from exc

    def disconnect(self) -> None:
        self._stdin.close()

    async def _drain_exit(self) -> int:
        while await self._stdout.read(64 * 1024):
            pass
        status = await self._process.wait()
        await asyncio.shield(self._diagnostics)
        return status

    async def close(self) -> int:
        self.disconnect()
        try:
            async with asyncio.timeout(_SHUTDOWN_TIMEOUT):
                return await self._drain_exit()
        except TimeoutError:
            _LOG.warning(
                "Orno worker PID %s did not exit after stdin closed", self._process.pid
            )
            try:
                self._process.kill()
            except ProcessLookupError:
                _LOG.debug("Orno worker PID %s already exited", self._process.pid)
            return await self._drain_exit()

    async def failure_message(self, status: int) -> str:
        diagnostics = await self._diagnostics
        return diagnostics or f"Orno stopped with exit code {status} before finishing"


@dataclass(frozen=True, slots=True)
class _Options:
    env: Mapping[str, str]
    secrets: Sequence[str]
    on_event: EventCallback | None


class _Session:
    def __init__(self, worker: _Worker) -> None:
        self._worker = worker
        self._pending: dict[int, asyncio.Future[JsonValue]] = {}
        self._next_id = 0
        self._stopped = False

    async def _dispatch(self, request: CallRequest) -> JsonValue:
        if self._stopped:
            raise OrnoError("The Orno run has already ended")
        self._next_id += 1
        call_id = self._next_id
        pending: asyncio.Future[JsonValue] = asyncio.get_running_loop().create_future()
        self._pending[call_id] = pending
        try:
            await self._worker.send({**request, "type": "call", "id": call_id})
        except asyncio.CancelledError:
            # The request may already be in the pipe, so accept its eventual reply.
            pending.cancel()
            raise
        except BaseException:
            self._pending.pop(call_id, None)
            pending.cancel()
            raise
        return await pending

    def _reply(self, frame: Reply) -> None:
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

    async def _invoke(
        self, callback: RunCallback[OutputT], ctx: RunContext
    ) -> RunResult[OutputT] | None:
        try:
            try:
                candidate = callback(ctx)
                output = (
                    await candidate if isinstance(candidate, Awaitable) else candidate
                )
                frame = encode_frame({"type": "finish", "output": output})
            except Exception as exc:
                await self._worker.send({"type": "fail", "message": str(exc)})
                return None
            await self._worker.write(frame)
            # Engine events contain a redacted copy. Preserve the caller's actual value.
            return RunResult(ctx.run.id, output)
        except BaseException:
            self._worker.disconnect()
            raise

    async def _start(self, plan: Plan, options: _Options) -> RunContext:
        frame = await self._worker.read()
        if frame is None:
            status = await self._worker.close()
            raise OrnoError(await self._worker.failure_message(status))
        if frame["type"] != "ready":
            raise OrnoError("Orno did not open the SDK session")
        base = PlanContext(options.env, RunInfo(frame["run_id"]))
        candidate: object = plan(base)
        if inspect.iscoroutine(candidate):
            candidate.close()
        if not isinstance(candidate, dict):
            raise TypeError("plan() must return a plan object synchronously")
        spec = cast(PlanSpec, candidate)
        await self._worker.send(
            {
                "type": "start",
                "plan": spec,
                "env": dict(options.env),
                "secrets": list(options.secrets),
            }
        )
        return create_run_context(base, spec, self._dispatch)

    async def run(
        self, plan: Plan, callback: RunCallback[OutputT], options: _Options
    ) -> RunResult[OutputT]:
        ctx = await self._start(plan, options)
        invocation: asyncio.Task[RunResult[OutputT] | None] | None = None
        terminal: Finished | None = None
        failure_details: Mapping[str, JsonValue] | None = None
        try:
            while frame := await self._worker.read():
                match frame["type"]:
                    case "event":
                        event = frame["event"]["event"]
                        if event.get("type") == "run_finished":
                            details = event.get("error")
                            if isinstance(details, dict):
                                failure_details = details.copy()
                        if options.on_event is not None:
                            options.on_event(frame["event"])
                    case "started" if invocation is None:
                        invocation = asyncio.create_task(self._invoke(callback, ctx))
                    case "reply" if invocation is not None:
                        self._reply(frame)
                    case "finished" if invocation is not None:
                        terminal = frame
                        break
                    case _:
                        raise OrnoError(
                            f"Unexpected Orno SDK message {frame['type']!r}"
                        )

            status = await self._worker.close()
            kind = failure_details.get("kind") if failure_details is not None else None
            if terminal is not None and not terminal["ok"]:
                message = terminal["error"]
            elif terminal is None or status != 0 or invocation is None:
                if (
                    not isinstance(kind, str)
                    and invocation is not None
                    and invocation.done()
                    and not invocation.cancelled()
                ):
                    # A transport write error may be the reason the worker stopped.
                    await invocation
                message = await self._worker.failure_message(status)
            else:
                result = await invocation
                if result is None:
                    raise OrnoError("Orno finished without a callback result")
                return result

            if isinstance(kind, str):
                raise OrnoError(message, kind=kind, details=failure_details)
            raise OrnoError(message)
        finally:
            self._stop()
            if invocation is not None:
                invocation.cancel()
                await asyncio.gather(invocation, return_exceptions=True)


async def run(
    plan: Plan,
    callback: RunCallback[OutputT],
    *,
    cwd: PathInput | None = None,
    env: Mapping[str, str] | None = None,
    worker_env: Mapping[str, str] | None = None,
    secrets: Sequence[str] = (),
    on_event: EventCallback | None = None,
) -> RunResult[OutputT]:
    """Validate a plan and execute a Python callback with the native Orno engine.

    A supplied worker_env replaces the worker's inherited process environment.
    The env mapping remains the pipeline data exposed in ctx.env.
    """
    if not callable(plan) or not callable(callback):
        raise TypeError("orno.run() requires plan and run callbacks")
    if isinstance(secrets, str):
        raise TypeError("secrets must be a sequence of names")
    options = _Options(MappingProxyType(dict(env or {})), tuple(secrets), on_event)
    worker = await _Worker.start(cwd, worker_env)
    try:
        return await _Session(worker).run(plan, callback, options)
    finally:
        await worker.close()
