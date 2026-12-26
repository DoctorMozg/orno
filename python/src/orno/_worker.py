"""Native Orno worker subprocess management and transport protocol."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from os import PathLike
from typing import Protocol, TypeAlias, cast

from ._binary import binary_path
from ._protocol import EngineFrame, decode_frame, encode_frame
from ._types import OrnoError

PathInput: TypeAlias = str | PathLike[str]

_LOG = logging.getLogger("orno._run")
# JSON can escape each byte of the worker's two 8 MiB command streams.
_FRAME_LIMIT = 128 * 1024**2
_STDERR_LIMIT = 8 * 1024


@dataclass(frozen=True, slots=True)
class WorkerTimeouts:
    """Shutdown and handshake bounds for the native worker."""

    shutdown: float = 10.0
    terminate: float = 3.0
    kill: float = 3.0
    handshake: float = 30.0


DEFAULT_TIMEOUTS = WorkerTimeouts()


class _WorkerInputError(OrnoError):
    """The worker's stdin closed before a frame was delivered."""


class WorkerTransport(Protocol):
    """Line-framed transport seam used by `_Session` and `_CallRegistry`."""

    def elapsed(self) -> float: ...
    async def read(self) -> EngineFrame | None: ...
    async def send(self, frame: Mapping[str, object]) -> None: ...
    def send_nowait(self, frame: Mapping[str, object]) -> None: ...
    async def write(self, frame: bytes) -> None: ...
    def enqueue(self, frame: bytes) -> None: ...
    async def drain(self) -> None: ...
    def disconnect(self) -> None: ...
    async def close(self) -> int | None: ...
    def failure_message(self, status: int | None) -> str: ...


class _Worker:
    def __init__(
        self,
        process: asyncio.subprocess.Process,
        spawned: float,
        grouped: bool,
        *,
        timeouts: WorkerTimeouts = DEFAULT_TIMEOUTS,
        on_stderr_line: Callable[[bytes], None] | None = None,
    ) -> None:
        stdin, stdout, stderr = process.stdin, process.stdout, process.stderr
        assert stdin is not None and stdout is not None and stderr is not None
        self._process = process
        self._spawned = spawned
        self._grouped = grouped
        self._timeouts = timeouts
        self._on_stderr_line = on_stderr_line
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
        *,
        timeouts: WorkerTimeouts = DEFAULT_TIMEOUTS,
        on_stderr_line: Callable[[bytes], None] | None = None,
    ) -> _Worker:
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
        return cls(
            process,
            spawned,
            grouped,
            timeouts=timeouts,
            on_stderr_line=on_stderr_line,
        )

    def elapsed(self) -> float:
        """Seconds since the worker was spawned."""
        return time.monotonic() - self._spawned

    async def _read_diagnostics(self, stderr: asyncio.StreamReader) -> None:
        if self._on_stderr_line is not None:
            async for line in stderr:
                self._stderr_tail = (self._stderr_tail + line)[-_STDERR_LIMIT:]
                self._on_stderr_line(line)
            return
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
            status = await self._exit_within(self._timeouts.shutdown)
            if status is None and self._grouped:
                _LOG.warning(
                    "Orno worker PID %s ignored stdin EOF, sending SIGTERM", pid
                )
                self._signal(force=False)
                status = await self._exit_within(self._timeouts.terminate)
            if status is None:
                _LOG.warning("Orno worker PID %s did not stop, killing it", pid)
                self._signal(force=True)
                status = await self._exit_within(self._timeouts.kill)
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
