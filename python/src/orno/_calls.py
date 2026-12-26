"""In-flight SDK call correlation, per-call cancellation, and delta routing."""

from __future__ import annotations

import asyncio
import logging

from ._deltas import _DeltaSink, deliver_delta, future_outcome
from ._protocol import (
    CallFrame,
    CallRequest,
    Delta,
    DeltaCallback,
    Reply,
    call_error,
    encode_frame,
)
from ._types import JsonValue, OrnoError
from ._worker import WorkerTransport, _WorkerInputError

_LOG = logging.getLogger("orno._run")


class _CallRegistry:
    """Correlates host calls, stream deltas, replies, and per-call cancels.

    Invariants:
    - Each call frame is enqueued synchronously before any await so a later
      cancel frame on the same stdin buffer always follows the call.
    - Each caller awaits one `caller` future through both `drain` and `pending`
      reply resolution, so cancellation during either phase is visible to the
      reader before the caller unwinds.
    - Cancelling a caller leaves its `pending` entry in place so the eventual
      worker reply is accepted without raising an unknown-call protocol error.
    """

    def __init__(self, worker: WorkerTransport) -> None:
        self._worker = worker
        self._pending: dict[int, asyncio.Future[JsonValue]] = {}
        self._delta_sinks: dict[int, _DeltaSink] = {}
        self._next_id = 0
        self._stopped = False
        self._capabilities: frozenset[str] = frozenset()
        self._worker_version = ""
        self._warned_no_cancel = False

    @property
    def capabilities(self) -> frozenset[str]:
        return self._capabilities

    @property
    def worker_version(self) -> str:
        return self._worker_version

    def configure(self, capabilities: frozenset[str], worker_version: str) -> None:
        self._capabilities = capabilities
        self._worker_version = worker_version

    async def dispatch(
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
        self._worker.enqueue(encode_frame(frame))
        loop = asyncio.get_running_loop()
        pending: asyncio.Future[JsonValue] = loop.create_future()
        self._pending[call_id] = pending
        caller: asyncio.Future[JsonValue] = loop.create_future()
        drain = asyncio.create_task(self._worker.drain())
        if on_delta is not None:
            self._delta_sinks[call_id] = _DeltaSink(on_delta, caller)

        def settle(_: object) -> None:
            # Read both outcomes so neither is logged as unretrieved after the caller left.
            failure = future_outcome(drain)
            error = future_outcome(pending)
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
            self._worker.send_nowait({"type": "cancel", "id": call_id})
        elif not self._warned_no_cancel:
            self._warned_no_cancel = True
            _LOG.warning(
                "Orno worker %s cannot cancel a call; "
                "cancelled agent calls keep running until they finish",
                self._worker_version,
            )

    def on_delta(self, frame: Delta) -> None:
        deliver_delta(self._delta_sinks, self._pending, frame)

    def on_reply(self, frame: Reply) -> None:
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

    def stop(self) -> None:
        self._stopped = True
        for pending in self._pending.values():
            pending.cancel()
        self._pending.clear()
        self._delta_sinks.clear()
