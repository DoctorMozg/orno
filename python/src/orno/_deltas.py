"""Streamed text delta bookkeeping and synchronous `on_delta` delivery."""

from __future__ import annotations

import asyncio
import inspect
import logging
from contextvars import Context
from functools import partial
from typing import TypeVar

from ._protocol import Delta, DeltaCallback, StreamDelta
from ._types import JsonValue

_LOG = logging.getLogger("orno._run")
_DELTA_OUTCOME_POLL_SECS = 0.01

_FutureResult = TypeVar("_FutureResult")


class _DeltaSink:
    """An on_delta handler and the future its caller awaits."""

    def __init__(
        self, handler: DeltaCallback, caller: asyncio.Future[JsonValue]
    ) -> None:
        self.handler = handler
        # Task.cancel() cancels this future at once, and uncancel() cannot undo that.
        self.caller = caller


def future_outcome(future: asyncio.Future[_FutureResult]) -> BaseException | None:
    """The exception a finished, uncancelled future holds, marked as retrieved."""
    if not future.done() or future.cancelled():
        return None
    return future.exception()


def warn_delta_failure(node_id: str, error: BaseException) -> None:
    _LOG.warning("on_delta raised for %s; the call continues", node_id, exc_info=error)


def _report_delta_outcome(node_id: str, future: asyncio.Future[_FutureResult]) -> None:
    if (error := future_outcome(future)) is not None:
        warn_delta_failure(node_id, error)


def _poll_delta_outcome(node_id: str, future: asyncio.Future[_FutureResult]) -> None:
    if future.done():
        _report_delta_outcome(node_id, future)
        return
    asyncio.get_running_loop().call_later(
        _DELTA_OUTCOME_POLL_SECS, _poll_delta_outcome, node_id, future
    )


def observe_delta_outcome(node_id: str, future: asyncio.Future[_FutureResult]) -> None:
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


def deliver_delta(
    delta_sinks: dict[int, _DeltaSink],
    pending: dict[int, asyncio.Future[JsonValue]],
    frame: Delta,
) -> None:
    call_id = frame["id"]
    sink = delta_sinks.get(call_id)
    if sink is not None and sink.caller.done():
        # The caller left before its own cleanup ran; this delta must not reach it.
        del delta_sinks[call_id]
        sink = None
    if sink is None or call_id not in pending:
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
                observe_delta_outcome(frame["node_id"], result)
            raise TypeError("on_delta must be synchronous; it returned an awaitable")
        if inspect.isgenerator(result) or inspect.isasyncgen(result):
            raise TypeError("on_delta must be synchronous; it returned a generator")
    # A handler's CancelledError is not the reader's own; it must not end the run.
    except (Exception, asyncio.CancelledError) as error:
        warn_delta_failure(frame["node_id"], error)
