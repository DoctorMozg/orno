"""Handshake and run-phase deadline calculations for the Python SDK."""

from __future__ import annotations

from dataclasses import dataclass

from ._types import JsonValue, OrnoError, PlanSpec

# The worker enforces the budget itself; this margin covers MCP setup and drain.
_TIMEOUT_MARGIN = 60


def handshake_timeout(elapsed: float, timeout_secs: float) -> OrnoError:
    return OrnoError(
        f"The Orno worker did not open the SDK session within {timeout_secs:g} seconds",
        kind="worker_timeout",
        details={
            "kind": "worker_timeout",
            "phase": "handshake",
            "elapsed_secs": elapsed,
            "timeout_secs": timeout_secs,
        },
    )


@dataclass(frozen=True, slots=True)
class _RunDeadline:
    """The run-phase timer, armed once the start frame is sent."""

    timeout: float
    budget: int | None
    armed_at: float

    @classmethod
    def arm(
        cls, spec: PlanSpec, requested: float | None, armed_at: float
    ) -> _RunDeadline:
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
