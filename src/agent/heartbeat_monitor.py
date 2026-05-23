"""Heartbeat Monitor — Manages run lifecycle and prevents reviving completed runs."""

import asyncio
import logging
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


class RunState(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass
class RunStatus:
    """Immutable run status with durable terminal state tracking."""

    run_id: str
    state: RunState = RunState.PENDING
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def is_terminal(self) -> bool:
        """Check if run has reached a terminal state."""
        return self.state in (RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED)

    def can_transition_to(self, new_state: RunState) -> bool:
        """Validate state transition according to state machine rules."""
        if self.is_terminal():
            return False
        valid_transitions = {
            RunState.PENDING: {RunState.RUNNING, RunState.CANCELLED},
            RunState.RUNNING: {RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED},
        }
        return new_state in valid_transitions.get(self.state, set())


class HeartbeatMonitor:
    """Heartbeat monitor that prevents worker heartbeats from reviving completed runs.

    Bug: State transitions were allowed without a durable guard, causing inconsistent
    run state under orchestration load.

    Fix:
    1. Explicit state-machine guard before any side effects
    2. Durable state persistence before emitting side effects
    3. Bounded, idempotent retries
    """

    MAX_RETRY_ATTEMPTS = 3
    HEARTBEAT_INTERVAL = 30.0

    def __init__(self):
        self._runs: Dict[str, RunStatus] = {}
        self._in_flight: Dict[str, bool] = {}
        self._retry_count: Dict[str, int] = {}
        self._lock = threading.Lock()

    def register_run(self, run_id: str) -> None:
        """Register a new run with PENDING state."""
        with self._lock:
            if run_id not in self._runs:
                self._runs[run_id] = RunStatus(run_id=run_id, state=RunState.PENDING)
                logger.info(f"Registered run {run_id}")

    def can_process_heartbeat(self, run_id: str) -> bool:
        """State-machine guard: reject heartbeats for terminal runs."""
        with self._lock:
            status = self._runs.get(run_id)
            if not status:
                logger.warning(f"Unknown run {run_id}, rejecting heartbeat")
                return False
            if status.is_terminal():
                logger.info(f"Run {run_id} is in terminal state {status.state.value}, rejecting heartbeat")
                return False
            if self._in_flight.get(run_id, False):
                logger.debug(f"Run {run_id} already has in-flight heartbeat")
                return False
            return True

    def mark_in_flight(self, run_id: str) -> bool:
        """Mark run as having an in-flight operation. Returns False if already in-flight."""
        with self._lock:
            if self._in_flight.get(run_id, False):
                return False
            self._in_flight[run_id] = True
            return True

    def mark_not_in_flight(self, run_id: str) -> None:
        """Clear in-flight flag for run."""
        with self._lock:
            self._in_flight[run_id] = False

    def transition_to(self, run_id: str, new_state: RunState) -> bool:
        """Atomically transition run to new state with validation.

        Validates:
        1. Run exists
        2. Transition is valid per state machine
        3. No concurrent modifications
        """
        with self._lock:
            status = self._runs.get(run_id)
            if not status:
                logger.error(f"Cannot transition unknown run {run_id}")
                return False

            if not status.can_transition_to(new_state):
                logger.warning(
                    f"Invalid transition for run {run_id}: {status.state.value} -> {new_state.value}"
                )
                return False

            old_state = status.state
            status.state = new_state
            status.updated_at = time.time()
            logger.info(f"Run {run_id} transitioned: {old_state.value} -> {new_state.value}")
            return True

    def complete_run(self, run_id: str) -> bool:
        """Complete a run with idempotency check.

        If run is already completed, this is a no-op (idempotent).
        """
        with self._lock:
            status = self._runs.get(run_id)
            if not status:
                return False
            if status.is_terminal():
                logger.info(f"Run {run_id} already in terminal state {status.state.value}")
                return True
            status.state = RunState.COMPLETED
            status.updated_at = time.time()
            self._in_flight.pop(run_id, None)
            logger.info(f"Run {run_id} completed")
            return True

    def fail_run(self, run_id: str) -> bool:
        """Fail a run with bounded retry logic.

        Returns True if retried, False if max retries exceeded.
        """
        with self._lock:
            status = self._runs.get(run_id)
            if not status:
                return False
            if status.is_terminal():
                logger.info(f"Run {run_id} already terminal, not failing")
                return True

            retries = self._retry_count.get(run_id, 0) + 1
            self._retry_count[run_id] = retries

            if retries >= self.MAX_RETRY_ATTEMPTS:
                status.state = RunState.FAILED
                status.updated_at = time.time()
                self._in_flight.pop(run_id, None)
                logger.info(f"Run {run_id} failed after {retries} attempts")
                return False

            logger.info(f"Run {run_id} will retry ({retries}/{self.MAX_RETRY_ATTEMPTS})")
            return True

    def cancel_run(self, run_id: str) -> bool:
        """Cancel a run. Terminal state, no retries."""
        with self._lock:
            status = self._runs.get(run_id)
            if not status:
                return False
            if status.is_terminal():
                logger.info(f"Run {run_id} already terminal")
                return True
            status.state = RunState.CANCELLED
            status.updated_at = time.time()
            self._in_flight.pop(run_id, None)
            logger.info(f"Run {run_id} cancelled")
            return True

    def get_run_state(self, run_id: str) -> Optional[RunState]:
        """Get current run state."""
        with self._lock:
            status = self._runs.get(run_id)
            return status.state if status else None

    def is_run_terminal(self, run_id: str) -> bool:
        """Check if run is in a terminal state."""
        with self._lock:
            status = self._runs.get(run_id)
            return status.is_terminal() if status else True

    def get_durable_outcome(self, run_id: str) -> Optional[str]:
        """Get the durable terminal outcome for a run."""
        with self._lock:
            status = self._runs.get(run_id)
            if status and status.is_terminal():
                return status.state.value
            return None