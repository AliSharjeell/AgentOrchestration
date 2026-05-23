"""Tests for Heartbeat Monitor - Issue #2748

Tests the state-machine guard that prevents worker heartbeats from reviving completed runs.
"""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import pytest
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

from src.agent.heartbeat_monitor import (
    HeartbeatMonitor,
    RunState,
    RunStatus,
)


class TestHeartbeatMonitor:
    """Test suite for HeartbeatMonitor state machine guard."""

    def setup_method(self):
        self.monitor = HeartbeatMonitor()

    def test_register_run(self):
        """Newly registered runs start in PENDING state."""
        self.monitor.register_run("run-1")
        assert self.monitor.get_run_state("run-1") == RunState.PENDING

    def test_can_process_heartbeat_pending_run(self):
        """Heartbeats are allowed for PENDING runs."""
        self.monitor.register_run("run-1")
        assert self.monitor.can_process_heartbeat("run-1") is True

    def test_can_process_heartbeat_running_run(self):
        """Heartbeats are allowed for RUNNING runs."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)
        assert self.monitor.can_process_heartbeat("run-1") is True

    def test_can_process_heartbeat_completed_run_rejected(self):
        """Heartbeats are REJECTED for completed runs - prevents reviving."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)
        self.monitor.complete_run("run-1")
        assert self.monitor.can_process_heartbeat("run-1") is False
        assert self.monitor.is_run_terminal("run-1") is True

    def test_can_process_heartbeat_failed_run_rejected(self):
        """Heartbeats are REJECTED for failed runs - prevents reviving."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)
        self.monitor.transition_to("run-1", RunState.FAILED)
        assert self.monitor.can_process_heartbeat("run-1") is False
        assert self.monitor.is_run_terminal("run-1") is True

    def test_can_process_heartbeat_cancelled_run_rejected(self):
        """Heartbeats are REJECTED for cancelled runs - prevents reviving."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.CANCELLED)
        assert self.monitor.can_process_heartbeat("run-1") is False

    def test_can_process_heartbeat_unknown_run_rejected(self):
        """Heartbeats are REJECTED for unknown runs."""
        assert self.monitor.can_process_heartbeat("unknown-run") is False

    def test_complete_run_is_idempotent(self):
        """Completing an already completed run is a no-op (idempotent)."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)
        assert self.monitor.complete_run("run-1") is True
        assert self.monitor.complete_run("run-1") is True  # Idempotent
        assert self.monitor.is_run_terminal("run-1") is True

    def test_transition_from_terminal_rejected(self):
        """Cannot transition from terminal states."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)
        self.monitor.complete_run("run-1")

        # All these should fail
        assert self.monitor.transition_to("run-1", RunState.RUNNING) is False
        assert self.monitor.transition_to("run-1", RunState.COMPLETED) is False
        assert self.monitor.transition_to("run-1", RunState.FAILED) is False

    def test_fail_run_bounded_retries(self):
        """Failing a run respects MAX_RETRY_ATTEMPTS."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)

        # 3 attempts (MAX_RETRY_ATTEMPTS)
        assert self.monitor.fail_run("run-1") is True   # Retry 1
        assert self.monitor.fail_run("run-1") is True   # Retry 2
        assert self.monitor.fail_run("run-1") is True   # Retry 3
        assert self.monitor.fail_run("run-1") is False  # Max reached - fails

        assert self.monitor.get_run_state("run-1") == RunState.FAILED
        assert self.monitor.is_run_terminal("run-1") is True

    def test_in_flight_prevents_concurrent_heartbeats(self):
        """Concurrent heartbeats for the same run are prevented."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)

        # First heartbeat
        assert self.monitor.mark_in_flight("run-1") is True

        # Second heartbeat should be rejected
        assert self.monitor.mark_in_flight("run-1") is False

        # Clear in-flight
        self.monitor.mark_not_in_flight("run-1")

        # Now can process again
        assert self.monitor.mark_in_flight("run-1") is True

    def test_concurrent_state_transitions(self):
        """Concurrent state transitions are handled atomically."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)

        results = []

        def complete_worker():
            result = self.monitor.complete_run("run-1")
            results.append(result)

        def cancel_worker():
            result = self.monitor.cancel_run("run-1")
            results.append(result)

        threads = [threading.Thread(target=complete_worker),
                   threading.Thread(target=cancel_worker)]

        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # One succeeds, one fails (idempotent success counts)
        assert True in results
        assert self.monitor.is_run_terminal("run-1") is True

    def test_durable_outcome_after_completion(self):
        """get_durable_outcome returns the terminal state after completion."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)
        self.monitor.complete_run("run-1")

        assert self.monitor.get_durable_outcome("run-1") == "completed"
        assert self.monitor.get_durable_outcome("unknown") is None

    def test_run_lifecycle_complete_path(self):
        """Full lifecycle: PENDING -> RUNNING -> COMPLETED."""
        self.monitor.register_run("run-1")

        # PENDING
        assert self.monitor.get_run_state("run-1") == RunState.PENDING
        assert self.monitor.can_process_heartbeat("run-1") is True

        # Transition to RUNNING
        assert self.monitor.transition_to("run-1", RunState.RUNNING) is True
        assert self.monitor.get_run_state("run-1") == RunState.RUNNING
        assert self.monitor.can_process_heartbeat("run-1") is True

        # Complete
        assert self.monitor.complete_run("run-1") is True
        assert self.monitor.get_run_state("run-1") == RunState.COMPLETED
        assert self.monitor.is_run_terminal("run-1") is True

        # Heartbeat should now be rejected - this is the bug fix!
        assert self.monitor.can_process_heartbeat("run-1") is False
        assert self.monitor.get_durable_outcome("run-1") == "completed"

    def test_run_lifecycle_fail_path(self):
        """Full lifecycle with bounded retries -> FAILED."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)

        # Exhaust retries
        for i in range(HeartbeatMonitor.MAX_RETRY_ATTEMPTS):
            assert self.monitor.fail_run("run-1") is True

        # Now terminal
        assert self.monitor.get_run_state("run-1") == RunState.FAILED
        assert self.monitor.is_run_terminal("run-1") is True
        assert self.monitor.can_process_heartbeat("run-1") is False

    def test_thread_safety(self):
        """Monitor is thread-safe for concurrent access."""
        self.monitor.register_run("run-1")
        self.monitor.transition_to("run-1", RunState.RUNNING)

        errors = []

        def worker(worker_id):
            try:
                for _ in range(100):
                    if self.monitor.can_process_heartbeat("run-1"):
                        self.monitor.mark_in_flight("run-1")
                        self.monitor.mark_not_in_flight("run-1")
            except Exception as e:
                errors.append(e)

        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(worker, i) for i in range(10)]
            for f in futures:
                f.result()

        assert len(errors) == 0, f"Thread safety errors: {errors}"


class TestRunStatus:
    """Test RunStatus state machine logic."""

    def test_is_terminal(self):
        """Terminal states are COMPLETED, FAILED, CANCELLED."""
        pending = RunStatus(run_id="test", state=RunState.PENDING)
        assert pending.is_terminal() is False

        running = RunStatus(run_id="test", state=RunState.RUNNING)
        assert running.is_terminal() is False

        completed = RunStatus(run_id="test", state=RunState.COMPLETED)
        assert completed.is_terminal() is True

        failed = RunStatus(run_id="test", state=RunState.FAILED)
        assert failed.is_terminal() is True

        cancelled = RunStatus(run_id="test", state=RunState.CANCELLED)
        assert cancelled.is_terminal() is True

    def test_can_transition_to_valid_transitions(self):
        """Valid state transitions are allowed."""
        pending = RunStatus(run_id="test", state=RunState.PENDING)
        assert pending.can_transition_to(RunState.RUNNING) is True
        assert pending.can_transition_to(RunState.CANCELLED) is True
        assert pending.can_transition_to(RunState.COMPLETED) is False  # Must run first

        running = RunStatus(run_id="test", state=RunState.RUNNING)
        assert running.can_transition_to(RunState.COMPLETED) is True
        assert running.can_transition_to(RunState.FAILED) is True
        assert running.can_transition_to(RunState.CANCELLED) is True

    def test_can_transition_to_from_terminal_rejected(self):
        """No transitions allowed from terminal states."""
        completed = RunStatus(run_id="test", state=RunState.COMPLETED)
        assert completed.can_transition_to(RunState.RUNNING) is False
        assert completed.can_transition_to(RunState.PENDING) is False
        assert completed.can_transition_to(RunState.COMPLETED) is False

        failed = RunStatus(run_id="test", state=RunState.FAILED)
        assert failed.can_transition_to(RunState.RUNNING) is False