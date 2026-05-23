"""Tests for queue payload validation - Issue #2594"""

import pytest
import json
from src.queue.payload_validator import (
    QueuePayloadValidator,
    QueuePayloadError,
    ValidatedPayload,
)


class TestQueuePayloadValidator:
    """Test suite for QueuePayloadValidator."""

    def setup_method(self):
        self.validator = QueuePayloadValidator()

    def teardown_method(self):
        self.validator.clear_processed_jobs()

    def test_valid_payload(self):
        """Valid payloads are accepted."""
        raw = json.dumps({"job_id": "job-123", "task_type": "compute"})
        result = self.validator.validate_payload(raw)

        assert isinstance(result, ValidatedPayload)
        assert result.job_id == "job-123"
        assert result.is_duplicate is False
        assert result.payload["task_type"] == "compute"

    def test_empty_payload_rejected(self):
        """Empty payloads are rejected."""
        with pytest.raises(QueuePayloadError) as exc:
            self.validator.validate_payload("")
        assert "Empty payload" in str(exc.value)

    def test_whitespace_only_rejected(self):
        """Whitespace-only payloads are rejected."""
        with pytest.raises(QueuePayloadError):
            self.validator.validate_payload("   \n\t  ")

    def test_invalid_json_rejected(self):
        """Invalid JSON is rejected."""
        with pytest.raises(QueuePayloadError) as exc:
            self.validator.validate_payload("{invalid json}")
        assert "Invalid JSON" in str(exc.value)

    def test_non_dict_rejected(self):
        """Non-dict payloads are rejected."""
        with pytest.raises(QueuePayloadError) as exc:
            self.validator.validate_payload('["array"]')
        assert "Expected dict" in str(exc.value)

    def test_missing_job_id_rejected(self):
        """Missing job_id is rejected."""
        raw = json.dumps({"task_type": "compute"})
        with pytest.raises(QueuePayloadError) as exc:
            self.validator.validate_payload(raw)
        assert "Missing required field: job_id" in str(exc.value)

    def test_missing_task_type_rejected(self):
        """Missing task_type is rejected."""
        raw = json.dumps({"job_id": "job-123"})
        with pytest.raises(QueuePayloadError) as exc:
            self.validator.validate_payload(raw)
        assert "Missing required field: task_type" in str(exc.value)

    def test_duplicate_job_detected(self):
        """Duplicate jobs are flagged."""
        raw = json.dumps({"job_id": "job-dupe", "task_type": "compute"})

        # First call - not duplicate
        result1 = self.validator.validate_payload(raw)
        assert result1.is_duplicate is False

        # Second call - is duplicate
        result2 = self.validator.validate_payload(raw)
        assert result2.is_duplicate is True

    def test_idempotency_tracking(self):
        """Jobs are tracked for idempotency."""
        job_id = "job-track-123"

        assert self.validator.is_processed(job_id) is False
        self.validator.mark_processed(job_id)
        assert self.validator.is_processed(job_id) is True

    def test_clear_processed_jobs(self):
        """Processed jobs can be cleared."""
        self.validator.mark_processed("job-clear")
        assert self.validator.is_processed("job-clear") is True
        self.validator.clear_processed_jobs()
        assert self.validator.is_processed("job-clear") is False

    def test_non_string_job_id_rejected(self):
        """Non-string job_id is rejected."""
        raw = json.dumps({"job_id": 123, "task_type": "compute"})
        with pytest.raises(QueuePayloadError) as exc:
            self.validator.validate_payload(raw)
        assert "job_id must be a string" in str(exc.value)


class TestLegacyQueueRecordsTrigger:
    """Regression tests for legacy queue records trigger."""

    def test_legacy_record_format(self):
        """Legacy record format is handled correctly."""
        # Legacy format with minimal required fields
        raw = json.dumps({
            "job_id": "legacy-job-001",
            "task_type": "legacy_task",
            "timestamp": "2024-01-01T00:00:00Z",
        })

        validator = QueuePayloadValidator()
        result = validator.validate_payload(raw)

        assert result.job_id == "legacy-job-001"
        assert result.is_duplicate is False

    def test_concurrent_payload_validation(self):
        """Concurrent payload validation is thread-safe."""
        import threading

        validator = QueuePayloadValidator()
        results = []

        def validate(index):
            raw = json.dumps({"job_id": f"job-{index}", "task_type": "compute"})
            result = validator.validate_payload(raw)
            results.append(result)

        threads = [threading.Thread(target=validate, args=(i,)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(results) == 10
        assert all(not r.is_duplicate for r in results)