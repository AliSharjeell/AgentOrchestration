"""Queue payload validation for legacy queue records - Issue #2594"""

import json
import logging
from dataclasses import dataclass
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


class QueuePayloadError(Exception):
    """Error in queue payload handling."""
    pass


@dataclass
class ValidatedPayload:
    """Validated and normalized queue payload."""
    job_id: str
    payload: Dict[str, Any]
    is_duplicate: bool = False


class QueuePayloadValidator:
    """Validates queue payloads to prevent malformed job processing.

    Ensures:
    - Payloads are well-formed JSON
    - Required fields are present
    - Jobs are not duplicated
    - Invalid payloads are rejected safely
    """

    REQUIRED_FIELDS = ["job_id", "task_type"]
    MAX_PAYLOAD_SIZE = 1024 * 1024  # 1MB

    def __init__(self):
        self._processed_jobs = set()  # For idempotency check
        self._lock = __import__("threading").Lock()

    def validate_payload(self, raw_payload: str) -> ValidatedPayload:
        """Validate and parse a queue payload.

        Args:
            raw_payload: Raw JSON string from queue

        Returns:
            ValidatedPayload with job_id and normalized payload

        Raises:
            QueuePayloadError: If payload is invalid
        """
        # Check for empty payload
        if not raw_payload or not raw_payload.strip():
            logger.warning("Received empty queue payload")
            raise QueuePayloadError("Empty payload")

        # Check size limit
        if len(raw_payload) > self.MAX_PAYLOAD_SIZE:
            logger.warning(f"Payload exceeds size limit: {len(raw_payload)} bytes")
            raise QueuePayloadError(f"Payload too large: {len(raw_payload)} bytes")

        # Parse JSON
        try:
            payload = json.loads(raw_payload)
        except json.JSONDecodeError as e:
            logger.warning(f"Invalid JSON in payload: {e}")
            raise QueuePayloadError(f"Invalid JSON: {e}")

        # Check that payload is a dict
        if not isinstance(payload, dict):
            logger.warning(f"Payload is not a dict: {type(payload)}")
            raise QueuePayloadError(f"Expected dict, got {type(payload).__name__}")

        # Validate required fields
        for field in self.REQUIRED_FIELDS:
            if field not in payload:
                logger.warning(f"Missing required field: {field}")
                raise QueuePayloadError(f"Missing required field: {field}")

            # Check that required fields are non-empty strings
            if field == "job_id" and not isinstance(payload[field], str):
                raise QueuePayloadError(f"job_id must be a string")

        job_id = payload["job_id"]

        # Check for duplicate (idempotency)
        with self._lock:
            is_duplicate = job_id in self._processed_jobs
            if not is_duplicate:
                self._processed_jobs.add(job_id)
                # Limit stored job IDs to prevent memory leak
                if len(self._processed_jobs) > 100000:
                    # Remove oldest half
                    to_remove = list(self._processed_jobs)[:50000]
                    for jid in to_remove:
                        self._processed_jobs.discard(jid)

        logger.info(f"Validated payload for job {job_id}, duplicate={is_duplicate}")

        return ValidatedPayload(
            job_id=job_id,
            payload=payload,
            is_duplicate=is_duplicate,
        )

    def is_processed(self, job_id: str) -> bool:
        """Check if a job has already been processed."""
        with self._lock:
            return job_id in self._processed_jobs

    def mark_processed(self, job_id: str) -> None:
        """Mark a job as processed for idempotency tracking."""
        with self._lock:
            self._processed_jobs.add(job_id)

    def clear_processed_jobs(self) -> None:
        """Clear the processed jobs cache. Use for testing."""
        with self._lock:
            self._processed_jobs.clear()