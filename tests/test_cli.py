"""Tests for CLI argument validation - Issue #2580"""

import pytest
import sys
import argparse
from io import StringIO
from src.cli.main import non_negative_int


class TestNonNegativeInt:
    """Test the non_negative_int custom type validator."""

    def test_valid_positive_integer(self):
        """Positive integers are accepted."""
        assert non_negative_int("10") == 10
        assert non_negative_int("100") == 100
        assert non_negative_int("0") == 0

    def test_invalid_negative_integer(self):
        """Negative integers are rejected."""
        with pytest.raises(argparse.ArgumentTypeError) as exc:
            non_negative_int("-1")
        assert "must be >= 0" in str(exc.value)

        with pytest.raises(argparse.ArgumentTypeError) as exc:
            non_negative_int("-100")
        assert "must be >= 0" in str(exc.value)

    def test_invalid_non_integer(self):
        """Non-integer strings are rejected."""
        with pytest.raises(argparse.ArgumentTypeError) as exc:
            non_negative_int("abc")
        assert "not a valid integer" in str(exc.value)

        with pytest.raises(argparse.ArgumentTypeError) as exc:
            non_negative_int("1.5")
        assert "not a valid integer" in str(exc.value)


class TestLogsCommandValidation:
    """Test CLI logs command with --tail validation."""

    def test_logs_tail_valid_values(self, monkeypatch):
        """Valid --tail values work correctly."""
        # Test that positive values are accepted
        valid_values = ["0", "1", "50", "100", "1000"]
        for val in valid_values:
            result = non_negative_int(val)
            assert result >= 0

    def test_logs_tail_invalid_negative(self, monkeypatch):
        """Negative --tail values are rejected."""
        invalid_values = ["-1", "-5", "-100"]
        for val in invalid_values:
            with pytest.raises(argparse.ArgumentTypeError):
                non_negative_int(val)


class TestCLIIntegration:
    """Integration tests for CLI with argument validation."""

    def test_cli_module_imports(self):
        """CLI module imports without errors."""
        from src.cli.main import cli, non_negative_int
        assert callable(non_negative_int)
        assert callable(cli)

    def test_non_negative_int_type_check(self):
        """non_negative_int returns correct type."""
        result = non_negative_int("42")
        assert isinstance(result, int)
        assert result == 42