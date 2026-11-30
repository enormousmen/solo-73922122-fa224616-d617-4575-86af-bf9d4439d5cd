"""Domain errors used by the sorting engine."""

from __future__ import annotations


class SettlementError(Exception):
    """Base class for errors that are reported to the web UI."""

    error_type = "internal"

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


class RowError(SettlementError):
    """The uploaded statement contains a malformed row."""

    error_type = "invalid_row"


class HeaderError(SettlementError):
    """The uploaded statement has an unusable header."""

    error_type = "invalid_header"


class EmptyStatementError(SettlementError):
    """The uploaded statement contains no bill rows."""

    error_type = "empty_statement"


class InsufficientSpaceError(SettlementError):
    """Even a single statement cannot fit in the configured temp-space quota."""

    error_type = "insufficient_space"


class SimulatedWriteError(SettlementError):
    """Fault injection: the merge phase was asked to fail after N bytes."""

    error_type = "merge_write_failed"


class WriteFailureError(SettlementError):
    """A real write failure (for example ENOSPC) happened."""

    error_type = "write_failed"


class JobCancelled(Exception):
    """Internal cooperative-cancellation signal."""
