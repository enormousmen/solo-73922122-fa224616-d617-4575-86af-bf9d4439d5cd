"""Per-account reconciliation of two finished result files.

Both inputs are already sorted by account, so the two result files can be
walked in lock-step and compared group by group without loading either file.
Only one row (plus one group counter) per statement is held at a time.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterator

from .parser import StatementFormat


def _iter_entries(path: str, fmt: StatementFormat) -> Iterator[tuple[str, bytes]]:
    with open(path, "rb") as handle:
        for line_no, raw in enumerate(handle, 1):
            payload = raw.rstrip(b"\r\n")
            if not payload.strip():
                continue
            if fmt.has_header and line_no == fmt.header_line_no:
                continue
            account = fmt.account_of(payload.decode("utf-8"))
            if not account:
                continue
            yield account, payload


def _grouped(path: str, fmt: StatementFormat) -> Iterator[tuple[str, int]]:
    """Yield ``(account, row_count)`` per account; one group at a time."""
    current: str | None = None
    count = 0
    for account, _payload in _iter_entries(path, fmt):
        if account != current:
            if current is not None:
                yield current, count
            current = account
            count = 0
        count += 1
    if current is not None:
        yield current, count


@dataclass
class AccountResult:
    account: str
    left_rows: int
    right_rows: int
    status: str  # "matched" | "left_only" | "right_only"


def reconcile(
    left_path: str,
    left_fmt: StatementFormat,
    right_path: str,
    right_fmt: StatementFormat,
) -> dict:
    """Group both statements by account and report per-account row counts."""
    left = _grouped(left_path, left_fmt)
    right = _grouped(right_path, right_fmt)
    left_item = next(left, None)
    right_item = next(right, None)
    accounts: list[AccountResult] = []
    while left_item is not None or right_item is not None:
        if right_item is None or (
            left_item is not None and left_item[0] < right_item[0]
        ):
            accounts.append(AccountResult(left_item[0], left_item[1], 0, "left_only"))
            left_item = next(left, None)
        elif left_item is None or right_item[0] < left_item[0]:
            accounts.append(
                AccountResult(right_item[0], 0, right_item[1], "right_only")
            )
            right_item = next(right, None)
        else:
            accounts.append(
                AccountResult(left_item[0], left_item[1], right_item[1], "matched")
            )
            left_item = next(left, None)
            right_item = next(right, None)
    return {
        "accounts": [account.__dict__ for account in accounts],
        "account_count": len(accounts),
        "left_only": sum(1 for a in accounts if a.status == "left_only"),
        "right_only": sum(1 for a in accounts if a.status == "right_only"),
        "matched": sum(1 for a in accounts if a.status == "matched"),
        "left_rows": sum(a.left_rows for a in accounts),
        "right_rows": sum(a.right_rows for a in accounts),
    }
