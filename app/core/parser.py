"""Statement parsing and account-ordering helpers.

A statement is a UTF-8 delimited text file (tab or comma).  It may start with
a header row; the account column is discovered from well-known header names,
otherwise the first column is used.  Every non-empty line after the header is
one bill row and keeps its original bytes for output.

Parsing is streaming: :func:`iter_rows` never materialises more than the row
currently being examined, which is what allows the external sorter to hold at
most 32 parsed bill rows in memory.
"""

from __future__ import annotations

import csv
import math
import os
import struct
from dataclasses import dataclass
from typing import Iterator

from .errors import EmptyStatementError, RowError

ACCOUNT_HEADER_NAMES = {
    "账号",
    "帐号",
    "账户",
    "账户号",
    "account",
    "account_no",
    "accountno",
    "account_id",
    "accountid",
    "acct",
}

# Spill record: 8-byte sequence + 4-byte account length + account +
# 4-byte raw length + raw line.
RUN_RECORD_OVERHEAD = 16
SORT_BUFFER_ROWS = 32
MERGE_FAN_IN = 32


def _normalise_header(name: str) -> str:
    return name.strip().lower().replace(" ", "").replace("_", "")


def _sniff_delimiter(line: str) -> str | None:
    """Pick tab or comma, whichever the line uses more of."""
    tabs = line.count("\t")
    commas = line.count(",")
    if tabs == 0 and commas == 0:
        return None
    return "\t" if tabs >= commas else ","


def _decode_line(raw: bytes, line_no: int) -> str:
    payload = raw
    if line_no == 1 and payload.startswith(b"\xef\xbb\xbf"):
        payload = payload[3:]
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RowError(f"第 {line_no} 行不是合法的 UTF-8 文本") from exc


def _strip_bom(raw: bytes) -> bytes:
    if raw.startswith(b"\xef\xbb\xbf"):
        return raw[3:]
    return raw


def _strip_terminator(raw: bytes) -> bytes:
    if raw.endswith(b"\n"):
        raw = raw[:-1]
    if raw.endswith(b"\r"):
        raw = raw[:-1]
    return raw


@dataclass(frozen=True)
class StatementFormat:
    delimiter: str | None
    has_header: bool
    header_line_no: int | None
    header_raw: bytes | None
    header_fields: tuple[str, ...]
    account_index: int
    account_name: str | None

    def account_of(self, text: str) -> str:
        """The account value of one data line, or ``""`` if it has none."""
        fields = split_fields(text, self)
        if self.account_index >= len(fields):
            return ""
        return fields[self.account_index].strip()

    def describe(self) -> str:
        delimiter_name = {None: "单列", "\t": "制表符", ",": "逗号"}[self.delimiter]
        head = "有表头" if self.has_header else "无表头"
        return f"{delimiter_name}分隔，{head}，账号列 #{self.account_index + 1}"


@dataclass(frozen=True)
class ParsedRow:
    seq: int
    account: str
    raw: bytes
    line_no: int


def read_format(path: str | os.PathLike[str]) -> StatementFormat:
    """Inspect the first non-empty line and decide how to parse the file."""
    first_raw: bytes | None = None
    first_no = 0
    with open(path, "rb") as handle:
        for line_no, raw in enumerate(handle, 1):
            if not _strip_terminator(raw).strip():
                continue
            first_raw = raw
            first_no = line_no
            break
    if first_raw is None:
        raise EmptyStatementError("账单没有任何有效行")

    first_text = _decode_line(first_raw, first_no).strip("\r\n")
    delimiter = _sniff_delimiter(first_text)
    if delimiter is None:
        fields = [first_text.strip()]
    else:
        try:
            fields = next(csv.reader([first_text], delimiter=delimiter))
        except csv.Error as exc:  # pragma: no cover - csv is lenient in practice
            raise RowError(f"第 {first_no} 行无法拆分：{exc}") from exc
    normalised = {_normalise_header(field): idx for idx, field in enumerate(fields)}
    account_index: int | None = None
    account_name: str | None = None
    for name, idx in normalised.items():
        if name in ACCOUNT_HEADER_NAMES:
            account_index = idx
            account_name = fields[idx].strip()
            break

    header_raw = None
    if account_index is not None:
        header_raw = _strip_bom(_strip_terminator(first_raw))
        return StatementFormat(
            delimiter=delimiter,
            has_header=True,
            header_line_no=first_no,
            header_raw=header_raw,
            header_fields=tuple(fields),
            account_index=account_index,
            account_name=account_name,
        )

    # No recognised header: treat the first line as data, first column as the
    # account.  A single-column file is accepted as well.
    return StatementFormat(
        delimiter=delimiter,
        has_header=False,
        header_line_no=None,
        header_raw=None,
        header_fields=(),
        account_index=0,
        account_name=None,
    )


def split_fields(text: str, fmt: StatementFormat) -> list[str]:
    """Split one line according to the statement's delimiter."""
    if fmt.delimiter is None:
        return [text.strip()]
    try:
        return next(csv.reader([text], delimiter=fmt.delimiter))
    except csv.Error as exc:  # pragma: no cover - csv is lenient in practice
        raise RowError(f"无法按 {fmt.delimiter!r} 拆分一行：{exc}") from exc


def iter_rows(
    path: str | os.PathLike[str],
    fmt: StatementFormat | None = None,
) -> Iterator[ParsedRow]:
    fmt = fmt or read_format(path)
    seq = 0
    with open(path, "rb") as handle:
        for line_no, raw in enumerate(handle, 1):
            payload = _strip_terminator(raw)
            if not payload.strip():
                continue
            if fmt.has_header and line_no == fmt.header_line_no:
                continue
            if line_no == 1:
                payload = _strip_bom(payload)
            text = _decode_line(payload, line_no)
            fields = split_fields(text, fmt)
            if fmt.account_index >= len(fields):
                raise RowError(
                    f"第 {line_no} 行缺少账号列（第 {fmt.account_index + 1} 列）"
                )
            account = fields[fmt.account_index].strip()
            if not account:
                raise RowError(f"第 {line_no} 行的账号为空")
            yield ParsedRow(seq=seq, account=account, raw=payload, line_no=line_no)
            seq += 1


def sort_key(account: str, seq: int) -> tuple[str, int]:
    """Ascending account; equal accounts keep their original line order."""
    return (account, seq)


@dataclass(frozen=True)
class ScanStats:
    fmt: StatementFormat
    rows: int
    spill_bytes: int
    output_bytes: int
    run_count: int
    peak_bytes: int
    max_line_bytes: int
    first_data_line: int | None

    @property
    def merge_levels(self) -> int:
        levels = 0
        runs = self.run_count
        while runs > MERGE_FAN_IN:
            runs = math.ceil(runs / MERGE_FAN_IN)
            levels += 1
        return levels


def scan_statement(
    path: str | os.PathLike[str], buffer_rows: int = SORT_BUFFER_ROWS
) -> ScanStats:
    """Read the statement once without retaining bill rows.

    The returned sizes are the byte counts a job will charge to the shared
    quota: spill records, the final sorted result (including its header) and
    the peak over all phases.  The scan itself keeps no bill rows in memory.
    """
    fmt = read_format(path)
    rows = 0
    spill = 0
    output = len(fmt.header_raw) + 1 if fmt.header_raw is not None else 0
    max_line = 0
    first_data_line: int | None = None
    for row in iter_rows(path, fmt):
        if first_data_line is None:
            first_data_line = row.line_no
        rows += 1
        raw_len = len(row.raw)
        spill += RUN_RECORD_OVERHEAD + len(row.account.encode("utf-8")) + raw_len
        output += raw_len + 1
        max_line = max(max_line, raw_len)
    if rows == 0:
        raise EmptyStatementError("账单只有表头或空行，没有可排序的明细")
    run_count = max(1, math.ceil(rows / buffer_rows))
    # Charged bytes are the files physically present under the job directory.
    # * Single pass: every run stays on disk while the result is written, so
    #   the peak is runs + result.
    # * Multi-pass: one level of intermediates (at most a statement's worth of
    #   spill bytes) is written while the previous level is still there, and
    #   the final result is written after that level is complete, so the peak
    #   is max(2 * runs, runs + result).
    if run_count <= MERGE_FAN_IN:
        peak = spill + output
    else:
        peak = max(2 * spill, spill + output)
    return ScanStats(
        fmt=fmt,
        rows=rows,
        spill_bytes=spill,
        output_bytes=output,
        run_count=run_count,
        peak_bytes=peak,
        max_line_bytes=max_line,
        first_data_line=first_data_line,
    )


def write_run_record(handle, seq: int, account: str, raw: bytes) -> int:
    account_bytes = account.encode("utf-8")
    payload = struct.pack(">QI", seq, len(account_bytes)) + account_bytes
    payload += struct.pack(">I", len(raw)) + raw
    handle.write(payload)
    return len(payload)


def read_run_record(handle) -> tuple[int, str, bytes] | None:
    header = handle.read(12)
    if not header:
        return None
    if len(header) != 12:
        raise RowError("排序段文件已损坏：记录头不完整")
    seq, account_len = struct.unpack(">QI", header)
    account_bytes = handle.read(account_len)
    raw_len_bytes = handle.read(4)
    if len(account_bytes) != account_len or len(raw_len_bytes) != 4:
        raise RowError("排序段文件已损坏：账号或长度字段不完整")
    (raw_len,) = struct.unpack(">I", raw_len_bytes)
    raw = handle.read(raw_len)
    if len(raw) != raw_len:
        raise RowError("排序段文件已损坏：明细内容不完整")
    return seq, account_bytes.decode("utf-8"), raw
