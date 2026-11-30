"""Built-in unordered sample statements (each more than 32 bill rows)."""

from __future__ import annotations

import random

# Bills on the same account must stay in their original order after sorting;
# the samples deliberately interleave accounts and repeat some of them.
_ACCOUNTS_A = [
    "6222-0007",
    "6222-0003",
    "6222-0010",
    "6222-0001",
    "6222-0007",
    "6222-0004",
    "6222-0002",
    "6222-0010",
    "6222-0005",
    "6222-0003",
    "6222-0006",
    "6222-0008",
    "6222-0001",
    "6222-0009",
    "6222-0004",
    "6222-0007",
    "6222-0002",
    "6222-0003",
    "6222-0006",
    "6222-0005",
    "6222-0009",
    "6222-0008",
    "6222-0010",
    "6222-0001",
    "6222-0004",
    "6222-0007",
    "6222-0002",
    "6222-0006",
    "6222-0003",
    "6222-0009",
    "6222-0005",
    "6222-0008",
    "6222-0001",
    "6222-0010",
    "6222-0004",
    "6222-0002",
    "6222-0007",
    "6222-0006",
    "6222-0003",
    "6222-0005",
]

_ACCOUNTS_B = [
    "6222-0009",
    "6222-0002",
    "6222-0011",
    "6222-0006",
    "6222-0001",
    "6222-0011",
    "6222-0005",
    "6222-0012",
    "6222-0002",
    "6222-0008",
    "6222-0001",
    "6222-0004",
    "6222-0009",
    "6222-0012",
    "6222-0007",
    "6222-0003",
    "6222-0006",
    "6222-0011",
    "6222-0005",
    "6222-0010",
    "6222-0012",
    "6222-0008",
    "6222-0002",
    "6222-0007",
    "6222-0004",
    "6222-0001",
    "6222-0009",
    "6222-0003",
    "6222-0011",
    "6222-0006",
    "6222-0010",
    "6222-0005",
    "6222-0012",
    "6222-0004",
    "6222-0008",
    "6222-0002",
    "6222-0010",
    "6222-0001",
    "6222-0007",
    "6222-0003",
    "6222-0009",
    "6222-0005",
]


def _statement(title: str, accounts: list[str], seed: int) -> str:
    rng = random.Random(seed)
    lines = ["账号\t金额\t摘要\t流水号"]
    for index, account in enumerate(accounts, 1):
        amount = round(rng.uniform(-5000, 5000), 2)
        memo = rng.choice(["消费", "转账", "还款", "退款", "利息"])
        lines.append(f"{account}\t{amount:.2f}\t{memo}\t{title}-{index:03d}")
    return "\n".join(lines) + "\n"


def sample_a() -> str:
    return _statement("SA", _ACCOUNTS_A, seed=20261129)


def sample_b() -> str:
    return _statement("SB", _ACCOUNTS_B, seed=4748)


def samples() -> dict[str, str]:
    return {"账单A.txt": sample_a(), "账单B.txt": sample_b()}
