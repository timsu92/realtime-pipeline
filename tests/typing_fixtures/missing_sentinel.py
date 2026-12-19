"""`MISSING` is typed as `Missing`, so only `X | Missing` parameters accept it."""

from typing import assert_type

from realtime_pipeline import MISSING, Missing


def accepts(value: int | Missing) -> None: ...


def rejects(value: int) -> None: ...


assert_type(MISSING, Missing)
accepts(MISSING)
accepts(1)
rejects(MISSING)  # pyright: ignore[reportArgumentType]


class SubMissing(Missing):  # pyright: ignore[reportGeneralTypeIssues]
    """`Missing` is final: `MISSING` is its only instance."""
