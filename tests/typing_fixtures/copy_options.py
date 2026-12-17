"""`copy_from_upstream` and `copy_for_downstream` are accepted by every `__init__` overload.

Each call below matches a different family of overloads, and the inferred node
type stays the same as without the options.
"""

from typing import assert_type

from realtime_pipeline import Missing, Node


def no_parameters() -> int: ...


def one(a: int | Missing) -> str: ...


def one_with_default(a: int = 0) -> str: ...


def variadic(a: int | Missing, *rest: str | Missing) -> None: ...


def nine(
    a: int | Missing,
    b: int | Missing,
    c: int | Missing,
    d: int | Missing,
    e: int | Missing,
    f: int | Missing,
    g: int | Missing,
    h: int | Missing,
    i: str,
) -> None: ...


def plain(a: int, b: str) -> float: ...


assert_type(
    Node(
        target=no_parameters,
        wait_on_no_upstream="ignore",
        copy_from_upstream=True,
        copy_for_downstream=True,
    ),
    Node[int],
)
assert_type(
    Node(
        target=one,
        wait_on_no_upstream="ignore",
        copy_from_upstream=True,
        copy_for_downstream=True,
    ),
    Node[int | Missing, str],
)
assert_type(
    Node(
        target=one_with_default,
        wait_on_no_upstream="ignore",
        copy_from_upstream=True,
        copy_for_downstream=True,
    ),
    Node[int, str],
)
assert_type(
    Node(
        target=variadic,
        wait_on_no_upstream="ignore",
        copy_from_upstream=True,
        copy_for_downstream=True,
    ),
    Node[int | Missing, *tuple[str | Missing, ...], None],
)
assert_type(
    Node(
        target=nine,
        wait_on_no_upstream="ignore",
        copy_from_upstream=True,
        copy_for_downstream=True,
    ),
    Node[
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        str,
        None,
    ],
)
assert_type(
    Node(
        target=plain,
        wait_on_no_upstream=True,
        copy_from_upstream=True,
        copy_for_downstream=True,
    ),
    Node[int, str, float],
)

Node(wait_on_no_upstream="error", copy_from_upstream=True, copy_for_downstream=True)
declared = Node[int, str](
    target=str, wait_on_no_upstream="error", copy_from_upstream=False
)

assert_type(declared.copy_from_upstream, bool)
assert_type(declared.copy_for_downstream, bool)
declared.copy_for_downstream = True

Node(target=plain, wait_on_no_upstream=True, copy_from_upstream="yes")  # pyright: ignore[reportCallIssue, reportArgumentType]
Node(target=one, wait_on_no_upstream="ignore", copy_for_downstream=None)  # pyright: ignore[reportCallIssue, reportArgumentType]
