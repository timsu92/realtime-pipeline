"""Under `wait_on_no_upstream="ignore"` every target parameter must accept `Missing`.

The node's upstream shape is inferred from the target, with `| Missing` kept in
each slot so the runtime check accepts `MISSING`.
"""

from typing import assert_type

from realtime_pipeline import Missing, Node

# Fixed arities.


def one(a: int | Missing) -> str: ...


def one_plain(a: int) -> str: ...


def two(a: int | Missing, b: str | Missing) -> None: ...


def two_second_plain(a: int | Missing, b: str) -> None: ...


def eight(
    a: int | Missing,
    b: int | Missing,
    c: int | Missing,
    d: int | Missing,
    e: int | Missing,
    f: int | Missing,
    g: int | Missing,
    h: str | Missing,
) -> None: ...


def eight_last_plain(
    a: int | Missing,
    b: int | Missing,
    c: int | Missing,
    d: int | Missing,
    e: int | Missing,
    f: int | Missing,
    g: int | Missing,
    h: str,
) -> None: ...


assert_type(Node(target=one, wait_on_no_upstream="ignore"), Node[int | Missing, str])
assert_type(
    Node(target=two, wait_on_no_upstream="ignore"),
    Node[int | Missing, str | Missing, None],
)
assert_type(
    Node(target=eight, wait_on_no_upstream="ignore"),
    Node[
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        str | Missing,
        None,
    ],
)
Node(target=one_plain, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]
Node(target=two_second_plain, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]
Node(target=eight_last_plain, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]

# Beyond eight parameters, the first eight are still checked and every type is kept.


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


def nine_first_plain(
    a: int,
    b: int | Missing,
    c: int | Missing,
    d: int | Missing,
    e: int | Missing,
    f: int | Missing,
    g: int | Missing,
    h: int | Missing,
    i: str,
) -> None: ...


assert_type(
    Node(target=nine, wait_on_no_upstream="ignore"),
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
Node(target=nine_first_plain, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]

# `*args` targets: the variadic shape is inferred, and a variadic element lacking
# `| Missing` is deprecated rather than an error.


def fan(a: int | Missing, *rest: str | Missing) -> None: ...


def fan_only(*rest: str | Missing) -> None: ...


def fan_plain_rest(a: int | Missing, *rest: str) -> None: ...


def fan_plain_prefix(a: int, *rest: str | Missing) -> None: ...


assert_type(
    Node(target=fan, wait_on_no_upstream="ignore"),
    Node[int | Missing, *tuple[str | Missing, ...], None],
)
assert_type(
    Node(target=fan_only, wait_on_no_upstream="ignore"),
    Node[*tuple[str | Missing, ...], None],
)
Node(target=fan_plain_rest, wait_on_no_upstream="ignore")  # pyright: ignore[reportDeprecated]
Node(target=fan_plain_prefix, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]

# Explicit parameters and subclasses must also spell `| Missing`.

Node[int | Missing, str](target=one, wait_on_no_upstream="ignore")
Node[int, str](target=one, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]


class Sub(Node[int | Missing, str]):
    pass


Sub(target=one, wait_on_no_upstream="ignore")


class RunOverride(Node[int, str]):
    pass


# Without a target nothing can be checked, so every policy is accepted.
RunOverride(wait_on_no_upstream="ignore")

# Source nodes take no arguments, so nothing needs `| Missing`.
assert_type(Node(target=lambda: 1, wait_on_no_upstream="ignore"), Node[int])

# Other policies never pass `MISSING`, so plain parameters are fine.
assert_type(Node(target=one_plain, wait_on_no_upstream=True), Node[int, str])
assert_type(Node(target=one_plain, wait_on_no_upstream="error"), Node[int, str])
assert_type(
    Node(target=fan_plain_rest, wait_on_no_upstream="warn_once"),
    Node[int | Missing, *tuple[str, ...], None],
)

# The target may still be passed positionally.
assert_type(Node(1.5, one, wait_on_no_upstream="ignore"), Node[int | Missing, str])
