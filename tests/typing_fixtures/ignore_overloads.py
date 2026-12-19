"""Under `wait_on_no_upstream="ignore"` every target parameter without a default must accept `Missing`.

The node's upstream shape is inferred from the target, with `| Missing` kept in
each slot so the runtime check accepts `MISSING`.
"""

from typing import assert_type

from realtime_pipeline import MISSING, Missing, Node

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

# A parameter with a default receives the default instead of `MISSING`, so it
# needs no `| Missing`. Parameters without a default still do.


def default_last(a: int | Missing, b: str = "b") -> None: ...


def defaults_last_two(a: int | Missing, b: int = 1, c: str = "c") -> str: ...


def defaults_only(a: int = 1, b: str = "b") -> None: ...


def default_accepting_missing(a: int | Missing, b: str | Missing = MISSING) -> None: ...


def default_after_plain(a: int, b: str = "b") -> None: ...


def default_after_two_plain(a: int | Missing, b: int, c: str = "c") -> None: ...


def eight_last_default(
    a: int | Missing,
    b: int | Missing,
    c: int | Missing,
    d: int | Missing,
    e: int | Missing,
    f: int | Missing,
    g: int | Missing,
    h: str = "h",
) -> None: ...


assert_type(
    Node(target=default_last, wait_on_no_upstream="ignore"),
    Node[int | Missing, str, None],
)
assert_type(
    Node(target=defaults_last_two, wait_on_no_upstream="ignore"),
    Node[int | Missing, int, str, str],
)
assert_type(
    Node(target=defaults_only, wait_on_no_upstream="ignore"), Node[int, str, None]
)
assert_type(
    Node(target=default_accepting_missing, wait_on_no_upstream="ignore"),
    Node[int | Missing, str | Missing, None],
)
assert_type(
    Node(target=eight_last_default, wait_on_no_upstream="ignore"),
    Node[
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
Node(target=default_after_plain, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]
Node(target=default_after_two_plain, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]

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

# Past the cap, parameters with defaults need no `| Missing` either, and every
# parameter still becomes a slot.


def ten_defaults(
    a: int | Missing,
    b: int | Missing,
    c: int | Missing,
    d: int | Missing,
    e: int | Missing,
    f: int | Missing,
    g: int | Missing,
    h: int = 0,
    i: str = "i",
    j: bytes = b"",
) -> float: ...


def nine_defaults_from_second(
    a: int | Missing,
    b: int = 0,
    c: int = 0,
    d: int = 0,
    e: int = 0,
    f: int = 0,
    g: int = 0,
    h: int = 0,
    i: str = "i",
) -> float: ...


def nine_last_default(
    a: int | Missing,
    b: int | Missing,
    c: int | Missing,
    d: int | Missing,
    e: int | Missing,
    f: int | Missing,
    g: int | Missing,
    h: int | Missing,
    i: str = "i",
) -> float: ...


def nine_defaults_first_plain(
    a: int,
    b: int = 0,
    c: int = 0,
    d: int = 0,
    e: int = 0,
    f: int = 0,
    g: int = 0,
    h: int = 0,
    i: str = "i",
) -> float: ...


assert_type(
    Node(target=ten_defaults, wait_on_no_upstream="ignore"),
    Node[
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int,
        str,
        bytes,
        float,
    ],
)
assert_type(
    Node(target=nine_defaults_from_second, wait_on_no_upstream="ignore"),
    Node[int | Missing, int, int, int, int, int, int, int, str, float],
)
assert_type(
    Node(target=nine_last_default, wait_on_no_upstream="ignore"),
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
        float,
    ],
)
Node(target=nine_defaults_first_plain, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]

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

# Parameters with defaults may come before `*args`, and need no `| Missing`.


def fan_default(a: int | Missing, b: int = 1, *rest: str | Missing) -> float: ...


def fan_defaults_two(
    a: int | Missing, b: int = 1, c: bytes = b"", *rest: str | Missing
) -> float: ...


def fan_defaults_only(a: int = 1, *rest: str | Missing) -> float: ...


def fan_eight_defaults(
    a: int | Missing,
    b: int | Missing,
    c: int | Missing,
    d: int | Missing,
    e: int | Missing,
    f: int | Missing,
    g: int = 0,
    h: str = "h",
    *rest: str | Missing,
) -> None: ...


def fan_default_plain_rest(a: int | Missing, b: int = 1, *rest: str) -> float: ...


def fan_default_plain_prefix(a: int, b: int = 1, *rest: str | Missing) -> float: ...


assert_type(
    Node(target=fan_default, wait_on_no_upstream="ignore"),
    Node[int | Missing, int, *tuple[str | Missing, ...], float],
)
assert_type(
    Node(target=fan_defaults_two, wait_on_no_upstream="ignore"),
    Node[int | Missing, int, bytes, *tuple[str | Missing, ...], float],
)
assert_type(
    Node(target=fan_defaults_only, wait_on_no_upstream="ignore"),
    Node[int, *tuple[str | Missing, ...], float],
)
assert_type(
    Node(target=fan_eight_defaults, wait_on_no_upstream="ignore"),
    Node[
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int | Missing,
        int,
        str,
        *tuple[str | Missing, ...],
        None,
    ],
)
deprecated_fan = Node(target=fan_default_plain_rest, wait_on_no_upstream="ignore")  # pyright: ignore[reportDeprecated]
assert_type(deprecated_fan, Node[int | Missing, int, *tuple[str, ...], float])
Node(target=fan_default_plain_prefix, wait_on_no_upstream="ignore")  # pyright: ignore[reportCallIssue, reportArgumentType]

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
