"""typeguard checkers for types typeguard cannot check by itself.

typeguard keeps its checker lookup functions in the process-wide list
`typeguard.checker_lookup_functions`, so registering a checker affects every
`check_type` call in the process, including calls made by user code. That is
acceptable because each lookup function here claims only types typeguard itself
gets wrong, and returns `None` for everything else so typeguard's own behavior is
unchanged. Registration is lazy (on the first runtime check) so that importing the
library does not touch typeguard's global state, and it is done once.

Checkers registered here are also used when the type is nested, for example
`list[tuple[int, *tuple[str, ...]]]`, because typeguard consults the lookup
functions at every level.
"""

import threading
from typing import Any, Unpack, cast, get_args, get_origin

from typeguard import (
    TypeCheckerCallable,
    TypeCheckError,
    TypeCheckMemo,
    check_type_internal,
    checker_lookup_functions,
)

_registered = False
_register_lock = threading.Lock()


def register_checkers() -> None:
    """Registers this module's checkers with typeguard. Safe to call repeatedly."""
    global _registered
    if _registered:
        return
    with _register_lock:
        if not _registered:
            # Ahead of typeguard's built-in lookup, which would otherwise claim
            # every tuple and mis-reject PEP 646 ones.
            checker_lookup_functions.insert(0, _lookup_unpacked_tuple)
            _registered = True


# PEP 646 tuples ----------------------------------------------------------------
# typeguard (up to at least 4.7.0) has no PEP 646 support: it treats
# `tuple[int, *tuple[str, ...]]` as a 2-tuple whose second item is a tuple.


def _lookup_unpacked_tuple(
    origin_type: Any, args: tuple[Any, ...], extras: tuple[Any, ...]
) -> TypeCheckerCallable | None:
    if origin_type is tuple and any(_unpacked_inner(arg) is not None for arg in args):
        return _check_unpacked_tuple
    return None


def _unpacked_inner(arg: Any) -> Any | None:
    """What `*X` or `Unpack[X]` unpacks (`X`), or `None` if `arg` is not unpacked."""
    if get_origin(arg) is Unpack:
        return get_args(arg)[0]
    if getattr(arg, "__unpacked__", False):
        # `*tuple[...]` is the tuple alias itself with `__unpacked__` set.
        return tuple[get_args(arg)]
    return None


class _TupleShape:
    """A tuple type as fixed leading items, an optional unbounded part, fixed trailing items."""

    def __init__(self) -> None:
        self.prefix: list[Any] = []
        self.unbounded: tuple[Any] | None = None  # (element type,) when present
        self.suffix: list[Any] = []

    def add_fixed(self, item: Any) -> None:
        (self.prefix if self.unbounded is None else self.suffix).append(item)

    def add_args(self, args: tuple[Any, ...]) -> None:
        if args == ((),):  # `tuple[()]`, see typeguard's compatibility hack
            return
        if len(args) == 2 and args[1] is Ellipsis:
            self.unbounded = (args[0],)
            return
        for arg in args:
            inner = _unpacked_inner(arg)
            if inner is None:
                self.add_fixed(arg)
            elif get_origin(inner) is tuple:
                self.add_args(get_args(inner) or ((),))
            else:
                # An unpacked TypeVarTuple: any number of items of any type.
                self.unbounded = (Any,)


def _check_unpacked_tuple(
    value: Any, origin_type: Any, args: tuple[Any, ...], memo: TypeCheckMemo
) -> None:
    if not isinstance(value, tuple):
        raise TypeCheckError("is not a tuple")
    items = cast(tuple[Any, ...], value)
    shape = _TupleShape()
    shape.add_args(args)
    fixed_count = len(shape.prefix) + len(shape.suffix)
    if shape.unbounded is None:
        if len(items) != fixed_count:
            raise TypeCheckError(
                f"has wrong number of elements (expected {fixed_count}, "
                f"got {len(items)} instead)"
            )
    elif len(items) < fixed_count:
        raise TypeCheckError(
            f"has too few elements (expected at least {fixed_count}, "
            f"got {len(items)} instead)"
        )

    suffix_start = len(items) - len(shape.suffix)
    for index, expected in [
        *enumerate(shape.prefix),
        *enumerate(shape.suffix, start=suffix_start),
    ]:
        _check_item(items, index, expected, memo)
    if shape.unbounded is not None and shape.unbounded[0] is not Any:
        middle = range(len(shape.prefix), suffix_start)
        for index in memo.config.collection_check_strategy.iterate_samples(middle):
            _check_item(items, index, shape.unbounded[0], memo)


def _check_item(
    items: tuple[Any, ...], index: int, expected: Any, memo: TypeCheckMemo
) -> None:
    try:
        check_type_internal(items[index], expected, memo)
    except TypeCheckError as exc:
        exc.append_path_element(f"item {index}")
        raise
