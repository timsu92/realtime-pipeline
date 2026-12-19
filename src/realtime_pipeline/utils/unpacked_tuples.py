"""PEP 646 unpacked tuples, as in `tuple[int, *tuple[str, ...]]` or `Node[int, *tuple[str, ...], None]`.

A type argument list may splice in the items of an unpacked tuple (`*tuple[...]`
or `Unpack[tuple[...]]`), at most one of which is unbounded. `TupleShape` is the
flat result: fixed leading items, the unbounded part if any, fixed trailing items.
"""

from dataclasses import dataclass
from types import GenericAlias
from typing import Unpack, get_args, get_origin


def unpacked_inner(arg: object) -> object | None:
    """What `*X` or `Unpack[X]` unpacks (`X`), or `None` if `arg` is not unpacked."""
    if get_origin(arg) is Unpack:
        inner: object = get_args(arg)[0]
        return inner
    if getattr(arg, "__unpacked__", False):
        # `*tuple[...]` is the plain generic alias `tuple[...]` marked as unpacked.
        return GenericAlias(tuple, get_args(arg))
    return None


def is_unpacked(arg: object) -> bool:
    return unpacked_inner(arg) is not None


@dataclass(frozen=True)
class TupleShape:
    """Fixed leading items, an optional unbounded part, fixed trailing items."""

    prefix: tuple[object, ...]
    unbounded: tuple[object] | None
    """`(item type,)` of the unbounded part; `None` if there is none."""
    suffix: tuple[object, ...]

    @property
    def fixed_count(self) -> int:
        return len(self.prefix) + len(self.suffix)

    @property
    def entries(self) -> tuple[object, ...]:
        """The item types in order, the unbounded part counting as one entry."""
        return self.prefix + (self.unbounded or ()) + self.suffix


def tuple_shape(args: tuple[object, ...], unknown: object) -> TupleShape:
    """The shape of `tuple[*args]`, where `args` are the arguments of a tuple type.

    `(X, ...)` is unbounded, and `((),)` (typeguard's spelling of `tuple[()]`) is
    empty. An unpacked `TypeVarTuple`, or anything else unpacked that is not a
    tuple, is an unbounded part of `unknown` items: the caller decides what an
    unknown item type is. Raises `TypeError` for more than one unbounded part.
    """
    builder = _ShapeBuilder(unknown)
    builder.add_tuple_args(args)
    return builder.build()


def items_shape(items: tuple[object, ...], unknown: object) -> TupleShape:
    """The shape of a type argument list such as `Node[...]`'s.

    Unlike `tuple_shape`, `(X, ...)` is not special here: only unpacked items
    are spliced in, every other item is one fixed item.
    """
    builder = _ShapeBuilder(unknown)
    builder.add_items(items)
    return builder.build()


class _ShapeBuilder:
    def __init__(self, unknown: object) -> None:
        self._unknown = unknown
        self._prefix: list[object] = []
        self._unbounded: tuple[object] | None = None
        self._suffix: list[object] = []

    def add_tuple_args(self, args: tuple[object, ...]) -> None:
        if args == ((),):
            return
        if len(args) == 2 and args[1] is Ellipsis:
            self._set_unbounded(args[0])
        else:
            self.add_items(args)

    def add_items(self, items: tuple[object, ...]) -> None:
        for item in items:
            inner = unpacked_inner(item)
            if inner is None:
                (self._prefix if self._unbounded is None else self._suffix).append(item)
            elif get_origin(inner) is tuple:
                self.add_tuple_args(get_args(inner))
            else:
                self._set_unbounded(self._unknown)

    def _set_unbounded(self, item: object) -> None:
        if self._unbounded is not None:
            raise TypeError("more than one unbounded unpacked tuple")
        self._unbounded = (item,)

    def build(self) -> TupleShape:
        return TupleShape(tuple(self._prefix), self._unbounded, tuple(self._suffix))
