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
from types import GenericAlias, UnionType
from typing import Any, Union, Unpack, cast, get_args, get_origin

from typeguard import (
    TypeCheckerCallable,
    TypeCheckError,
    TypeCheckMemo,
    check_type_internal,
    checker_lookup_functions,
)

from .ndarray_types import is_ndarray_class, ndarray_parts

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
            # Ahead of typeguard's built-in lookup too, which checks only that the
            # value is an ndarray and ignores the dtype.
            checker_lookup_functions.insert(0, _lookup_ndarray)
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
        return GenericAlias(tuple, get_args(arg))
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


# numpy ndarray dtypes --------------------------------------------------------
# typeguard checks only that the value is an ndarray, never its dtype, so a
# `float64` array passes as `NDArray[np.uint8]`. numpy is not imported: the
# array's `dtype.type` is compared with the declared scalar type by `issubclass`.


def _lookup_ndarray(
    origin_type: Any, args: tuple[Any, ...], extras: tuple[Any, ...]
) -> TypeCheckerCallable | None:
    if _declared_ndarray(origin_type, args) is not None:
        return _check_ndarray
    return None


def _declared_ndarray(
    origin_type: Any, args: tuple[Any, ...]
) -> tuple[type, tuple[type, ...]] | None:
    """The array class and the scalar types its dtype may have.

    `None` if the type is not an ndarray type or declares no concrete dtype, in
    which case typeguard's own instance check is enough.
    """
    if isinstance(origin_type, type) and not is_ndarray_class(origin_type):
        return None  # The common case, decided without building a new alias.
    try:
        annotation: object = cast(Any, origin_type)[args] if args else origin_type
    except TypeError:
        return None
    parts = ndarray_parts(annotation)
    if parts is None:
        return None
    cls, scalar = parts
    scalars = _scalar_classes(scalar)
    return None if scalars is None else (cls, scalars)


def _scalar_classes(scalar: object) -> tuple[type, ...] | None:
    if scalar is Any:  # A class since Python 3.11, but accepts every dtype.
        return None
    if isinstance(scalar, type):
        return (scalar,)
    if get_origin(scalar) in (Union, UnionType):
        members = [_scalar_classes(member) for member in get_args(scalar)]
        if any(member is None for member in members):
            return None
        return tuple(cls for member in members if member for cls in member)
    return None


def _check_ndarray(
    value: Any, origin_type: Any, args: tuple[Any, ...], memo: TypeCheckMemo
) -> None:
    declared = _declared_ndarray(origin_type, args)
    assert declared is not None  # Only looked up for such types.
    cls, scalars = declared
    if not isinstance(value, cls):
        raise TypeCheckError(
            f"is not an instance of {cls.__module__}.{cls.__qualname__}"
        )
    dtype: object = getattr(value, "dtype", None)
    dtype_type: object = getattr(dtype, "type", None)
    if not (isinstance(dtype_type, type) and issubclass(dtype_type, scalars)):
        names = " | ".join(scalar.__name__ for scalar in scalars)
        raise TypeCheckError(f"has dtype {dtype}, expected {names}")
