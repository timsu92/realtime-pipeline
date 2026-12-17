"""numpy ndarray types, recognised without importing numpy.

numpy is not a dependency of this library, so arrays and their types are
recognised by duck typing: an ndarray class is one whose MRO contains a class
named ``ndarray`` from the ``numpy`` module.

An ndarray type is ``ndarray[shape, dtype[scalar]]`` (or a subclass written the
same way). ``numpy.typing.NDArray[scalar]`` is spelled differently across numpy
versions: older ones define it as a plain alias of ``ndarray[...]``, newer ones
as a PEP 695 type alias, which is expanded here. Only the dtype's scalar type is
of interest; the shape is ignored.
"""

from typing import Any, TypeVar, cast, get_args, get_origin


def ndarray_parts(tp: object) -> tuple[type, object | None] | None:
    """The array class and the dtype's scalar type of the ndarray type ``tp``.

    The scalar type is ``None`` when ``tp`` does not declare it (a bare
    ``ndarray``, a bare dtype, or a type variable left unsubstituted). ``Any``
    is returned as is. The result is ``None`` if ``tp`` is not an ndarray type.
    """
    tp = _expand_type_alias(tp)
    origin = get_origin(tp)
    cls = tp if origin is None else origin
    if not isinstance(cls, type) or not is_ndarray_class(cls):
        return None
    args = get_args(tp)
    if len(args) != 2:
        return cls, None
    dtype = args[1]
    if dtype is Any:
        return cls, Any
    dtype_args = get_args(dtype)
    if len(dtype_args) != 1 or isinstance(dtype_args[0], TypeVar):
        return cls, None
    return cls, dtype_args[0]


def is_ndarray_class(cls: type) -> bool:
    return any(
        base.__name__ == "ndarray" and base.__module__ == "numpy"
        for base in cls.__mro__
    )


def _expand_type_alias(tp: object) -> object:
    """Replace a (subscripted) PEP 695 type alias with the type it stands for."""
    origin = get_origin(tp)
    alias = tp if origin is None else origin
    value: object = getattr(alias, "__value__", None)
    if value is None or isinstance(alias, type):
        return tp
    if alias is not tp:
        try:
            value = cast(Any, value)[get_args(tp)]
        except TypeError:
            return tp
    return _expand_type_alias(value)
