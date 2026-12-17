import inspect
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import NoneType, UnionType
from typing import (
    Any,
    Concatenate,
    ParamSpec,
    TypeGuard,
    TypeVar,
    Union,
    Unpack,
    cast,
    get_args,
    get_origin,
)

from .typeshed_bases import GenericBases, typeshed_generic_bases


def _is_union_origin(origin: object) -> bool:
    """Whether ``origin`` (from ``get_origin``) denotes a union type.

    ``Optional[X]`` / ``Union[X, Y]`` report ``typing.Union`` while ``X | Y``
    reports ``types.UnionType`` on Python 3.11-3.13 (they are unified in 3.14).
    """
    return origin is Union or origin is UnionType


def _is_class(obj: object) -> TypeGuard[type]:
    return isinstance(obj, type)


def is_type_compatible(actual_type: object, expected_type: object) -> bool:
    """Whether data declared as ``actual_type`` may flow where ``expected_type`` is expected.

    Subtype rules are applied recursively at every nesting level, every type
    parameter being treated as covariant except a ``Callable``'s parameters:

    - Downstream wildcards accept anything: ``Any``, ``object`` and an unbound
      ``TypeVar``. A bare class such as ``list`` accepts every parameterisation
      of itself and its subclasses, and ``dict[str, Any]`` checks only the keys.
    - An upstream that explicitly declares ``Any`` is accepted only by a
      downstream that accepts anything at that position.
    - An upstream ``TypeVar`` says nothing about the data, so it is not checked.
    - Unions: every member of an upstream union must be accepted by the
      downstream, and a downstream union accepts what any of its members accepts.
    - Classes: subclasses are accepted (``bool`` → ``int``). Type parameters are
      followed up the upstream's base chain through ``__orig_bases__``, and for
      stdlib classes through typeshed (``list[int]`` → ``Sequence[int]``); when
      the chain does not reveal them, only the classes are compared.
    - Callables: parameters are contravariant and the return type covariant.
      An upstream ``...`` parameter list is accepted only by a downstream
      ``...``, which accepts any parameters. ``ParamSpec`` and ``Concatenate``
      count as ``...``.
    - Tuples follow pyright, PEP 646 unpacked tuples included: fixed items
      compare positionally, ``tuple[int, int]`` → ``tuple[int, ...]`` but not
      the reverse, and against ``Sequence`` a tuple is the union of its items.
    """
    actual_type = _normalize(actual_type)
    expected_type = _normalize(expected_type)
    if actual_type == expected_type:
        return True

    if expected_type is Any or expected_type is object:
        return True
    if isinstance(expected_type, TypeVar):
        return _type_var_accepts(expected_type, actual_type)
    if actual_type is Any:
        return False
    if isinstance(actual_type, TypeVar):
        return True

    actual_origin = get_origin(actual_type)
    expected_origin = get_origin(expected_type)
    if _is_union_origin(actual_origin):
        return all(is_type_compatible(m, expected_type) for m in get_args(actual_type))
    if _is_union_origin(expected_origin):
        return any(is_type_compatible(actual_type, m) for m in get_args(expected_type))
    if actual_origin is tuple:
        return _tuple_compatible(actual_type, expected_type)

    actual_cls = actual_type if actual_origin is None else actual_origin
    expected_cls = expected_type if expected_origin is None else expected_origin
    if not (_is_class(actual_cls) and _is_class(expected_cls)):
        return False
    try:
        if not issubclass(actual_cls, expected_cls):
            return False
    except TypeError:
        return False

    expected_args = get_args(expected_type)
    if not expected_args:
        return True
    actual_args = _args_as_base(actual_cls, get_args(actual_type), expected_cls)
    if actual_args is None:
        return True
    if expected_origin is Callable:
        return _callable_args_compatible(actual_args, expected_args)
    return _args_compatible(actual_args, expected_args)


def _normalize(tp: object) -> object:
    return NoneType if tp is None else tp


def _type_var_accepts(type_var: TypeVar, actual_type: object) -> bool:
    if type_var.__constraints__:
        return any(is_type_compatible(actual_type, c) for c in type_var.__constraints__)
    if type_var.__bound__ is not None:
        return is_type_compatible(actual_type, type_var.__bound__)
    return True


def _args_compatible(
    actual_args: tuple[object, ...], expected_args: tuple[object, ...]
) -> bool:
    if len(actual_args) != len(expected_args):
        return False
    return all(
        is_type_compatible(actual, expected)
        for actual, expected in zip(actual_args, expected_args, strict=True)
    )


def _callable_args_compatible(
    actual_args: tuple[object, ...], expected_args: tuple[object, ...]
) -> bool:
    """Compare the ``(params, return)`` arguments of two ``Callable`` types.

    The return type is covariant and the parameters contravariant: the
    downstream will call the function with its own parameter types, so each of
    them must be accepted by the upstream's parameter at the same position.

    A ``...`` parameter list (and an ``Any`` parameter) is a wildcard, so a downstream ``...`` accepts any
    parameters while an upstream ``...`` is accepted only by another ``...``.
    ``ParamSpec`` and ``Concatenate`` are treated as ``...``.
    """
    (actual_params, actual_return), (expected_params, expected_return) = (
        actual_args,
        expected_args,
    )
    if not is_type_compatible(actual_return, expected_return):
        return False
    if _is_gradual_params(expected_params):
        return True
    if _is_gradual_params(actual_params):
        return False
    if not isinstance(actual_params, list) or not isinstance(expected_params, list):
        return False
    actual_list = cast("list[object]", actual_params)
    expected_list = cast("list[object]", expected_params)
    if len(actual_list) != len(expected_list):
        return False
    return all(
        _param_compatible(actual, expected)
        for actual, expected in zip(actual_list, expected_list, strict=True)
    )


def _param_compatible(actual: object, expected: object) -> bool:
    """Whether an upstream callable's parameter ``actual`` fits ``expected``.

    The subtype check is reversed, but ``Any`` keeps its side's meaning: a
    downstream ``Any`` is a wildcard and an upstream ``Any`` is strict, as with
    ``...``. ``Any`` nested deeper inside a parameter is not given this
    treatment.
    """
    if expected is Any:
        return True
    if actual is Any:
        return False
    return is_type_compatible(expected, actual)


def _is_gradual_params(params: object) -> bool:
    return (
        params is Ellipsis
        or isinstance(params, ParamSpec)
        or get_origin(params) is Concatenate
    )


@dataclass(frozen=True)
class _TupleShape:
    """A tuple type as fixed leading items, an optional unbounded part, fixed trailing items."""

    prefix: tuple[object, ...]
    unbounded: tuple[object] | None  # (item type,) of the unbounded part
    suffix: tuple[object, ...]

    @property
    def fixed_count(self) -> int:
        return len(self.prefix) + len(self.suffix)

    @property
    def entries(self) -> tuple[object, ...]:
        """The item types in order, the unbounded part counting as one entry."""
        return self.prefix + (self.unbounded or ()) + self.suffix


def _tuple_shape(tuple_type: object) -> _TupleShape:
    prefix: list[object] = []
    unbounded: tuple[object] | None = None
    suffix: list[object] = []

    def add(args: tuple[object, ...]) -> None:
        nonlocal unbounded
        if len(args) == 2 and args[1] is Ellipsis:
            unbounded = (args[0],)
            return
        for arg in args:
            inner = _unpacked_inner(arg)
            if inner is None:
                (prefix if unbounded is None else suffix).append(arg)
            elif get_origin(inner) is tuple:
                add(get_args(inner))
            else:
                # An unpacked TypeVarTuple: unknown items, like an upstream TypeVar.
                unbounded = (_UNKNOWN,)

    add(get_args(tuple_type))
    return _TupleShape(tuple(prefix), unbounded, tuple(suffix))


_UNKNOWN = TypeVar("_UNKNOWN")


def _unpacked_inner(arg: object) -> object | None:
    """What ``*X`` or ``Unpack[X]`` unpacks (``X``), or ``None`` if ``arg`` is not unpacked."""
    if get_origin(arg) is Unpack:
        return get_args(arg)[0]
    if getattr(arg, "__unpacked__", False):
        # ``*tuple[...]`` is the tuple alias itself with ``__unpacked__`` set.
        return tuple[get_args(arg)]
    return None


def _tuple_compatible(actual_type: object, expected_type: object) -> bool:
    """Compare a parameterised upstream tuple with a downstream type, as pyright does.

    Against another tuple, the upstream must have at least as many fixed items
    as the downstream. The downstream's leading items are then matched from the
    start and its trailing items from the end, the upstream's unbounded part
    counting as one item; whatever is left must fit the downstream's unbounded
    part, and must be nothing if the downstream has none. Against any other
    class, such as ``Sequence``, the tuple counts as the union of its item types.
    """
    actual = _tuple_shape(actual_type)
    if get_origin(expected_type) is not tuple:
        if not is_type_compatible(tuple, expected_type):
            return False
        expected_args = get_args(expected_type)
        if not expected_args:
            return True
        expected_cls = get_origin(expected_type)
        if not _is_class(expected_cls):
            return False
        for item in actual.entries:
            item_args = _args_as_base(tuple, (item,), expected_cls)
            if item_args is not None and not _args_compatible(item_args, expected_args):
                return False
        return True

    expected = _tuple_shape(expected_type)
    if expected.unbounded is None:
        return (
            actual.unbounded is None
            and actual.fixed_count == expected.fixed_count
            and _args_compatible(actual.entries, expected.entries)
        )
    if actual.fixed_count < expected.fixed_count:
        return False
    entries = actual.entries
    middle_end = len(entries) - len(expected.suffix)
    return (
        _args_compatible(entries[: len(expected.prefix)], expected.prefix)
        and _args_compatible(entries[middle_end:], expected.suffix)
        and all(
            is_type_compatible(item, expected.unbounded[0])
            for item in entries[len(expected.prefix) : middle_end]
        )
    )


def _args_as_base(
    cls: type, args: tuple[object, ...], base: type
) -> tuple[object, ...] | None:
    """The type arguments ``cls[*args]`` gives to its base class ``base``.

    ``None`` if they are unknown: ``cls`` is unparameterised, or the base chain
    does not lead to a parameterised ``base``.
    """
    if cls is base:
        return args or None
    params, orig_bases = _generic_bases(cls)
    mapping = dict(zip(params, args, strict=False)) if len(params) == len(args) else {}
    for orig_base in orig_bases:
        base_cls = get_origin(orig_base)
        if not _is_class(base_cls):
            continue
        try:
            if not issubclass(base_cls, base):
                continue
        except TypeError:
            continue
        base_args = tuple(_substitute(a, mapping) for a in get_args(orig_base))
        found = _args_as_base(base_cls, base_args, base)
        if found is not None:
            return found
    return None


def _generic_bases(cls: type) -> GenericBases:
    """The type parameters and parameterised bases of ``cls``.

    User classes declare them in ``__orig_bases__``. Stdlib classes have none,
    so typeshed is asked. Otherwise the plain ``__bases__`` are followed.
    """
    orig_bases: tuple[object, ...] | None = vars(cls).get("__orig_bases__")
    if orig_bases is not None:
        params: tuple[object, ...] = getattr(cls, "__parameters__", ())
        return params, orig_bases
    from_typeshed = typeshed_generic_bases(cls)
    if from_typeshed is not None:
        return from_typeshed
    return (), cls.__bases__


def _substitute(tp: object, mapping: Mapping[object, object]) -> object:
    """Replace the type variables in ``tp`` by their values in ``mapping``."""
    if not mapping:
        return tp
    if isinstance(tp, TypeVar):
        return mapping.get(tp, tp)
    params: tuple[object, ...] = getattr(tp, "__parameters__", ())
    if not params:
        return tp
    try:
        return tp[tuple(mapping.get(p, p) for p in params)]  # type: ignore[index]
    except TypeError:
        return tp


def _find_param_tuple_from_class(
    cls: type, target_type: type
) -> tuple[Any, ...] | None:
    """
    Return the tuple of type arguments used to specialize targetType in cls's bases.
    e.g. for class Child(Parent[int, str]): return (int, str).
    If not found or not specialized, return None.
    """
    # Check if cls itself is a generic alias (e.g., Node[int, str])
    origin = get_origin(cls)
    if origin is target_type:
        return get_args(cls)

    # Look through MRO to find where targetType appears with concrete params
    for base in getattr(cls, "__orig_bases__", ()):
        origin = get_origin(base)
        if origin is target_type:
            return get_args(base)

    # Fallback: sometimes __orig_bases__ is not present; try annotations of bases
    # Only use getmro if cls is an actual class (not a generic alias)
    if isinstance(cls, type):
        for base in inspect.getmro(cls):
            if base is target_type:
                # Not specialized at this level
                return None
            # If this mro entry is itself a typing alias of targetType[...]
            origin = get_origin(base)
            if origin is target_type:
                return get_args(base)

    return None


def node_upstream_from_class(cls: type):
    """
    Determine the upstream type parameters (UpstreamT) used in the Node specialization for cls.
    Returns UpstreamT if known, else None.
    """
    from realtime_pipeline import Node

    param_tuple = _find_param_tuple_from_class(cls, Node)
    if param_tuple is None:
        return None
    # Node[*UpstreamT, DownstreamT] => Total parameters - 1 (last one is DownstreamT)
    return param_tuple[:-1]


def node_upstream_from_instance(obj: object):
    """
    Try to read obj.__orig_class__ to get the concrete type args used for this instance.
    Returns UpstreamT if known, else None.
    """
    from realtime_pipeline import Node

    orig = getattr(obj, "__orig_class__", None)
    if orig is None:
        # maybe try from the class
        return node_upstream_from_class(obj.__class__)

    origin = get_origin(orig)
    if origin is not Node:
        # If obj is a subclass instance, obj.__orig_class__ might be SubClass[...] instead of Node[...]
        # Look up the MRO to find the concrete specialization of Node[...]
        return node_upstream_from_class(obj.__class__)

    args = get_args(orig)
    if not args:
        return None
    # Node[*UpstreamT, DownstreamT] => Total parameters - 1 (last one is DownstreamT)
    return args[:-1]


def node_downstream_from_class(cls: type):
    """
    Determine the downstream type parameter (DownstreamT) used in the Node specialization for cls.
    Returns DownstreamT if known, else None.
    """
    from realtime_pipeline import Node

    param_tuple = _find_param_tuple_from_class(cls, Node)
    if param_tuple is None:
        return None
    # Node[*UpstreamT, DownstreamT] => Last parameter is DownstreamT
    return param_tuple[-1]


def node_downstream_from_instance(obj: object):
    """
    Try to read obj.__orig_class__ to get the concrete type args used for this instance.
    Returns DownstreamT if known, else None.
    """
    from realtime_pipeline import Node

    orig = getattr(obj, "__orig_class__", None)
    if orig is None:
        # maybe try from the class
        return node_downstream_from_class(obj.__class__)

    origin = get_origin(orig)
    if origin is not Node:
        # If obj is a subclass instance, obj.__orig_class__ might be SubClass[...] instead of Node[...]
        # Look up the MRO to find the concrete specialization of Node[...]
        return node_downstream_from_class(obj.__class__)

    args = get_args(orig)
    if not args:
        return None
    # Node[*UpstreamT, DownstreamT] => Last parameter is DownstreamT
    return args[-1]
