import inspect
import threading
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from types import FunctionType, GenericAlias, NoneType, UnionType
from typing import (
    Annotated,
    Any,
    Concatenate,
    Literal,
    NewType,
    ParamSpec,
    Self,
    TypeGuard,
    TypeVar,
    Union,
    Unpack,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

from typing_extensions import get_protocol_members

from .ndarray_types import ndarray_parts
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
    - Numeric promotion as in PEP 484: ``int`` (``bool`` included) is accepted
      as ``float`` and ``int`` or ``float`` as ``complex``, also nested, except
      under an invariant type parameter (``list[int]`` → ``list[float]`` is
      rejected, ``Sequence[int]`` → ``Sequence[float]`` accepted) and in an
      ndarray dtype.
    - Classes: subclasses are accepted (``bool`` → ``int``). Type parameters are
      followed up the upstream's base chain through ``__orig_bases__``, and for
      stdlib classes through typeshed (``list[int]`` → ``Sequence[int]``); when
      the chain does not reveal them, only the classes are compared.
    - Callables: parameters are contravariant and the return type covariant.
      An upstream ``...`` parameter list is accepted only by a downstream
      ``...``, which accepts any parameters. ``ParamSpec`` and ``Concatenate``
      count as ``...``.
    - Tuples, PEP 646 unpacked tuples included: every length the upstream may
      have must be accepted, so fixed items compare positionally and
      ``tuple[int, int]`` → ``tuple[int, ...]`` but not the reverse. Against
      ``Sequence`` a tuple is the union of its items. Tuple subclasses and
      ``NamedTuple`` compare like the ``tuple[...]`` they are built on.
    - ``Annotated[X, ...]`` is ``X``. A ``Literal`` upstream is accepted as the
      types of its values (``Literal["a"]`` → ``str``), but only a ``Literal``
      with the same values accepts it as a downstream. A ``NewType`` upstream is
      accepted as its supertype, while a ``NewType`` downstream accepts only
      itself.
    - Protocols are compared structurally: the upstream needs every member,
      with compatible types where both sides declare them (attributes, and
      methods taking positional parameters). Explicit subclasses compare as
      classes.
    """
    return _compatible(actual_type, expected_type, upstream_is_sub=True, promote=True)


def _compatible(sub: object, sup: object, upstream_is_sub: bool, promote: bool) -> bool:
    """Whether ``sub`` is a subtype of ``sup``, with the upstream on the side given.

    The direction flips inside a ``Callable``'s parameters, but the wildcard
    rules belong to a side, not a direction: the downstream's ``Any`` and
    ``TypeVar`` are wildcards and the upstream's ``Any`` is strict wherever
    they are nested.
    """
    sub = _normalize(sub)
    sup = _normalize(sup)
    if sub == sup:
        return True
    upstream, downstream = (sub, sup) if upstream_is_sub else (sup, sub)

    if downstream is Any:
        return True
    if sup is object:
        return True
    if isinstance(downstream, TypeVar):
        bound = _type_var_bound(downstream)
        if bound is None:
            return True
        sub, sup = (sub, bound) if upstream_is_sub else (bound, sup)
        return _compatible(sub, sup, upstream_is_sub, promote)
    if upstream is Any:
        # Accepted only where the downstream accepts anything, which a union does
        # through a wildcard member such as the `Any` in `int | Any`.
        if not _is_union_origin(get_origin(downstream)):
            return False
        return any(
            _compatible(
                *((sub, member) if upstream_is_sub else (member, sup)),
                upstream_is_sub,
                promote,
            )
            for member in get_args(downstream)
        )
    if isinstance(upstream, TypeVar):
        return True

    sub_origin = get_origin(sub)
    sup_origin = get_origin(sup)
    if _is_union_origin(sub_origin):
        return all(_compatible(m, sup, upstream_is_sub, promote) for m in get_args(sub))
    if sub_origin is Literal and len(get_args(sub)) > 1:
        # `Literal["a", "b"]` is `Literal["a"] | Literal["b"]`.
        return all(
            _compatible(Literal[value], sup, upstream_is_sub, promote)
            for value in get_args(sub)
        )
    if _is_union_origin(sup_origin):
        return any(_compatible(sub, m, upstream_is_sub, promote) for m in get_args(sup))
    if sub_origin is Literal:
        value: object = get_args(sub)[0]
        if sup_origin is Literal:
            return any(
                type(value) is type(other) and value == other
                for other in get_args(sup)
            )
        return _compatible(type(value), sup, upstream_is_sub, promote)
    if sup_origin is Literal:
        return False
    if isinstance(sub, NewType):
        return _compatible(sub.__supertype__, sup, upstream_is_sub, promote)
    if isinstance(sup, NewType):
        return False
    ndarray_result = _ndarray_compatible(sub, sup, upstream_is_sub, promote)
    if ndarray_result is not None:
        return ndarray_result
    if sub_origin is tuple:
        return _tuple_compatible(sub, sup, upstream_is_sub, promote)
    sub_as_tuple = _tuple_subclass_as_tuple(sub, sup)
    if sub_as_tuple is not None:
        return _tuple_compatible(sub_as_tuple, sup, upstream_is_sub, promote)

    protocol_result = _protocol_compatible(sub, sup, upstream_is_sub, promote)
    if protocol_result is not None:
        return protocol_result

    if promote and _promotes(sub, sup):
        return True

    sub_cls = sub if sub_origin is None else sub_origin
    sup_cls = sup if sup_origin is None else sup_origin
    if not (_is_class(sub_cls) and _is_class(sup_cls)):
        return False
    if not _issubclass(sub_cls, sup_cls):
        return False

    sup_args = get_args(sup)
    if not sup_args:
        return True
    sub_args = _args_as_base(sub_cls, get_args(sub), sup_cls)
    if sub_args is None:
        return True
    if sup_origin is Callable:
        return _callable_args_compatible(sub_args, sup_args, upstream_is_sub, promote)
    return _class_args_compatible(sub_args, sup_args, sup_cls, upstream_is_sub, promote)


def _protocol_compatible(
    sub: object, sup: object, upstream_is_sub: bool, promote: bool
) -> bool | None:
    """Compare ``sub`` with the protocol ``sup`` structurally, as pyright does.

    ``sub`` must have every member of ``sup``, and where both declare a
    member's type (an attribute's annotation, a method's positional parameters
    and return type) those types must be compatible. ``None`` if ``sup`` is not a
    protocol, or ``sub`` subclasses it explicitly and is compared as a class.
    A comparison that comes back to itself, as with a protocol whose method
    returns the protocol, is assumed to hold.
    """
    sup_cls = _class_of(sup)
    if not (_is_class(sup_cls) and getattr(sup_cls, "_is_protocol", False)):
        return None
    sub_cls = _class_of(sub)
    if not _is_class(sub_cls) or sup_cls in sub_cls.__mro__:
        return None
    with _assuming((sub, sup, upstream_is_sub)) as assumed:
        if assumed:
            return True
        sub_types = _MemberTypes(sub, self_type=sub)
        sup_types = _MemberTypes(sup, self_type=sub)
        for name in sorted(get_protocol_members(sup_cls)):
            if not sub_types.has(name):
                return False
            sub_type, sup_type = sub_types.get(name), sup_types.get(name)
            if sub_type is None or sup_type is None:
                continue
            if not _compatible(sub_type, sup_type, upstream_is_sub, promote):
                return False
        return True


def _class_of(tp: object) -> object:
    origin = get_origin(tp)
    return tp if origin is None else origin


_in_progress = threading.local()


@contextmanager
def _assuming(comparison: tuple[object, ...]) -> Generator[bool]:
    """Records ``comparison`` as in progress; yields whether it already was."""
    pending: set[tuple[object, ...]] = _in_progress.__dict__.setdefault("pending", set())
    try:
        seen = comparison in pending
    except TypeError:  # An unhashable type: not recorded, so not assumed either.
        yield False
        return
    if seen:
        yield True
        return
    pending.add(comparison)
    try:
        yield False
    finally:
        pending.discard(comparison)


class _MemberTypes:
    """The declared types of the members of a class, a protocol or a callable type.

    The type parameters of a parameterised generic are replaced by its
    arguments, and ``Self`` by ``self_type``.
    """

    def __init__(self, tp: object, self_type: object) -> None:
        self._tp = tp
        self._cls = cast("type", _class_of(tp))
        params: tuple[object, ...] = getattr(self._cls, "__parameters__", ())
        args = get_args(tp)
        self._mapping: dict[object, object] = (
            dict(zip(params, args, strict=True)) if len(params) == len(args) else {}
        )
        self._mapping[Self] = self_type

    def has(self, name: str) -> bool:
        if hasattr(self._cls, name):
            return True
        return any(name in _annotations(cls) for cls in self._cls.__mro__)

    def get(self, name: str) -> object | None:
        """The member's type, a ``Callable`` for a method; ``None`` if unknown."""
        if name == "__call__" and _class_of(self._tp) is Callable:
            return self._tp  # A callable type is its own `__call__`.
        member = inspect.getattr_static(self._cls, name, None)
        if isinstance(member, property):
            member = member.fget
            hints = _type_hints(member)
            return None if hints is None else self._resolve(hints.get("return"))
        if isinstance(member, staticmethod | classmethod):
            func: object = cast("Any", member).__func__
            if not isinstance(func, FunctionType):
                return None
            return self._method_type(func, bound=isinstance(member, classmethod))
        if isinstance(member, FunctionType):
            return self._method_type(member, bound=True)
        for cls in self._cls.__mro__:
            if name in _annotations(cls):
                hints = _type_hints(cls)
                return None if hints is None else self._resolve(hints.get(name))
        return None

    def _method_type(self, func: FunctionType, bound: bool) -> object | None:
        """``Callable[[params], return]`` of ``func``, without ``self`` if ``bound``.

        ``None`` unless every parameter is positional and every type is declared.
        """
        hints = _type_hints(func)
        if hints is None or "return" not in hints:
            return None
        params = list(inspect.signature(func).parameters.values())[int(bound) :]
        positional = (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        )
        if any(p.kind not in positional or p.name not in hints for p in params):
            return None
        param_types = [self._resolve(hints[p.name]) for p in params]
        return cast("Any", Callable)[param_types, self._resolve(hints["return"])]

    def _resolve(self, tp: object) -> object | None:
        if tp is None:
            return None
        if tp is Self:
            return self._mapping[Self]
        return _substitute(tp, self._mapping)


def _annotations(cls: type) -> Mapping[str, object]:
    try:
        return inspect.get_annotations(cls)
    except Exception:  # noqa: BLE001 - unresolvable annotations still name members
        return {name: None for name in getattr(cls, "__annotations__", {})}


def _type_hints(obj: object) -> dict[str, object] | None:
    try:
        return get_type_hints(obj)
    except Exception:  # noqa: BLE001 - unresolvable annotations are unknown
        return None


_PROMOTIONS: dict[type, tuple[type, ...]] = {float: (int,), complex: (int, float)}


def _promotes(sub: object, sup: object) -> bool:
    """Whether PEP 484 numeric promotion lets ``sub`` stand for the class ``sup``.

    ``int`` (``bool`` included) is accepted as ``float``, and ``int`` or
    ``float`` as ``complex``, like pyright does.
    """
    if not _is_class(sub) or not isinstance(sup, type):
        return False
    return issubclass(sub, _PROMOTIONS.get(sup, ()))


def _normalize(tp: object) -> object:
    """`None` as `NoneType`, and `Annotated[X, ...]` as `X`."""
    while get_origin(tp) is Annotated:
        tp = cast("Any", tp).__origin__
    return NoneType if tp is None else tp


def _issubclass(cls: type, base: type) -> bool:
    """`issubclass`, but by the MRO where it raises, as for a non-runtime protocol."""
    try:
        return issubclass(cls, base)
    except TypeError:
        return base in getattr(cls, "__mro__", ())


def _type_var_bound(type_var: TypeVar) -> object | None:
    """What a downstream ``TypeVar`` stands for: its constraints as a union, or its bound.

    ``None`` if it is unbound, a wildcard.
    """
    if type_var.__constraints__:
        return Union[type_var.__constraints__]  # noqa: UP007
    return type_var.__bound__


_UNKNOWN_SCALAR = TypeVar("_UNKNOWN_SCALAR")


def _ndarray_compatible(
    sub: object, sup: object, upstream_is_sub: bool, promote: bool
) -> bool | None:
    """Compare two numpy ndarray types by class and dtype, ignoring the shape.

    ``None`` if either is not an ndarray type. An undeclared dtype counts as an
    unbound ``TypeVar``: a wildcard downstream, unchecked upstream.
    """
    sup_parts = ndarray_parts(sup)
    if sup_parts is None:
        return None
    sub_parts = ndarray_parts(sub)
    if sub_parts is None:
        return None
    (sub_cls, sub_scalar), (sup_cls, sup_scalar) = sub_parts, sup_parts
    if not issubclass(sub_cls, sup_cls):
        return False
    return _compatible(
        _UNKNOWN_SCALAR if sub_scalar is None else sub_scalar,
        _UNKNOWN_SCALAR if sup_scalar is None else sup_scalar,
        upstream_is_sub,
        promote=False,
    )


def _args_compatible(
    sub_args: tuple[object, ...],
    sup_args: tuple[object, ...],
    upstream_is_sub: bool,
    promote: bool,
) -> bool:
    if len(sub_args) != len(sup_args):
        return False
    return all(
        _compatible(sub, sup, upstream_is_sub, promote)
        for sub, sup in zip(sub_args, sup_args, strict=True)
    )


def _class_args_compatible(
    sub_args: tuple[object, ...],
    sup_args: tuple[object, ...],
    sup_cls: type,
    upstream_is_sub: bool,
    promote: bool,
) -> bool:
    """Compare the type arguments of two classes, as those of ``sup_cls``.

    Numeric promotion stays on only for the covariant parameters of
    ``sup_cls``: ``Sequence[int]`` → ``Sequence[float]`` but not
    ``list[int]`` → ``list[float]``, as a ``list[float]`` may be given floats.
    """
    if len(sub_args) != len(sup_args):
        return False
    covariant = _covariant_params(sup_cls)
    return all(
        _compatible(
            sub, sup, upstream_is_sub, promote and i < len(covariant) and covariant[i]
        )
        for i, (sub, sup) in enumerate(zip(sub_args, sup_args, strict=True))
    )


def _covariant_params(cls: type) -> tuple[bool, ...]:
    """Which type parameters of ``cls`` are declared covariant."""
    params, _ = _generic_bases(cls)
    return tuple(isinstance(p, TypeVar) and p.__covariant__ for p in params)


def _callable_args_compatible(
    sub_args: tuple[object, ...],
    sup_args: tuple[object, ...],
    upstream_is_sub: bool,
    promote: bool,
) -> bool:
    """Compare the ``(params, return)`` arguments of two ``Callable`` types.

    The return type is covariant and the parameters contravariant: whoever
    calls the ``sup`` callable passes its parameter types, so each of them must
    be accepted by the ``sub`` callable's parameter at the same position.

    A ``...`` parameter list is a wildcard on the downstream side, which then
    accepts any parameters, and strict on the upstream side, accepted only by
    another ``...``. ``ParamSpec`` and ``Concatenate`` are treated as ``...``.
    """
    (sub_params, sub_return), (sup_params, sup_return) = sub_args, sup_args
    if not _compatible(sub_return, sup_return, upstream_is_sub, promote):
        return False
    upstream_params, downstream_params = (
        (sub_params, sup_params) if upstream_is_sub else (sup_params, sub_params)
    )
    if _is_gradual_params(downstream_params):
        return True
    if _is_gradual_params(upstream_params):
        return False
    if not isinstance(sub_params, list) or not isinstance(sup_params, list):
        return False
    sub_list = cast("list[object]", sub_params)
    sup_list = cast("list[object]", sup_params)
    if len(sub_list) != len(sup_list):
        return False
    return all(
        _compatible(sup_param, sub_param, not upstream_is_sub, promote)
        for sub_param, sup_param in zip(sub_list, sup_list, strict=True)
    )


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
        inner: object = get_args(arg)[0]
        return inner
    if getattr(arg, "__unpacked__", False):
        # ``*tuple[...]`` is the tuple alias itself with ``__unpacked__`` set.
        return GenericAlias(tuple, get_args(arg))
    return None


def _tuple_compatible(
    sub: object, sup: object, upstream_is_sub: bool, promote: bool
) -> bool:
    """Compare a parameterised tuple ``sub`` with ``sup``.

    Against another tuple, every length ``sub`` may have must be accepted by
    ``sup``. A fixed-length ``sub`` needs at least as many items as ``sup`` has
    fixed items; the leading fixed items of ``sup`` are matched from the start,
    its trailing ones from the end, and the rest must fit its unbounded part
    (or be nothing if it has none). This is stricter than pyright, which lets
    ``tuple[int, *tuple[str, ...]]`` into ``tuple[*tuple[int | str, ...], str]``
    although ``(1,)`` does not end in a ``str``. Against any other class, such
    as ``Sequence``, the tuple counts as the union of its item types.
    """
    sub_shape = _tuple_shape(sub)
    if get_origin(sup) is not tuple:
        if not _compatible(tuple, sup, upstream_is_sub, promote):
            return False
        sup_args = get_args(sup)
        if not sup_args:
            return True
        sup_cls = get_origin(sup)
        if not _is_class(sup_cls):
            return False
        for item in sub_shape.entries:
            item_args = _args_as_base(tuple, (item,), sup_cls)
            if item_args is not None and not _class_args_compatible(
                item_args, sup_args, sup_cls, upstream_is_sub, promote
            ):
                return False
        return True

    sup_shape = _tuple_shape(sup)
    if sub_shape.unbounded is None:
        return _fixed_items_compatible(
            sub_shape.prefix, sup_shape, upstream_is_sub, promote
        )
    if sup_shape.unbounded is None:
        return False
    # Each extra repetition of the unbounded part only adds an item that falls
    # into the unbounded part of ``sup``, so the lengths up to the point where
    # one repetition is left between the fixed items of ``sup`` cover them all.
    return all(
        _fixed_items_compatible(
            sub_shape.prefix + sub_shape.unbounded * repeat + sub_shape.suffix,
            sup_shape,
            upstream_is_sub,
            promote,
        )
        for repeat in range(sup_shape.fixed_count + 2)
    )


def _fixed_items_compatible(
    items: tuple[object, ...], sup: _TupleShape, upstream_is_sub: bool, promote: bool
) -> bool:
    """Whether a tuple of exactly ``items`` fits the tuple shape ``sup``."""
    if sup.unbounded is None:
        return _args_compatible(items, sup.prefix, upstream_is_sub, promote)
    if len(items) < sup.fixed_count:
        return False
    middle_end = len(items) - len(sup.suffix)
    return (
        _args_compatible(items[: len(sup.prefix)], sup.prefix, upstream_is_sub, promote)
        and _args_compatible(items[middle_end:], sup.suffix, upstream_is_sub, promote)
        and all(
            _compatible(item, sup.unbounded[0], upstream_is_sub, promote)
            for item in items[len(sup.prefix) : middle_end]
        )
    )


def _tuple_subclass_as_tuple(sub: object, sup: object) -> object | None:
    """The ``tuple[...]`` that a tuple subclass ``sub`` is, when comparing it with ``sup``.

    Only when ``sup`` is ``tuple`` or one of its bases, such as ``Sequence``;
    another tuple subclass is compared as a class. A ``NamedTuple`` has its
    field types, any other subclass the arguments of its ``tuple`` base.
    ``None`` if ``sub`` is not a tuple subclass or its items are unknown.
    """
    sub_origin = get_origin(sub)
    sub_cls = sub if sub_origin is None else sub_origin
    sup_origin = get_origin(sup)
    sup_cls = sup if sup_origin is None else sup_origin
    if not (_is_class(sub_cls) and _is_class(sup_cls)):
        return None
    try:
        if (
            sub_cls is tuple
            or not issubclass(sub_cls, tuple)
            or not issubclass(tuple, sup_cls)
        ):
            return None
    except TypeError:
        return None
    # Undo the narrowing to ``type[tuple[Unknown, ...]]`` by ``issubclass``.
    sub_cls = cast("type", sub_cls)
    sub_args = get_args(sub)
    fields: object = getattr(sub_cls, "_fields", None)
    if isinstance(fields, tuple):
        try:
            hints = get_type_hints(sub_cls)
        except Exception:  # noqa: BLE001  # unresolvable annotations are unknown
            hints = {}
        params: tuple[object, ...] = getattr(sub_cls, "__parameters__", ())
        mapping = (
            dict(zip(params, sub_args, strict=True))
            if len(params) == len(sub_args)
            else {}
        )
        items = tuple(
            _substitute(hints.get(field, _UNKNOWN), mapping)
            for field in cast("tuple[str, ...]", fields)
        )
    else:
        found = _args_as_base(sub_cls, sub_args, tuple)
        if found is None:
            return None
        items = found
    return GenericAlias(tuple, items)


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
        base_cls = orig_base if _is_class(orig_base) else get_origin(orig_base)
        if not _is_class(base_cls):
            continue
        if not _issubclass(base_cls, base):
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
