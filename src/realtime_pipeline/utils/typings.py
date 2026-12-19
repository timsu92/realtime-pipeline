import ast
import functools
import inspect
import sys
import textwrap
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
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

from typing_extensions import get_protocol_members

from .ndarray_types import ndarray_parts
from .typeshed_bases import GenericBases, typeshed_generic_bases
from .unpacked_tuples import TupleShape, tuple_shape


def _is_union_origin(origin: object) -> bool:
    """Whether `origin` (from `get_origin`) denotes a union type.

    `Optional[X]` / `Union[X, Y]` report `typing.Union` while `X | Y`
    reports `types.UnionType` on Python 3.11-3.13 (they are unified in 3.14).
    """
    return origin is Union or origin is UnionType


def _is_class(obj: object) -> TypeGuard[type]:
    return isinstance(obj, type)


def is_type_compatible(actual_type: object, expected_type: object) -> bool:
    """Whether data declared as `actual_type` may flow where `expected_type` is expected.

    Subtype rules are applied recursively at every nesting level, every type
    parameter being treated as covariant except a `Callable`'s parameters:

    - Downstream wildcards accept anything: `Any`, `object` and an unbound
      `TypeVar`. A bare class such as `list` accepts every parameterisation
      of itself and its subclasses, and `dict[str, Any]` checks only the keys.
    - An upstream that explicitly declares `Any` is accepted only by a
      downstream that accepts anything at that position.
    - An upstream `TypeVar` says nothing about the data, so it is not checked.
    - Unions: every member of an upstream union must be accepted by the
      downstream, and a downstream union accepts what any of its members accepts.
    - Numeric promotion as in PEP 484: `int` (`bool` included) is accepted
      as `float` and `int` or `float` as `complex`. It is accepted wherever a
      subclass is, nested and under invariant type parameters included
      (`list[int]` → `list[float]`, like `list[bool]` → `list[int]`), except
      in an ndarray dtype.
    - Classes: subclasses are accepted (`bool` → `int`). Type parameters are
      followed up the upstream's base chain through `__orig_bases__`, and for
      stdlib classes through typeshed (`list[int]` → `Sequence[int]`); when
      the chain does not reveal them, only the classes are compared.
    - Callables: parameters are contravariant and the return type covariant.
      An upstream `...` parameter list is accepted only by a downstream
      `...`, which accepts any parameters. `ParamSpec` and `Concatenate`
      count as `...`.
    - Tuples, PEP 646 unpacked tuples included: every length the upstream may
      have must be accepted, so fixed items compare positionally and
      `tuple[int, int]` → `tuple[int, ...]` but not the reverse. Against
      `Sequence` a tuple is the union of its items. Tuple subclasses and
      `NamedTuple` compare like the `tuple[...]` they are built on.
    - `Annotated[X, ...]` is `X`. A `Literal` upstream is accepted as the
      types of its values (`Literal["a"]` → `str`), but only a `Literal`
      with the same values accepts it as a downstream. A `NewType` upstream is
      accepted as its supertype, while a `NewType` downstream accepts only
      itself.
    - Protocols are compared structurally: the upstream needs every member,
      with compatible types where both sides declare them. Attributes count
      whether declared in the class body or assigned to `self` in a method,
      methods are matched parameter by parameter, by position and by keyword,
      and members inherited from a parameterised base such as `Reader[int]`
      have its arguments. Explicit subclasses compare as classes.
    """
    return _compatible(actual_type, expected_type, upstream_is_sub=True, promote=True)


def _compatible(sub: object, sup: object, upstream_is_sub: bool, promote: bool) -> bool:
    """Whether `sub` is a subtype of `sup`, with the upstream on the side given.

    The direction flips inside a `Callable`'s parameters, but the wildcard
    rules belong to a side, not a direction: the downstream's `Any` and
    `TypeVar` are wildcards and the upstream's `Any` is strict wherever
    they are nested. `promote` allows numeric promotion; it is off only in an
    ndarray dtype.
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
            _compatible(sub, member, upstream_is_sub, promote)
            if upstream_is_sub
            else _compatible(member, sup, upstream_is_sub, promote)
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
                type(value) is type(other) and value == other for other in get_args(sup)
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
    return _args_compatible(sub_args, sup_args, upstream_is_sub, promote)


def _protocol_compatible(
    sub: object, sup: object, upstream_is_sub: bool, promote: bool
) -> bool | None:
    """Compare `sub` with the protocol `sup` structurally, as pyright does.

    `sub` must have every member of `sup`, and where both declare a
    member's type (an attribute's annotation, a method's signature) those
    types must be compatible. `None` if `sup` is not a
    protocol, or `sub` subclasses it explicitly and is compared as a class.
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
            if not _member_compatible(sub_type, sup_type, upstream_is_sub, promote):
                return False
        return True


def _class_of(tp: object) -> object:
    origin = get_origin(tp)
    return tp if origin is None else origin


_in_progress = threading.local()


@contextmanager
def _assuming(comparison: tuple[object, ...]) -> Generator[bool]:
    """Records `comparison` as in progress; yields whether it already was."""
    pending: set[tuple[object, ...]] = _in_progress.__dict__.setdefault(
        "pending", set()
    )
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

    A member declared in a generic base has the base's type parameters replaced
    by the arguments the class gives it (`class IntReader(Reader[int])` reads
    as `Reader[int]`), and `Self` is replaced by `self_type`.
    """

    def __init__(self, tp: object, self_type: object) -> None:
        self._tp = tp
        self._cls = cast("type", _class_of(tp))
        self._args = get_args(tp)
        self._self_type = self_type

    def has(self, name: str) -> bool:
        return hasattr(self._cls, name) or self._owner(name) is not None

    def get(self, name: str) -> object | None:
        """The member's type, a `_Signature` for a method; `None` if unknown."""
        if name == "__call__" and _class_of(self._tp) is Callable:
            return self._tp  # A callable type is its own `__call__`.
        owner = self._owner(name)
        if owner is None:
            return None
        mapping = self._mapping(owner)
        member: object = vars(owner).get(name)
        if isinstance(member, property):
            hints = _type_hints(member.fget)
            return None if hints is None else _resolve(hints.get("return"), mapping)
        if isinstance(member, staticmethod | classmethod):
            func: object = cast("Any", member).__func__
            if not isinstance(func, FunctionType):
                return None
            return _Signature.of(func, isinstance(member, classmethod), mapping)
        if isinstance(member, FunctionType):
            return _Signature.of(member, bound=True, mapping=mapping)
        if name in _annotations(owner):
            hints = _type_hints(owner)
            return None if hints is None else _resolve(hints.get(name), mapping)
        return _resolve(_assigned_attributes(owner).get(name), mapping)

    def _owner(self, name: str) -> type | None:
        """The first class in the MRO that declares `name`."""
        for cls in self._cls.__mro__:
            if (
                name in vars(cls)
                or name in _annotations(cls)
                or name in _assigned_attributes(cls)
            ):
                return cls
        return None

    def _mapping(self, owner: type) -> dict[object, object]:
        """The values of the type parameters of `owner`, a base of the class."""
        params: tuple[object, ...] = getattr(owner, "__parameters__", ())
        args = _args_as_base(self._cls, self._args, owner) if params else None
        mapping: dict[object, object] = (
            dict(zip(params, args, strict=True))
            if args is not None and len(args) == len(params)
            else {}
        )
        mapping[Self] = self._self_type
        return mapping


def _resolve(tp: object, mapping: Mapping[object, object]) -> object | None:
    if tp is None:
        return None
    if tp is Self:
        return mapping[Self]
    return _substitute(tp, mapping)


_POSITIONAL = (
    inspect.Parameter.POSITIONAL_ONLY,
    inspect.Parameter.POSITIONAL_OR_KEYWORD,
)
_KEYWORD = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
_VARIADIC = (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)


@dataclass(frozen=True)
class _Param:
    """A parameter of a `_Signature`, of the declared type or `_UNCHECKED`."""

    name: str
    kind: inspect._ParameterKind  # pyright: ignore[reportPrivateUsage]
    type: object
    has_default: bool
    """Whether it may be left out, always true for `*args` and `**kwargs`."""


@dataclass(frozen=True)
class _Signature:
    """The parameters and return type of a method, compared as pyright does."""

    params: tuple[_Param, ...] | None
    """`None` for any parameters, as with `Callable[..., R]`."""
    returns: object

    @staticmethod
    def of(
        func: FunctionType, bound: bool, mapping: Mapping[object, object]
    ) -> "_Signature | None":
        """The signature of `func`, without its first parameter if `bound`.

        Undeclared types are `_UNCHECKED`; `None` if the signature cannot be read.
        """
        try:
            params = list(inspect.signature(func).parameters.values())
        except (TypeError, ValueError):
            return None
        hints = _type_hints(func) or {}
        if bound and params and params[0].kind in _POSITIONAL:
            params = params[1:]

        def declared(name: str) -> object:
            resolved = _resolve(hints.get(name), mapping)
            return _UNCHECKED if resolved is None else resolved

        return _Signature(
            tuple(
                _Param(
                    p.name,
                    p.kind,
                    declared(p.name),
                    p.default is not p.empty or p.kind in _VARIADIC,
                )
                for p in params
            ),
            declared("return"),
        )

    @staticmethod
    def of_type(tp: object) -> "_Signature | None":
        """The signature of a `Callable` type or a callback protocol, else `None`."""
        if get_origin(tp) is Callable:
            params, returns = get_args(tp)
            if _is_gradual_params(params) or not isinstance(params, list):
                return _Signature(None, returns)
            return _Signature(
                tuple(
                    _Param("", inspect.Parameter.POSITIONAL_ONLY, param, False)
                    for param in cast("list[object]", params)
                ),
                returns,
            )
        cls = _class_of(tp)
        if _is_class(cls) and getattr(cls, "_is_protocol", False):
            call = _MemberTypes(tp, self_type=tp).get("__call__")
            if isinstance(call, _Signature):
                return call
        return None

    def as_callable(self) -> object:
        """The `Callable` type that comes closest, for comparing with other types."""
        if self.params is None or any(
            p.kind is inspect.Parameter.KEYWORD_ONLY and not p.has_default
            for p in self.params
        ):
            return cast("Any", Callable)[..., self.returns]
        positional = [p.type for p in self.params if p.kind in _POSITIONAL]
        return cast("Any", Callable)[positional, self.returns]


def _member_compatible(
    sub: object, sup: object, upstream_is_sub: bool, promote: bool
) -> bool:
    """Compare the types of a member, either of which may be a method's signature."""
    if not isinstance(sub, _Signature) and not isinstance(sup, _Signature):
        return _compatible(sub, sup, upstream_is_sub, promote)
    sub_sig = sub if isinstance(sub, _Signature) else _Signature.of_type(sub)
    sup_sig = sup if isinstance(sup, _Signature) else _Signature.of_type(sup)
    if sub_sig is None or sup_sig is None:
        return _compatible(
            sub.as_callable() if isinstance(sub, _Signature) else sub,
            sup.as_callable() if isinstance(sup, _Signature) else sup,
            upstream_is_sub,
            promote,
        )
    return _signatures_compatible(sub_sig, sup_sig, upstream_is_sub, promote)


def _signatures_compatible(
    sub: _Signature, sup: _Signature, upstream_is_sub: bool, promote: bool
) -> bool:
    """Whether every call valid for `sup` is valid for `sub`, as pyright decides.

    Each parameter of `sup` must be received by a parameter of `sub` of a type
    that accepts it (contravariance): positionally by the parameter at the same
    position or by `*args`, and, when callers may pass it by keyword, by a
    parameter of the same name or by `**kwargs`. One that callers may leave out
    needs a default, and every other parameter of `sub` needs one too. As with
    a `Callable`, `...` parameters are a wildcard downstream only.
    """
    if not _compatible(sub.returns, sup.returns, upstream_is_sub, promote):
        return False
    upstream, downstream = (sub, sup) if upstream_is_sub else (sup, sub)
    if downstream.params is None:
        return True
    if upstream.params is None or sub.params is None or sup.params is None:
        return False

    def receives(index: int | None, given: _Param) -> bool:
        if index is None:
            return False
        param = sub_params[index]
        if index in used and param.kind not in _VARIADIC:
            return False  # Already given an argument.
        used.add(index)
        if given.has_default and not param.has_default:
            return False
        return _compatible(given.type, param.type, not upstream_is_sub, promote)

    def find(kind: inspect._ParameterKind) -> int | None:  # pyright: ignore[reportPrivateUsage]
        return next((i for i, p in enumerate(sub_params) if p.kind is kind), None)

    sub_params = sub.params
    used: set[int] = set()
    positional = [i for i, p in enumerate(sub_params) if p.kind in _POSITIONAL]
    var_positional = find(inspect.Parameter.VAR_POSITIONAL)
    var_keyword = find(inspect.Parameter.VAR_KEYWORD)

    def by_name(name: str, kinds: tuple[inspect._ParameterKind, ...]) -> int | None:  # pyright: ignore[reportPrivateUsage]
        found = next(
            (i for i, p in enumerate(sub_params) if p.name == name and p.kind in kinds),
            None,
        )
        return var_keyword if found is None else found

    sup_positional = [p for p in sup.params if p.kind in _POSITIONAL]
    for position, given in enumerate(sup_positional):
        keyword = given.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
        if position < len(positional):
            index = positional[position]
            if keyword and (
                sub_params[index].kind is not inspect.Parameter.POSITIONAL_OR_KEYWORD
                or sub_params[index].name != given.name
            ):
                return False
            if not receives(index, given):
                return False
        elif not receives(var_positional, given) or (
            keyword
            and not receives(
                by_name(given.name, (inspect.Parameter.KEYWORD_ONLY,)), given
            )
        ):
            return False
    for given in sup.params:
        if given.kind is inspect.Parameter.VAR_POSITIONAL:
            ok = receives(var_positional, given)
        elif given.kind is inspect.Parameter.VAR_KEYWORD:
            ok = receives(var_keyword, given)
        elif given.kind is inspect.Parameter.KEYWORD_ONLY:
            ok = receives(by_name(given.name, _KEYWORD), given)
        else:
            continue
        if not ok:
            return False
    return all(i in used or p.has_default for i, p in enumerate(sub_params))


@functools.lru_cache(maxsize=256)
def _assigned_attributes(cls: type) -> Mapping[str, object]:
    """The attributes the methods of `cls` assign to `self`, with their declared types.

    Read from the source, as pyright does: `self.x = ...` and `self.x: T = ...`
    in any method but a static one. The type is `None` where it is not declared or
    cannot be resolved, and nothing is found if the source is not available.
    """
    module = sys.modules.get(cls.__module__)
    if module is None or cls.__module__.partition(".")[0] in sys.stdlib_module_names:
        return {}
    try:
        tree = ast.parse(textwrap.dedent(inspect.getsource(cls)))
    except (OSError, TypeError, SyntaxError):
        return {}
    class_def = tree.body[0] if tree.body else None
    if not isinstance(class_def, ast.ClassDef):
        return {}
    annotations: dict[str, ast.expr | None] = {}
    for func in class_def.body:
        if not isinstance(func, ast.FunctionDef | ast.AsyncFunctionDef) or any(
            isinstance(d, ast.Name) and d.id == "staticmethod"
            for d in func.decorator_list
        ):
            continue
        receivers = func.args.posonlyargs + func.args.args
        if not receivers:
            continue
        for target, annotation in _assignments(func):
            if (
                isinstance(target, ast.Attribute)
                and isinstance(target.value, ast.Name)
                and target.value.id == receivers[0].arg
                and (annotation is not None or target.attr not in annotations)
            ):
                annotations[target.attr] = annotation
    namespace = vars(module)
    return {
        name: None if annotation is None else _evaluate(annotation, namespace, cls)
        for name, annotation in annotations.items()
    }


def _assignments(
    func: ast.FunctionDef | ast.AsyncFunctionDef,
) -> Generator[tuple[ast.expr, ast.expr | None]]:
    """The targets assigned in the body of `func`, with their annotations.

    Nested functions and classes are not entered.
    """
    pending: list[ast.AST] = list(func.body)
    while pending:
        node = pending.pop()
        if isinstance(node, ast.AnnAssign):
            yield node.target, node.annotation
        elif isinstance(node, ast.Assign):
            targets = list(node.targets)
            while targets:
                target = targets.pop()
                if isinstance(target, ast.Tuple | ast.List):
                    targets.extend(target.elts)
                elif isinstance(target, ast.Starred):
                    targets.append(target.value)
                else:
                    yield target, None
        pending.extend(
            child
            for child in ast.iter_child_nodes(node)
            if not isinstance(
                child,
                ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.Lambda,
            )
        )


def _evaluate(annotation: ast.expr, namespace: dict[str, Any], cls: type) -> object:
    """The type `annotation` names in the module of `cls`; `None` if unresolvable."""
    try:  # The class's own annotation, evaluated as `typing` does.
        value: object = eval(
            compile(ast.Expression(annotation), "<annotation>", "eval"),
            namespace,
            dict(vars(cls)),
        )
        if isinstance(value, str):
            value = eval(value, namespace, dict(vars(cls)))
    except Exception:  # noqa: BLE001 - unresolvable annotations are unknown
        return None
    return value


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
    """Whether PEP 484 numeric promotion lets `sub` stand for the class `sup`.

    `int` (`bool` included) is accepted as `float`, and `int` or
    `float` as `complex`, like pyright does.
    """
    if not _is_class(sub) or not isinstance(sup, type):
        return False
    return issubclass(sub, _PROMOTIONS.get(sup, ()))


def _normalize(tp: object) -> object:
    """`None` as `NoneType`, and `Annotated[X, ...]` as `X`."""
    while get_origin(tp) is Annotated:
        tp = cast("Any", tp).__origin__
    return NoneType if tp is None else tp


_UNCHECKED = TypeVar("_UNCHECKED")
"""Stands for an item type that is not declared, such as an ndarray's missing dtype.

An unbound `TypeVar`, so a wildcard on the downstream side and unchecked on the
upstream side. Not the slot module's `UNKNOWN`, which is never compared at all.
"""


def _issubclass(cls: type, base: type) -> bool:
    """`issubclass`, but by the MRO where it raises, as for a non-runtime protocol."""
    try:
        return issubclass(cls, base)
    except TypeError:
        return base in getattr(cls, "__mro__", ())


def _type_var_bound(type_var: TypeVar) -> object | None:
    """What a downstream `TypeVar` stands for: its constraints as a union, or its bound.

    `None` if it is unbound, a wildcard.
    """
    if type_var.__constraints__:
        return Union[type_var.__constraints__]  # noqa: UP007
    return type_var.__bound__


def _ndarray_compatible(
    sub: object, sup: object, upstream_is_sub: bool, promote: bool
) -> bool | None:
    """Compare two numpy ndarray types by class and dtype, ignoring the shape.

    `None` if either is not an ndarray type. An undeclared dtype counts as an
    unbound `TypeVar`: a wildcard downstream, unchecked upstream.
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
        _UNCHECKED if sub_scalar is None else sub_scalar,
        _UNCHECKED if sup_scalar is None else sup_scalar,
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


def _callable_args_compatible(
    sub_args: tuple[object, ...],
    sup_args: tuple[object, ...],
    upstream_is_sub: bool,
    promote: bool,
) -> bool:
    """Compare the `(params, return)` arguments of two `Callable` types.

    The return type is covariant and the parameters contravariant: whoever
    calls the `sup` callable passes its parameter types, so each of them must
    be accepted by the `sub` callable's parameter at the same position.

    A `...` parameter list is a wildcard on the downstream side, which then
    accepts any parameters, and strict on the upstream side, accepted only by
    another `...`. `ParamSpec` and `Concatenate` are treated as `...`.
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


def _tuple_compatible(
    sub: object, sup: object, upstream_is_sub: bool, promote: bool
) -> bool:
    """Compare a parameterised tuple `sub` with `sup`.

    Against another tuple, every length `sub` may have must be accepted by
    `sup`. A fixed-length `sub` needs at least as many items as `sup` has
    fixed items; the leading fixed items of `sup` are matched from the start,
    its trailing ones from the end, and the rest must fit its unbounded part
    (or be nothing if it has none). This is stricter than pyright, which lets
    `tuple[int, *tuple[str, ...]]` into `tuple[*tuple[int | str, ...], str]`
    although `(1,)` does not end in a `str`. Against any other class, such
    as `Sequence`, the tuple counts as the union of its item types.
    """
    sub_shape = tuple_shape(get_args(sub), unknown=_UNCHECKED)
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
            if item_args is not None and not _args_compatible(
                item_args, sup_args, upstream_is_sub, promote
            ):
                return False
        return True

    sup_shape = tuple_shape(get_args(sup), unknown=_UNCHECKED)
    if sub_shape.unbounded is None:
        return _fixed_items_compatible(
            sub_shape.prefix, sup_shape, upstream_is_sub, promote
        )
    if sup_shape.unbounded is None:
        return False
    # Each extra repetition of the unbounded part only adds an item that falls
    # into the unbounded part of `sup`, so the lengths up to the point where
    # one repetition is left between the fixed items of `sup` cover them all.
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
    items: tuple[object, ...], sup: TupleShape, upstream_is_sub: bool, promote: bool
) -> bool:
    """Whether a tuple of exactly `items` fits the tuple shape `sup`."""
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
    """The `tuple[...]` that a tuple subclass `sub` is, when comparing it with `sup`.

    Only when `sup` is `tuple` or one of its bases, such as `Sequence`;
    another tuple subclass is compared as a class. A `NamedTuple` has its
    field types, any other subclass the arguments of its `tuple` base.
    `None` if `sub` is not a tuple subclass or its items are unknown.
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
    # Undo the narrowing to `type[tuple[Unknown, ...]]` by `issubclass`.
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
            _substitute(hints.get(field, _UNCHECKED), mapping)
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
    """The type arguments `cls[*args]` gives to its base class `base`.

    `None` if they are unknown: `cls` is unparameterised, or the base chain
    does not lead to a parameterised `base`.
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
    """The type parameters and parameterised bases of `cls`.

    User classes declare them in `__orig_bases__`. Stdlib classes have none,
    so typeshed is asked. Otherwise the plain `__bases__` are followed.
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
    """Replace the type variables in `tp` by their values in `mapping`."""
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
