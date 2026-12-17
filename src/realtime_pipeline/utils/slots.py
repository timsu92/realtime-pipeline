"""A node's upstream slots, from its generic parameters or its target's signature."""

import functools
import inspect
import sys
import typing
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from types import FunctionType, GenericAlias, MethodType, NoneType
from typing import (
    Annotated,
    Any,
    Final,
    TypeVar,
    TypeVarTuple,
    Unpack,
    get_args,
    get_origin,
)

from realtime_pipeline.utils.typings import is_type_compatible


_E = TypeVar("_E")


class _Unknown:
    """Type of `UNKNOWN`."""

    def __repr__(self) -> str:
        return "UNKNOWN"


UNKNOWN: Final = _Unknown()
"""The type of a slot nothing is known about: unannotated, or not resolvable.

Unlike an explicit `Any`, it is never compared: an unknown slot accepts every
upstream, and its data is not checked at runtime.
"""


@dataclass(frozen=True)
class SlotLayout:
    """The upstream slots of a node, in the order the target receives them.

    Leading fixed slots, then at most one variadic part taking any number of
    upstreams, then trailing fixed slots. Each entry is the slot's type, with
    `None` normalised to `NoneType` and `Annotated` metadata dropped, or `UNKNOWN`.
    """

    leading: tuple[object, ...] = ()
    variadic: object | None = None
    """Element type of the variadic part; `None` if there is no variadic part."""
    trailing: tuple[object, ...] = ()

    @property
    def has_variadic(self) -> bool:
        return self.variadic is not None

    @property
    def fixed_count(self) -> int:
        """Number of fixed slots, i.e. the fewest upstreams that fill the node."""
        return len(self.leading) + len(self.trailing)

    def slot_types(self) -> tuple[object, ...]:
        """Every slot's type: leading, then the variadic element, then trailing."""
        variadic = () if self.variadic is None else (self.variadic,)
        return (*self.leading, *variadic, *self.trailing)

    def types_for(self, count: int) -> tuple[object, ...]:
        """The types of `count` upstreams assigned by count only, in order.

        Fixed slots are filled first and the variadic part takes what remains, so
        when fewer than `fixed_count` upstreams exist the trailing slots not
        reached are the missing ones.
        """
        if self.variadic is None:
            return (*self.leading, *self.trailing)[:count]
        in_variadic = max(0, count - self.fixed_count)
        assigned = (*self.leading, *(self.variadic,) * in_variadic, *self.trailing)
        return assigned[:count]

    def describe(self) -> str:
        """The slot types in order, the variadic part written as `*T...`."""
        return _describe_layout(self)

    def assign(
        self, entries: Sequence[object], fits: Callable[[object, object], bool]
    ) -> tuple["AssignedSlot", ...] | None:
        """Assigns an ordered list of upstreams to slots, or `None` if impossible.

        Each entry is an upstream's output type, `UNKNOWN`, or `HOLE` for an empty
        fixed slot. Order is kept: leading slots are filled first, then the
        variadic part takes as few entries as possible so that the remaining ones
        fill the trailing slots from the left, and every entry must fit its slot.
        `fits(entry, slot type)` is asked only when both types are known; a hole
        fits any fixed slot but never the variadic part. Trailing slots not
        reached are the missing upstreams.
        """
        leading = self.leading[: len(entries)]
        rest = entries[len(leading) :]
        if rest and self.variadic is None:
            return None
        fewest = max(0, len(rest) - len(self.trailing))
        for in_variadic in range(fewest, len(rest) + 1):
            slots = [
                *(AssignedSlot(tp, fixed=True) for tp in leading),
                *(AssignedSlot(self.variadic, fixed=False) for _ in range(in_variadic)),
                *(AssignedSlot(tp, fixed=True) for tp in self.trailing),
            ][: len(entries)]
            if all(slot.accepts(entry, fits) for entry, slot in zip(entries, slots)):
                return tuple(slots)
        return None

    def unreached(self, assigned: Sequence["AssignedSlot"]) -> tuple[object, ...]:
        """Types of the fixed slots after the ones `assigned` (from `assign`) covers.

        Fixed slots are filled in order, leading then trailing, so the assigned
        ones are a prefix of them and the rest are the unreached ones.
        """
        filled = sum(slot.fixed for slot in assigned)
        return (*self.leading, *self.trailing)[filled:]

    def place(
        self,
        entries: Sequence[_E | None],
        assigned: Sequence["AssignedSlot"],
        entry: _E,
        position: int,
        owner: object,
    ) -> list[_E | None]:
        """`entries` (`None` for a hole) with `entry` put at the list index `position`.

        The positions are `entries` followed by the fixed slots they do not reach
        (`assigned` is their assignment). A hole or an unreached slot is filled.
        Every position from the start of the variadic part to the one right after
        its end inserts into the variadic part, so with an empty variadic part the
        first trailing fixed slot inserts too, if it is filled. Raises `IndexError`
        out of range, and `ValueError` at any other filled fixed slot; `owner`
        names the node in the messages.
        """
        size = len(entries) + len(self.unreached(assigned))
        index = position + size if position < 0 else position
        if not 0 <= index < size:
            raise IndexError(
                f"Position {position} is out of range for node {owner}, "
                f"which has {size} positions"
            )
        placed = list(entries)
        if index >= len(placed):
            placed.extend([None] * (index + 1 - len(placed)))
            placed[index] = entry
        elif placed[index] is None:
            placed[index] = entry
        elif assigned[index].fixed and not self._inserts_at(index, assigned):
            raise ValueError(
                f"Position {position} of node {owner} is already taken by "
                f"{placed[index]}"
            )
        else:
            placed.insert(index, entry)
        return placed

    def _inserts_at(self, index: int, assigned: Sequence["AssignedSlot"]) -> bool:
        """Whether `index` is from the start of the variadic part to right after its end."""
        if not self.has_variadic:
            return False
        start = len(self.leading)
        return start <= index <= start + sum(not slot.fixed for slot in assigned)


class _Hole:
    """Type of `HOLE`."""

    def __repr__(self) -> str:
        return "HOLE"


HOLE: Final = _Hole()
"""An empty fixed slot among a node's upstreams, left by unsubscribing."""


@dataclass(frozen=True)
class AssignedSlot:
    """The slot an upstream feeds: its type, and whether it is a fixed slot."""

    type: object
    fixed: bool

    def accepts(self, entry: object, fits: Callable[[object, object], bool]) -> bool:
        if entry is HOLE:
            return self.fixed
        if entry is UNKNOWN or self.type is UNKNOWN:
            return True
        return fits(entry, self.type)


UNTYPED: Final = SlotLayout(variadic=UNKNOWN)
"""Layout of a node without any type information: any number of unknown slots."""


def layout_from_type_args(args: tuple[object, ...]) -> SlotLayout:
    """The layout described by the upstream part of `Node[...]`'s parameters."""
    leading: list[object] = []
    trailing: list[object] = []
    variadic: object | None = None
    for kind, tp in _flatten(args):
        if kind == "variadic":
            if variadic is not None:
                raise TypeError("Node declares more than one variadic upstream part")
            variadic = tp
        else:
            (leading if variadic is None else trailing).append(_normalize(tp))
    return SlotLayout(tuple(leading), variadic, tuple(trailing))


def _flatten(args: tuple[object, ...]) -> Iterator[tuple[str, object]]:
    """Yields `("fixed", type)` and `("variadic", element type)`, expanding unpacked tuples."""
    for arg in args:
        unpacked = _unpacked(arg)
        if unpacked is None:
            yield "fixed", arg
        elif isinstance(unpacked, TypeVarTuple):
            yield "variadic", UNKNOWN
        elif get_origin(unpacked) is tuple:
            items = get_args(unpacked)
            if len(items) == 2 and items[1] is Ellipsis:
                yield "variadic", _normalize(items[0])
            else:
                yield from _flatten(items)
        else:
            yield "variadic", UNKNOWN


def _unpacked(arg: object) -> object | None:
    """`X` if `arg` is `*X` or `Unpack[X]`, else `None`."""
    if get_origin(arg) is Unpack:
        inner: object = get_args(arg)[0]
        return inner
    if getattr(arg, "__unpacked__", False):
        # `*tuple[...]` is the plain generic alias `tuple[...]` marked as unpacked.
        return GenericAlias(tuple, get_args(arg))
    return None


def is_unpacked(arg: object) -> bool:
    return _unpacked(arg) is not None


def _normalize(tp: object) -> object:
    """`None` as `NoneType`, and `Annotated[X, ...]` as `X`."""
    while get_origin(tp) is Annotated:
        tp = typing.cast("Any", tp).__origin__
    return NoneType if tp is None else tp


def layout_from_signature(target: Callable[..., object]) -> SlotLayout | None:
    """The layout of `target`'s positional parameters.

    Each positional parameter is a fixed slot, including positional-only ones and
    those with defaults, and `*args` is the variadic part. Each annotation is
    resolved on its own; one that cannot be resolved is `UNKNOWN`. `None` if the
    signature cannot be read.
    """
    signature = _signature(target)
    if signature is None:
        return None
    namespace = _globals_of(target)
    leading: list[object] = []
    variadic: object | None = None
    for param in signature.parameters.values():
        if param.kind in (param.POSITIONAL_ONLY, param.POSITIONAL_OR_KEYWORD):
            leading.append(_resolve(param.annotation, namespace))
        elif param.kind == param.VAR_POSITIONAL:
            variadic = _resolve(param.annotation, namespace)
    return SlotLayout(tuple(leading), variadic)


def positional_defaults(target: Callable[..., object]) -> dict[int, object]:
    """The defaults of `target`'s positional parameters, keyed by their index.

    Only the parameters before `*args` are counted, so the index is that of the
    leading fixed slot the parameter receives. Empty if the signature cannot be read.
    """
    signature = _signature(target)
    if signature is None:
        return {}
    positional = [
        param
        for param in signature.parameters.values()
        if param.kind in (param.POSITIONAL_ONLY, param.POSITIONAL_OR_KEYWORD)
    ]
    return {
        index: param.default
        for index, param in enumerate(positional)
        if param.default is not param.empty
    }


def check_target_parameters(target: Callable[..., object]) -> None:
    """Raises `TypeError` if `target` has a required keyword-only parameter.

    Upstream data is passed positionally only, so such a target can never be called.
    """
    signature = _signature(target)
    if signature is None:
        return
    for param in signature.parameters.values():
        if param.kind == param.KEYWORD_ONLY and param.default is param.empty:
            raise TypeError(
                f"Target {target!r} has the required keyword-only parameter "
                f"{param.name!r}, but upstream data is passed positionally only"
            )


def _signature(target: Callable[..., object]) -> inspect.Signature | None:
    try:
        if sys.version_info >= (3, 14):
            import annotationlib  # novermin

            # The default format evaluates every annotation at once and fails on
            # the first unresolvable one, while FORWARDREF keeps those as references.
            forward_ref = annotationlib.Format.FORWARDREF  # novermin
            return inspect.signature(target, annotation_format=forward_ref)  # novermin
        return inspect.signature(target)
    except (TypeError, ValueError, NameError):
        return None


def _globals_of(target: Callable[..., object]) -> dict[str, Any]:
    """The globals the target's annotations are evaluated in."""
    obj: object = inspect.unwrap(target)
    while isinstance(obj, functools.partial):
        obj = typing.cast("functools.partial[object]", obj).func
    if not isinstance(obj, FunctionType | MethodType):
        # A callable instance is annotated on its class's `__call__`.
        obj = type(obj).__call__
    namespace = getattr(obj, "__globals__", None)
    return (
        typing.cast("dict[str, Any]", namespace) if isinstance(namespace, dict) else {}
    )


class _Annotated:
    """Carries one annotation, so `typing.get_type_hints` resolves it on its own."""

    def __init__(self, annotation: object) -> None:
        self.__annotations__ = {"annotation": annotation}


def _resolve(annotation: object, namespace: dict[str, Any]) -> object:
    if annotation is inspect.Parameter.empty:
        return UNKNOWN
    try:
        hints = typing.get_type_hints(
            _Annotated(annotation), globalns=namespace, include_extras=True
        )
    except Exception:  # noqa: BLE001 - any failure means the annotation is unknown
        return UNKNOWN
    return _normalize(hints["annotation"])


def merge_layouts(
    declared: SlotLayout | None, from_target: SlotLayout | None, node: object
) -> SlotLayout:
    """Combines the layout from `Node[...]` with the one from the target's signature.

    The declared layout wins, but the two must agree: the same fixed slots and the
    same variadic shape, where declared fixed slots beyond the target's positional
    parameters may fall into the target's `*args`, and every declared type must be
    accepted by the target's annotation at that position. Unknown types always agree.
    """
    # An unresolved `*Ts` in a generic subclass's bases declares nothing.
    if declared is None or declared == UNTYPED:
        return from_target or UNTYPED
    if from_target is None:
        return declared

    def conflict(detail: str) -> TypeError:
        return TypeError(
            f"Node {node} declares upstreams {_describe_layout(declared)}, "
            f"but its target accepts {_describe_layout(from_target)}: {detail}"
        )

    target_fixed = from_target.leading
    pairs: list[tuple[object, object]]
    if from_target.variadic is None:
        if declared.has_variadic:
            raise conflict("the target has no *args for the variadic part")
        if len(declared.leading) != len(target_fixed):
            raise conflict(
                f"{len(declared.leading)} slots declared, "
                f"{len(target_fixed)} positional parameters"
            )
        pairs = list(zip(declared.leading, target_fixed, strict=True))
    else:
        if not declared.has_variadic:
            raise conflict("the target takes *args but no variadic part is declared")
        if len(declared.leading) < len(target_fixed):
            raise conflict(
                f"{len(target_fixed)} positional parameters, but only "
                f"{len(declared.leading)} fixed slots declared before the variadic part"
            )
        in_args = (
            *declared.leading[len(target_fixed) :],
            declared.variadic,
            *declared.trailing,
        )
        pairs = [
            *zip(declared.leading, target_fixed, strict=False),
            *((tp, from_target.variadic) for tp in in_args),
        ]
    for declared_type, accepted_type in pairs:
        if declared_type is UNKNOWN or accepted_type is UNKNOWN:
            continue
        if not is_type_compatible(declared_type, accepted_type):
            raise conflict(f"{declared_type} is not accepted as {accepted_type}")
    return declared


def _describe_layout(layout: SlotLayout) -> str:
    parts = [repr(tp) for tp in layout.leading]
    if layout.has_variadic:
        parts.append(f"*{layout.variadic!r}...")
    parts += [repr(tp) for tp in layout.trailing]
    return f"({', '.join(parts)})"


def node_type_args(node: object, node_class: type) -> tuple[object, ...] | None:
    """The parameters of `Node[...]` for `node`, or `None` if not declared.

    Read from the instance's `__orig_class__` (`Node[int, str](...)` or
    `Sub[int](...)`), otherwise from the node's class, following the bases up to
    the first `Node[...]` (`class Sub(Node[int, str])`). The type variables of
    generic subclasses are replaced on the way by the arguments they were given,
    so `class Sub(Node[T, T], Generic[T])` read through `Sub[int]` is
    `Node[int, int]`; unspecialised ones stay type variables.
    """
    orig_class: object = getattr(node, "__orig_class__", None)
    start = type(node) if orig_class is None else orig_class
    return _node_args(start, node_class)


def _node_args(tp: object, node_class: type) -> tuple[object, ...] | None:
    """The parameters `tp`, a class or a parameterised class, gives to `node_class`."""
    origin = get_origin(tp)
    cls = tp if origin is None else origin
    if cls is node_class:
        return get_args(tp) or None
    if not isinstance(cls, type):
        return None
    bases: tuple[object, ...] = cls.__dict__.get("__orig_bases__", cls.__bases__)
    for base in bases:
        if origin is not None:
            base = _specialize(base, cls, get_args(tp))
        found = _node_args(base, node_class)
        if found is not None:
            return found
    return None


def _specialize(base: object, cls: type, args: tuple[object, ...]) -> object:
    """`base`, a base of `cls`, with the type parameters of `cls` set to `args`."""
    base_params: tuple[object, ...] = getattr(base, "__parameters__", ())
    if not base_params:
        return base
    params: tuple[object, ...] = getattr(cls, "__parameters__", ())
    mapping: dict[object, tuple[object, ...]] = {}
    rest = list(args)
    for index, param in enumerate(params):
        if isinstance(param, TypeVarTuple):
            # Takes what the parameters after it leave over.
            count = len(rest) - (len(params) - index - 1)
            mapping[param], rest = tuple(rest[:count]), rest[count:]
        elif rest:
            mapping[param] = (rest.pop(0),)
    try:
        values = tuple(
            value for param in base_params for value in mapping.get(param, (param,))
        )
        specialized: object = typing.cast("Any", base)[values]
    except TypeError:
        return base
    return specialized
