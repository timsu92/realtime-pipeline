import heapq
import inspect
import logging
import threading
import time
import typing
import warnings
import weakref
from bisect import bisect_left
from collections.abc import Callable, Iterable, Mapping, Sequence
from functools import cached_property
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    NoReturn,
    Self,
    TypeAlias,
    TypeVar,
    TypeVarTuple,
    final,
)

from readerwriterlock import rwlock
from sortedcontainers import SortedDict
from typing_extensions import deprecated

if TYPE_CHECKING:
    from realtime_pipeline.manager.progress import ProgressManager

from typeguard import CollectionCheckStrategy, TypeCheckError, check_type

from realtime_pipeline.utils.runtime_checkers import register_checkers
from realtime_pipeline.utils.slots import (
    HOLE,
    UNKNOWN,
    AssignedSlot,
    SlotLayout,
    check_target_parameters,
    is_unpacked,
    layout_from_signature,
    layout_from_type_args,
    merge_layouts,
    node_type_args,
    positional_defaults,
)
from realtime_pipeline.utils.typings import is_type_compatible

__all__ = ["MISSING", "Missing", "Node", "TypeCheckLevel"]

logger = logging.getLogger(__name__)

Timestamp: TypeAlias = float

UpstreamT = TypeVarTuple("UpstreamT")
DownstreamT = TypeVar("DownstreamT")

TypeCheckLevel: TypeAlias = Literal["all", "first", "off"]
"""How thoroughly data is type-checked.

- "all": check every item of collections at runtime, and check types at subscribe time
- "first": check only the first item of collections at runtime, and check types at subscribe time
- "off": no type checking, neither at subscribe time nor at runtime
"""


@final
class Missing:
    """Type of `MISSING`, the placeholder for an upstream that is not there.

    With `wait_on_no_upstream="ignore"`, a node passes `MISSING` to its target in
    place of every empty slot whose parameter has no default. Annotate such a
    parameter `X | Missing` to accept it.
    There is only one instance: compare with `is MISSING`.
    """

    _instance: "Missing | None" = None

    def __new__(cls) -> Self:
        if not isinstance(cls._instance, cls):
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "MISSING"

    def __reduce__(self) -> str:
        return "MISSING"


MISSING: typing.Final[Missing] = Missing()
"""Passed under `wait_on_no_upstream="ignore"` for every slot no upstream feeds."""

_TYPE_CHECK_LEVELS: tuple[TypeCheckLevel, ...] = ("all", "first", "off")
_COLLECTION_CHECK_STRATEGIES: dict[TypeCheckLevel, CollectionCheckStrategy] = {
    "all": CollectionCheckStrategy.ALL_ITEMS,
    "first": CollectionCheckStrategy.FIRST_ITEM,
}


def _user_stacklevel() -> int:
    """`stacklevel` that makes a warning issued by this module's caller point at user code.

    Skips frames in this module and in `typing`, which adds a frame when a node is
    created as `Node[...](...)`.
    """
    internal_files = {__file__, typing.__file__}
    frame = inspect.currentframe()
    # Level 1 is the function calling `warnings.warn`, which called this one.
    frame = frame.f_back if frame else None
    level = 1
    while frame is not None and frame.f_code.co_filename in internal_files:
        frame = frame.f_back
        level += 1
    return level


def _always_fits(_upstream: object, _slot: object) -> bool:
    return True


def _to_type_check_level(option: str, value: object) -> TypeCheckLevel:
    """Normalises a check option, converting the deprecated `True`/`False` with a warning."""
    if isinstance(value, bool):
        replacement: TypeCheckLevel = "first" if value else "off"
        warnings.warn(
            f"Passing {value} to `{option}` is deprecated since 1.0.0; "
            f'use "{replacement}" instead ("all" also checks every collection item).',
            DeprecationWarning,
            stacklevel=_user_stacklevel(),
        )
        return replacement
    for level in _TYPE_CHECK_LEVELS:
        if value == level:
            return level
    raise ValueError(f'`{option}` must be "all", "first" or "off", got {value!r}')


class Node(threading.Thread, Generic[*UpstreamT, DownstreamT]):
    """A thread that processes the newest time-aligned data from its upstream nodes.

    The generic parameters are the upstream types followed by the downstream type:
    the last parameter is the single type this node produces, and every parameter
    before it is an upstream slot, as in `Node[int, *tuple[str, ...], float]`.
    Without generic parameters, the slots and their types come from the target's
    positional parameters and `*args`; when both are given they must agree.
    """

    def __class_getitem__(cls, params: Any) -> Any:
        """Rejects `Node[...]` whose last parameter is unpacked, i.e. lacks a downstream type.

        Python would otherwise move the variadic part's element into the downstream
        position, reading `Node[int, *tuple[str, ...]]` as `Node[int, *tuple[str, ...], str]`.
        """
        raw: tuple[object, ...] = (
            typing.cast("tuple[object, ...]", params)
            if isinstance(params, tuple)
            else (params,)
        )
        if cls is Node and raw and is_unpacked(raw[-1]):
            raise TypeError(
                f"The last parameter of Node[...] is the downstream type and must be "
                f"a single type, got {raw[-1]}"
            )
        # typeshed does not declare `Generic.__class_getitem__`.
        generic: Any = super()
        return generic.__class_getitem__(params)

    def __init__(
        self,
        acceptable_time_bias: float = 1.5,
        target: Callable[[*UpstreamT], DownstreamT] | None = None,
        args: Iterable[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        *,
        name: str | None = None,
        daemon: bool | None = None,
        progress_manager: "ProgressManager | None" = None,
        wait_on_no_upstream: Literal[
            True, "warn_once", "warn_always", "ignore", "error"
        ]
        | None = None,  # for deprecation in the future
        check_upstream_types: TypeCheckLevel | bool = "first",
        check_downstream_type: TypeCheckLevel | bool = "off",
    ) -> None:
        """A processing node in the realtime data pipeline.

        Args:
            acceptable_time_bias (float): The maximum acceptable time difference for aligning data from upstream nodes.
            target (Callable): The processing function for this node. Can be supplied by overriding the `run` method instead as well. Please check the implementation of `run` method for more details.
            args (Iterable): Passed to threading.Thread.__init__.
            kwargs (Mapping): Passed to threading.Thread.__init__.
            name (str): Name of the thread and logging functions.
            daemon (bool): Whether this thread is a daemon thread.
            progress_manager (ProgressManager): Optional progress manager to report progress to.
            wait_on_no_upstream (bool | str | None): Policy when upstream nodes are missing or when upstream data is not available.
                Acceptable values and behaviors:
                - True: Block and wait indefinitely for upstream data.
                - "warn_once": Log a warning once, then wait for upstream data.
                - "warn_always": Log a warning each time and wait for upstream data.
                - "ignore": Do not wait; proceed immediately. The target still receives one argument per slot: every empty slot (a hole, or a fixed slot no upstream reaches) receives the default of its target parameter, or `MISSING` if the parameter has no default (or the node has no target, as when `run` is overridden). An upstream that has not produced any data yet is treated the same way (left out if it is in the variadic part), and the other upstreams are time-aligned among themselves; if none of them has produced data yet, the node waits for the first. With every slot empty, the target receives only these defaults and `MISSING` at the current time; a node without slots is called with no arguments. Every target parameter without a default must be annotated `X | Missing`, both for pyright (the `__init__` overloads for "ignore" require it) and for the runtime check, which raises TypeError when `MISSING` reaches a slot not typed `X | Missing`. A parameter with a default is a slot as well, and receives its default when empty; the default is checked against the slot type like any other value. If pyright reports `No overloads for "__init__" match the provided arguments` together with `Argument of type "Literal['ignore']" cannot be assigned to parameter "wait_on_no_upstream"`, a target parameter without a default is missing `| Missing`: pyright reports the last overload it tried, so the message never names `Missing`. pyright cannot infer the slots of a lambda, because lambda parameters have no annotations: it matches the first overload that fits, so the node's types stay unsolved and a parameter with a default may still be inferred as `X | Missing` or absorbed into `*args`. Use a `def` with annotated parameters as the target to get the node's types. A `*args` parameter receives no `MISSING`, but annotating it without `| Missing` is deprecated since 1.0.0, and pyright marks such a call as deprecated.
                - "error": Raise a ValueError immediately if required upstream nodes or data are missing.
                Holes and fixed slots no upstream reaches count as missing upstreams; only "ignore" ever passes `MISSING`.
                Notes:
                - Passing None currently triggers a deprecation warning; callers should set this explicitly.
                - Use the most appropriate policy for your pipeline semantics (e.g. "ignore" for best-effort or "error" for strict guarantees).
            check_upstream_types ("all" | "first" | "off"): How to check upstream types, both when subscribing (the upstream node's declared output type against this node's expected upstream types) and at runtime (each received datum). "all" checks every item of collections at runtime, "first" only the first item, and "off" disables both checks. Defaults to "first". `True` and `False` are aliases of "first" and "off", deprecated since 1.0.0.
            check_downstream_type ("all" | "first" | "off"): How to check, at runtime, that the data this node produces matches its declared downstream type. Same values as `check_upstream_types`. Defaults to "off".
        """
        if target is not None:
            check_target_parameters(target)
        super().__init__(name=name, args=args, kwargs=kwargs, daemon=daemon)
        # data access
        self._data_lock = rwlock.RWLockFair()
        self._data = SortedDict[Timestamp, DownstreamT]()
        self._new_data_available = threading.Event()

        # Statistics reported to the progress manager.
        self._produced_count = 0
        self._discarded_count = 0
        self._used_data_time: list[
            Timestamp
        ] = []  # min-heap of timestamps of data that
        # has been used by downstream nodes
        self._used_data_time_lock = threading.Lock()
        self._process_start: float | None = None

        # node connections
        self._last_downstream_gots: dict[Node[*tuple[Any, ...], Any], Timestamp] = {}
        self._subscribe_lock = threading.Lock()
        self._wiring_changed = threading.Event()
        self.acceptable_time_bias: float = acceptable_time_bias
        self._check_upstream_types: TypeCheckLevel = _to_type_check_level(
            "check_upstream_types", check_upstream_types
        )
        self._check_downstream_type: TypeCheckLevel = _to_type_check_level(
            "check_downstream_type", check_downstream_type
        )
        # The upstreams in subscription order (`None` for a hole left in a fixed
        # slot), the slots they feed, and the check level that assignment used.
        # Replaced as a whole, never mutated, so the running thread reads it
        # without the lock and types are not compared per datum.
        self._wiring: tuple[
            list[Node[*tuple[Any, ...], Any] | None],
            tuple[AssignedSlot, ...],
            TypeCheckLevel,
        ] = ([], (), self._check_upstream_types)
        self.wait_on_no_upstream: Literal[
            True, "warn_once", "warn_always", "ignore", "error"
        ]
        # TODO: deprecate this in future releases
        if wait_on_no_upstream is None:
            logger.warning(
                DeprecationWarning(
                    "`wait_on_no_upstream` should be set explicitly.\n"
                    "Currently defaulting to `error`, but will be `True` in future releases."
                )
            )
            self.wait_on_no_upstream = "error"
        else:
            self.wait_on_no_upstream = wait_on_no_upstream
        self.__warn_no_upstream_shown = False

        # job
        self.target: Callable[[*UpstreamT], DownstreamT] | None = target

        # context manager
        self._progress_manager_ref = (
            weakref.ref(progress_manager) if progress_manager else None
        )

    @cached_property
    def _upstream_slots(self) -> SlotLayout:
        """The upstream slots, from `Node[...]` and the target's signature.

        Lazy because Python sets `__orig_class__` only after `__init__` returns.
        Raises `TypeError` if the two declarations conflict.
        """
        type_args = node_type_args(self, Node)
        declared = None if type_args is None else layout_from_type_args(type_args[:-1])
        from_target = (
            None if self.target is None else layout_from_signature(self.target)
        )
        return merge_layouts(declared, from_target, self)

    @cached_property
    def _slot_defaults(self) -> dict[int, object]:
        """The target's parameter defaults, keyed by the index of their fixed slot.

        Under `"ignore"` an empty fixed slot receives its default instead of
        `MISSING`. Empty without a readable target signature.
        """
        return {} if self.target is None else positional_defaults(self.target)

    @cached_property
    def _expected_downstream(self) -> Any:
        type_args = node_type_args(self, Node)
        return None if type_args is None else type_args[-1]

    @property
    def check_upstream_types(self) -> TypeCheckLevel:
        """How upstream types are checked. See `__init__`."""
        return self._check_upstream_types

    @check_upstream_types.setter
    def check_upstream_types(self, value: TypeCheckLevel | bool) -> None:
        self._check_upstream_types = _to_type_check_level("check_upstream_types", value)

    @property
    def check_downstream_type(self) -> TypeCheckLevel:
        """How the produced data's type is checked. See `__init__`."""
        return self._check_downstream_type

    @check_downstream_type.setter
    def check_downstream_type(self, value: TypeCheckLevel | bool) -> None:
        self._check_downstream_type = _to_type_check_level(
            "check_downstream_type", value
        )

    @property
    def progress_manager(self) -> "ProgressManager | None":
        """Get the progress manager, if still alive"""
        return self._progress_manager_ref() if self._progress_manager_ref else None

    @progress_manager.setter
    def progress_manager(self, value: "ProgressManager | None") -> None:
        """Set the progress manager using weak reference"""
        self._progress_manager_ref = weakref.ref(value) if value else None

    @deprecated("subscribe is deprecated as of 0.3.0. Use `subscribe_to` instead.")
    def subscribe(self, subscriber: "Node[*tuple[Any, ...], Any]") -> None:
        """Downstream node subscribe to this node and receive data from this node.

        Deprecated since 0.3.0: use `subscribe_to` instead.
        """
        return subscriber.subscribe_to(self)

    def subscribe_to(
        self, upstream_node: "Node[*tuple[Any, ...], Any]", position: int | None = None
    ) -> None:
        """Subscribes this node to a upstream_node

        Upstreams fill this node's slots in subscription order, so the first upstream
        feeds the target's first argument. Without `position`, the upstream fills the
        first hole left by `unsubscribe_from`, or else goes after the others. An
        integer `position` places it as a list index would, counting from the end
        when negative, among this node's fixed slots (filled or not) and the
        upstreams in its variadic part. A position from the start of the variadic
        part to the one right after its end inserts the upstream into the variadic
        part, even if that position is the first trailing fixed slot and already
        filled.

        If check_upstream_types is not "off", the upstream node's output type must
        fit the slot it is assigned to. Fixed slots are filled first and the
        variadic part (`*args`) takes as few upstreams as possible, so the slots
        still missing are the rightmost ones. With the check off, or for upstreams
        and slots of unknown type, the assignment is by count only.

        Types are compared recursively with subtype rules, so nested parameters must
        match (``list[int]`` does not feed ``list[str]``) and subclasses are accepted
        (``bool`` feeds ``int``, ``list[bool]`` feeds ``list[int]``). A downstream may
        accept anything with ``Any``, ``object``, an unbound ``TypeVar`` or a bare
        generic such as ``list``, also at a single position as in ``dict[str, Any]``.
        An upstream that declares ``Any`` is accepted only where the downstream
        accepts anything. Every member of an upstream union must be accepted, so
        ``int | None`` does not feed ``int``.

        Accepting ``bool`` where ``int`` is expected means the target may receive
        ``True``/``False``, which behave differently from ``1``/``0`` in places:

        - ``f"{True}"``, ``str(True)`` and ``json.dumps(True)`` give ``True``/``true``,
          not ``1``
        - ``~True`` is ``-2`` and deprecated since Python 3.12
        - ``type(x) is int`` is false for a bool, and ``functools.singledispatch``
          picks a ``bool`` registration over an ``int`` one
        - subtracting NumPy bool arrays raises ``TypeError``

        Raises:
            ValueError: If upstream node is already subscribed, if `position` points
                at a fixed slot that is already filled and does not insert into the
                variadic part, or if this node has no slot
                left for another upstream.
            IndexError: If `position` is out of range.
            TypeError: If no assignment of the upstreams to slots fits their types.
        """
        with self._subscribe_lock, upstream_node._subscribe_lock:
            if upstream_node in self._upstreams:
                raise ValueError(f"Node {self} already subscribed to {upstream_node}")

            upstreams = list(self._upstreams)
            if position is None:
                if None in upstreams:
                    upstreams[upstreams.index(None)] = upstream_node
                else:
                    upstreams.append(upstream_node)
            else:
                self._place(upstreams, upstream_node, position)

            layout = self._upstream_slots
            if not layout.has_variadic and len(upstreams) > layout.fixed_count:
                raise ValueError(
                    f"Node {self} has {layout.fixed_count} upstream slots, "
                    f"all already subscribed"
                )
            if self.check_upstream_types != "off" and (
                self._assign(upstreams, by_type=True) is None
            ):
                raise TypeError(
                    f"Node {self} cannot take {upstream_node} as an upstream here: "
                    f"upstreams outputting {self._describe_upstreams(upstreams)} "
                    f"do not fit its slots {layout.describe()} in order"
                )

            upstream_node._last_downstream_gots[self] = -1
            self._set_wiring(upstreams)

    def _place(
        self,
        upstreams: "list[Node[*tuple[Any, ...], Any] | None]",
        upstream_node: "Node[*tuple[Any, ...], Any]",
        position: int,
    ) -> None:
        """Puts `upstream_node` at `position` among the fixed slots and variadic upstreams.

        The positions are `upstreams` followed by the fixed slots no upstream reaches.
        Every position from the start of the variadic part to the one right after its
        end inserts into it, so the first trailing fixed slot also inserts there.
        """
        layout = self._upstream_slots
        current = self._assignment(upstreams)
        filled = sum(slot.fixed for slot in current)
        size = len(upstreams) + layout.fixed_count - filled
        index = position + size if position < 0 else position
        variadic_start = len(layout.leading)
        variadic_end = variadic_start + sum(not slot.fixed for slot in current)
        if not 0 <= index < size:
            raise IndexError(
                f"Position {position} is out of range for node {self}, "
                f"which has {size} positions"
            )
        if index >= len(upstreams):
            upstreams.extend([None] * (index + 1 - len(upstreams)))
            upstreams[index] = upstream_node
        elif upstreams[index] is None:
            upstreams[index] = upstream_node
        elif current[index].fixed and not (
            layout.has_variadic and variadic_start <= index <= variadic_end
        ):
            raise ValueError(
                f"Position {position} of node {self} is already taken by "
                f"{upstreams[index]}"
            )
        else:
            upstreams.insert(index, upstream_node)

    def _assign(
        self,
        upstreams: "Sequence[Node[*tuple[Any, ...], Any] | None]",
        *,
        by_type: bool,
    ) -> tuple[AssignedSlot, ...] | None:
        """Assigns `upstreams` (`None` for a hole) to slots, by type or by count only."""
        entries = [
            HOLE
            if up is None
            else UNKNOWN
            if up._expected_downstream is None
            else up._expected_downstream
            for up in upstreams
        ]
        fits = is_type_compatible if by_type else _always_fits
        return self._upstream_slots.assign(entries, fits)

    def _assignment(
        self, upstreams: "Sequence[Node[*tuple[Any, ...], Any] | None]"
    ) -> tuple[AssignedSlot, ...]:
        """The slots `upstreams` currently feed.

        By type unless the check is off. Falls back to counts only if the types no
        longer fit, which happens only if the check was turned on after subscribing.
        """
        if self.check_upstream_types != "off":
            by_type = self._assign(upstreams, by_type=True)
            if by_type is not None:
                return by_type
        by_count = self._assign(upstreams, by_type=False)
        if by_count is None:
            # `subscribe_to` never stores upstreams that cannot be counted into slots.
            raise RuntimeError(f"Node {self} has upstreams that fit no slots")
        return by_count

    @property
    def _upstreams(self) -> "list[Node[*tuple[Any, ...], Any] | None]":
        """The upstreams in subscription order, `None` for a hole. Do not mutate."""
        return self._wiring[0]

    def _set_wiring(
        self, upstreams: "list[Node[*tuple[Any, ...], Any] | None]"
    ) -> None:
        self._wiring = (
            upstreams,
            self._assignment(upstreams),
            self.check_upstream_types,
        )
        self._wiring_changed.set()

    @staticmethod
    def _describe_upstreams(
        upstreams: "Sequence[Node[*tuple[Any, ...], Any] | None]",
    ) -> str:
        return (
            "("
            + ", ".join(
                "<hole>" if up is None else repr(up._expected_downstream)
                for up in upstreams
            )
            + ")"
        )

    @deprecated(
        "unsubscribe is deprecated as of 0.3.0. Use `unsubscribe_from` instead."
    )
    def unsubscribe(self, subscriber: "Node[*tuple[Any, ...], Any]") -> None:
        """Downstream node unsubscribe from this node.

        Deprecated since 0.3.0: use `unsubscribe_from` instead.
        """
        return subscriber.unsubscribe_from(self)

    def unsubscribe_from(self, upstream_node: "Node[*tuple[Any, ...], Any]") -> None:
        """Unsubscribes this node from a upstream_node

        An upstream in a fixed slot leaves a hole that keeps its position: the
        upstreams after it keep feeding the same arguments, and the hole counts as
        a missing upstream until `subscribe_to` fills it. An upstream in the
        variadic part is removed, so the target receives one argument fewer.
        """
        with self._subscribe_lock, upstream_node._subscribe_lock:
            if upstream_node not in self._upstreams:
                raise ValueError(f"Node {self} not subscribed to {upstream_node}")
            upstreams = list(self._upstreams)
            index = upstreams.index(upstream_node)
            if self._assignment(upstreams)[index].fixed:
                upstreams[index] = None
            else:
                del upstreams[index]
            upstream_node._last_downstream_gots.pop(self)
            self._set_wiring(upstreams)

    def _query_availables(
        self, downstream: "Node[*tuple[Any, ...], Any]", block: bool = True
    ) -> list[Timestamp]:
        """Tries to query available data timestamps for the downstream node.
        If `block` is True, it will return with currently available timestamps or block until one is available.
        If `block` is False, it will return immediately with available timestamps or an empty list.
        """
        read_lock = self._data_lock.gen_rlock()
        read_lock.acquire()
        start_index = self._data.bisect_right(self._last_downstream_gots[downstream])
        if block and start_index == len(self._data):
            self._new_data_available.clear()
            read_lock.release()
            self._new_data_available.wait()
            return self._query_availables(downstream)
        availables: list[Timestamp] = list(self._data.islice(start_index, None))
        read_lock.release()
        return availables

    def _give_data(
        self, timestamp: Timestamp, subscriber: "Node[*tuple[Any, ...], Any]"
    ) -> DownstreamT:
        # thread-safe
        data = self._data[timestamp]
        # Mark as used *before* advancing the downstream's position: cleanup treats
        # everything up to the minimum position as final, and must already see the mark.
        with self._used_data_time_lock:
            heapq.heappush(self._used_data_time, timestamp)
        self._last_downstream_gots[subscriber] = timestamp
        return data

    def _get_from_upstream(self) -> tuple[tuple[*UpstreamT], Timestamp]:
        datas, timestamp, _ = self._fetch_from_upstream()
        return datas, timestamp

    def _fetch_from_upstream(
        self,
    ) -> tuple[
        tuple[*UpstreamT],
        Timestamp,
        "tuple[tuple[Node[*tuple[Any, ...], Any] | None, object], ...]",
    ]:
        """Waits for time-aligned data from the upstreams.

        Returns the data, its timestamp, and for each datum the upstream it came
        from (`None` for an empty slot) and the type of the slot it feeds. Under
        `"ignore"`, every empty slot receives its target parameter's default, or
        `MISSING` without one, and so does the slot of an upstream that has not
        produced any data yet, while the others are aligned among themselves.
        """
        while True:
            # Cleared before reading the wiring, so a change made after it is not missed.
            self._wiring_changed.clear()
            upstreams, slots, level = self._wiring
            if level != self.check_upstream_types:
                slots = self._assignment(upstreams)
            present = [up for up in upstreams if up is not None]

            ### Check on received data from upstream nodes ###

            # Holes and fixed slots no upstream reaches are missing upstreams.
            required = self._upstream_slots.fixed_count
            missing = required - sum(
                slot.fixed for up, slot in zip(upstreams, slots) if up is not None
            )
            if missing or not present:
                if not present:
                    msg = f"Node {self} has no upstream nodes, but requested to get from upstream."
                else:
                    msg = f"Node {self} is missing {missing} of its {required} fixed upstream nodes"
                if self.wait_on_no_upstream == "error":
                    raise ValueError(msg)
                elif self.wait_on_no_upstream == "ignore":
                    if not present:
                        # Nothing to align: every slot is empty, at the current time
                        return self._fill_slots(upstreams, slots, {}, time.time())
                    # Otherwise align the upstreams present and fill the rest with MISSING
                else:
                    if (
                        self.wait_on_no_upstream == "warn_once"
                        and not self.__warn_no_upstream_shown
                    ) or self.wait_on_no_upstream == "warn_always":
                        logger.warning(RuntimeWarning(msg))
                        self.__warn_no_upstream_shown = True
                    # Both warning and True wait for the wiring to change
                    self._wiring_changed.wait()
                    continue

            if self.wait_on_no_upstream == "ignore":
                # Upstreams that have never produced data count as missing, so they
                # do not hold back the others. With none producing yet, wait.
                present = [up for up in present if up._produced_count > 0]
                if not present:
                    self._wait_for_any_upstream_data()
                    continue

            ### Process normally ###

            # The timestamps of processed data available from upstream nodes
            availables = [up._query_availables(self) for up in present]
            # Find the earliest timestamp among the latest timestamps from all upstream nodes
            min_of_latests = min(available_times[-1] for available_times in availables)
            # Find the closest timestamp to this time point in each upstream node
            nearest_index = [bisect_left(c, min_of_latests) for c in availables]
            for i, (cand, idx) in enumerate(zip(availables, nearest_index)):
                if (
                    idx != 0
                    and min_of_latests - cand[idx - 1] < cand[idx] - min_of_latests
                ):  # Both subtraction results should be >= 0?
                    nearest_index[i] -= 1

            # If any upstream node does not have data close enough to this timestamp, wait for new data and retry
            if any(
                abs(avai[idx] - min_of_latests) > self.acceptable_time_bias
                for avai, idx in zip(availables, nearest_index)
            ):
                # Wait for new data from any upstream node
                self._wait_for_any_upstream_data()
                continue

            # Time alignment successful, retrieve data
            datas = {
                up: up._give_data(avai[idx], self)
                for up, avai, idx in zip(present, availables, nearest_index)
            }
            return self._fill_slots(upstreams, slots, datas, min_of_latests)

    def _fill_slots(
        self,
        upstreams: "Sequence[Node[*tuple[Any, ...], Any] | None]",
        slots: Sequence[AssignedSlot],
        datas: "Mapping[Node[*tuple[Any, ...], Any], object]",
        timestamp: Timestamp,
    ) -> tuple[
        tuple[*UpstreamT],
        Timestamp,
        "tuple[tuple[Node[*tuple[Any, ...], Any] | None, object], ...]",
    ]:
        """Puts the data each upstream gave, in order, into one argument per slot.

        A fixed slot without data (a hole, a fixed slot no upstream reaches, or an
        upstream that gave none) receives the default of its target parameter, or
        `MISSING` if it has none. An upstream in the variadic part that gave no
        data is left out.
        """
        defaults = self._slot_defaults
        args: list[object] = []
        feeds: list[tuple[Node[*tuple[Any, ...], Any] | None, object]] = []
        fixed_index = 0
        for up, slot in zip(upstreams, slots, strict=True):
            if up is not None and up in datas:
                args.append(datas[up])
                feeds.append((up, slot.type))
            elif slot.fixed:
                args.append(defaults.get(fixed_index, MISSING))
                feeds.append((None, slot.type))
            fixed_index += slot.fixed
        for index, slot_type in enumerate(
            self._upstream_slots.unreached(slots), start=fixed_index
        ):
            args.append(defaults.get(index, MISSING))
            feeds.append((None, slot_type))
        return typing.cast("tuple[*UpstreamT]", tuple(args)), timestamp, tuple(feeds)

    def _check_data_matches_expected_upstream(
        self,
        data: tuple[*UpstreamT],
        level: TypeCheckLevel,
        feeds: "tuple[tuple[Node[*tuple[Any, ...], Any] | None, object], ...]",
    ) -> None:
        """
        Runtime check that the received data matches the types of the slots it feeds.
        """
        register_checkers()
        for datum, (upstream, expected_type) in zip(data, feeds, strict=True):
            if expected_type is UNKNOWN:
                continue
            try:
                check_type(
                    datum,
                    expected_type,
                    collection_check_strategy=_COLLECTION_CHECK_STRATEGIES[level],
                )
            except TypeCheckError as e:
                if upstream is not None:
                    source = f"upstream {upstream}"
                elif datum is MISSING:
                    source = (
                        "a missing upstream (annotate the parameter `X | Missing`"
                        " to accept MISSING, or give it a default)"
                    )
                else:
                    source = "the target's default for a missing upstream"
                raise TypeError(
                    f"Node {self} received data of type {type(datum)} from {source},\n"
                    f"but expected type {expected_type}.\n"
                    f"Type check failed: {e}"
                ) from e

    def _cleanup_old_data(self) -> None:
        """Should be called by `run` function only. Not thread-safe"""
        if not self._last_downstream_gots:
            return  # No downstream subscribers, no need to clean up

        with self._data_lock.gen_wlock():
            threshold = min(self._last_downstream_gots.values())
            while len(self._data) > 0 and self._data.keys()[0] <= threshold:
                timestamp, _ = self._data.popitem(0)
                if not self._pop_used_mark(timestamp):
                    self._discarded_count += 1

    def _pop_used_mark(self, timestamp: Timestamp) -> bool:
        """Removes used marks up to `timestamp`. Returns whether `timestamp` itself was used.

        Data is cleaned up in ascending order, so any mark below `timestamp` is stale.
        """
        used = False
        with self._used_data_time_lock:
            heap = self._used_data_time
            while heap and heap[0] <= timestamp:
                used = heapq.heappop(heap) == timestamp or used
        return used

    def _before_target(self) -> tuple[tuple[*UpstreamT], Timestamp]:
        datas, min_of_latests, feeds = self._fetch_from_upstream()
        if (level := self.check_upstream_types) != "off":
            self._check_data_matches_expected_upstream(datas, level, feeds)
        # Processing time starts only now, so waiting for upstream is not counted
        self._process_start = time.perf_counter()
        return datas, min_of_latests

    def _after_target(self, result: DownstreamT, timestamp: Timestamp) -> None:
        process_duration = (
            None
            if self._process_start is None
            else time.perf_counter() - self._process_start
        )
        self._process_start = None
        if (level := self.check_downstream_type) != "off":
            expected_downstream = self._expected_downstream
            if expected_downstream is not None:
                register_checkers()
                try:
                    check_type(
                        result,
                        expected_downstream,
                        collection_check_strategy=_COLLECTION_CHECK_STRATEGIES[level],
                    )
                except TypeCheckError as e:
                    raise TypeError(
                        f"Node {self} produced data of type {type(result)}, "
                        f"but expected type {expected_downstream}. "
                        f"Type check failed: {e}"
                    ) from e
        self._data[timestamp] = result
        self._produced_count += 1
        self._new_data_available.set()
        self._cleanup_old_data()
        if self.progress_manager:
            self.progress_manager.update_progress(
                node=self,
                process_timestamp=timestamp,
                process_duration=process_duration,
                produced_count=self._produced_count,
                discarded_count=self._discarded_count,
            )

    # Retrieve data from upstream, process it, and clean up outdated data
    def run(self) -> NoReturn:
        if not callable(self.target):
            # Kept as ValueError (not TypeError) so existing `except ValueError`
            # handlers keep working.
            raise ValueError(  # noqa: TRY004
                "Target must be a callable function when initializing or `run` must be overridden."
            )
        while True:
            datas, timestamp = self._before_target()

            # ...perform the tasks this node is supposed to do...
            result = self.target(*datas)

            self._after_target(result, timestamp)

    def _wait_for_any_upstream_data(self) -> None:
        """Wait for new data to be available from any upstream node"""
        upstreams = [up for up in self._upstreams if up is not None]
        if not upstreams:
            raise ValueError("No upstream nodes available")

        # Create waiting threads to monitor new data from any upstream node
        threads: list[threading.Thread] = []
        result_event = threading.Event()

        def upstream_watcher(upstream: "Node[*tuple[Any, ...], Any]") -> None:
            upstream._new_data_available.clear()
            upstream._new_data_available.wait()
            result_event.set()  # Set the result event when new data is available from any upstream node

        # Create monitoring threads for each upstream node
        for upstream in upstreams:
            t = threading.Thread(target=upstream_watcher, args=(upstream,), daemon=True)
            t.start()
            threads.append(t)

        # Wait for new data from any upstream node
        result_event.wait()
