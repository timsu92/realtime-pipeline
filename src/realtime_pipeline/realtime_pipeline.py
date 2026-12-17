import heapq
import inspect
import logging
import threading
import time
import typing
import warnings
import weakref
from bisect import bisect_left
from collections.abc import Callable, Iterable, Mapping
from functools import cached_property
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    NoReturn,
    TypeAlias,
    TypeVar,
    TypeVarTuple,
)

from deprecation import deprecated
from readerwriterlock import rwlock
from sortedcontainers import SortedDict

if TYPE_CHECKING:
    from realtime_pipeline.manager.progress import ProgressManager

from typeguard import CollectionCheckStrategy, TypeCheckError, check_type

from realtime_pipeline.utils.runtime_checkers import register_checkers
from realtime_pipeline.utils.slots import (
    UNKNOWN,
    SlotLayout,
    check_target_parameters,
    is_unpacked,
    layout_from_signature,
    layout_from_type_args,
    merge_layouts,
    node_type_args,
)
from realtime_pipeline.utils.typings import is_type_compatible

__all__ = ["Node", "TypeCheckLevel"]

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


def _to_type_check_level(option: str, value: object) -> TypeCheckLevel:
    """Normalises a check option, converting the deprecated `True`/`False` with a warning."""
    if isinstance(value, bool):
        replacement: TypeCheckLevel = "first" if value else "off"
        warnings.warn(
            f"Passing {value} to `{option}` is deprecated; "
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
                - "ignore": Do not wait; proceed immediately (node will receive empty input and use the current time).
                - "error": Raise a ValueError immediately if required upstream nodes or data are missing.
                Notes:
                - Passing None currently triggers a deprecation warning; callers should set this explicitly.
                - Use the most appropriate policy for your pipeline semantics (e.g. "ignore" for best-effort or "error" for strict guarantees).
            check_upstream_types ("all" | "first" | "off"): How to check upstream types, both when subscribing (the upstream node's declared output type against this node's expected upstream types) and at runtime (each received datum). "all" checks every item of collections at runtime, "first" only the first item, and "off" disables both checks. Defaults to "first". `True` and `False` are deprecated aliases of "first" and "off".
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
        self._upstreams: list[Node[*tuple[Any, ...], Any]] = []
        self._has_upstreams_event = threading.Event()
        self.acceptable_time_bias: float = acceptable_time_bias
        self._check_upstream_types: TypeCheckLevel = _to_type_check_level(
            "check_upstream_types", check_upstream_types
        )
        self._check_downstream_type: TypeCheckLevel = _to_type_check_level(
            "check_downstream_type", check_downstream_type
        )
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

    @deprecated(deprecated_in="0.3.0", details="Use `subscribe_to` instead.")
    def subscribe(self, subscriber: "Node[*tuple[Any, ...], Any]") -> None:
        """Downstream node subscribe to this node and receive data from this node."""
        return subscriber.subscribe_to(self)

    def subscribe_to(self, upstream_node: "Node[*tuple[Any, ...], Any]") -> None:
        """Subscribes this node to a upstream_node

        If check_upstream_types is enabled, validates that the upstream node's output type
        is compatible with one of the expected upstream types for this node.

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
            ValueError: If upstream node is already subscribed.
            TypeError: If type checking fails.
        """
        with self._subscribe_lock, upstream_node._subscribe_lock:
            if upstream_node in self._upstreams:
                raise ValueError(f"Node {self} already subscribed to {upstream_node}")

            # Type checking if enabled
            if self.check_upstream_types != "off":
                expected_upstream = self._upstream_slots.slot_types()
                # Unknown slots accept any upstream
                if all(tp is not UNKNOWN for tp in expected_upstream):
                    upstream_output_type = upstream_node._expected_downstream
                    # Only check if upstream node has defined output type, and that
                    # it is compatible with any expected upstream type
                    if upstream_output_type is not None and not any(
                        is_type_compatible(upstream_output_type, expected_type)
                        for expected_type in expected_upstream
                    ):
                        raise TypeError(
                            f"Node {upstream_node} outputs type {upstream_output_type}, "
                            f"but {self} expects types {expected_upstream}"
                        )

            upstream_node._last_downstream_gots[self] = -1
            self._upstreams.append(upstream_node)
            self._has_upstreams_event.set()

    @deprecated(deprecated_in="0.3.0", details="Use `unsubscribe_from` instead.")
    def unsubscribe(self, subscriber: "Node[*tuple[Any, ...], Any]") -> None:
        """Downstream node unsubscribe from this node."""
        return subscriber.unsubscribe_from(self)

    def unsubscribe_from(self, upstream_node: "Node[*tuple[Any, ...], Any]") -> None:
        """Unsubscribes this node from a upstream_node"""
        with self._subscribe_lock, upstream_node._subscribe_lock:
            if upstream_node not in self._upstreams:
                raise ValueError(f"Node {self} not subscribed to {upstream_node}")
            upstream_node._last_downstream_gots.pop(self)
            self._upstreams.remove(upstream_node)
            if not self._upstreams:
                self._has_upstreams_event.clear()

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
        while True:
            # The timestamps of processed data available from upstream nodes
            availables = [up._query_availables(self) for up in self._upstreams]

            ### Check on received data from upstream nodes ###

            required = self._upstream_slots.fixed_count
            if required == 0:
                if len(availables) == 0:
                    msg = f"Node {self} has no upstream nodes, but requested to get from upstream."
                    if self.wait_on_no_upstream == "error":
                        raise ValueError(msg)
                    elif (
                        self.wait_on_no_upstream == "warn_once"
                        and not self.__warn_no_upstream_shown
                    ) or self.wait_on_no_upstream == "warn_always":
                        logger.warning(RuntimeWarning(msg))
                        self.__warn_no_upstream_shown = True
                    elif self.wait_on_no_upstream == "ignore":
                        # No data available, return empty data with current timestamp
                        return ((), time.time())
                    # Both warning and True will wait for upstream data
                    self._has_upstreams_event.wait()
                    continue
                # len(availables) > 0, proceed normally
            elif len(availables) < required:
                msg = f"Node {self} got only {len(availables)} upstream nodes, expected {required}"
                if self.wait_on_no_upstream == "error":
                    raise ValueError(msg)
                elif self.wait_on_no_upstream in ["warn_once", "warn_always", True]:
                    if (
                        self.wait_on_no_upstream == "warn_once"
                        and not self.__warn_no_upstream_shown
                    ) or self.wait_on_no_upstream == "warn_always":
                        logger.warning(RuntimeWarning(msg))
                        self.__warn_no_upstream_shown = True
                    if len(self._upstreams) == 0:
                        self._has_upstreams_event.wait()
                    else:
                        self._wait_for_any_upstream_data()
                    continue
                elif self.wait_on_no_upstream == "ignore" and len(availables) == 0:
                    # No data available, return empty data with current timestamp
                    return ((), time.time())
            # if len(availables) >= required or ignore with some data available, proceed normally

            ### Process normally ###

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
            datas = tuple(
                up._give_data(avai[idx], self)
                for up, avai, idx in zip(self._upstreams, availables, nearest_index)
            )
            return datas, min_of_latests

    def _check_data_matches_expected_upstream(
        self, data: tuple[*UpstreamT], level: TypeCheckLevel
    ) -> None:
        """
        Runtime check that the received data from all upstreams matches the expected upstream types.
        """
        register_checkers()
        expected_types = self._upstream_slots.types_for(len(data))
        for i, (datum, expected_type) in enumerate(zip(data, expected_types)):
            if expected_type is UNKNOWN:
                continue
            try:
                check_type(
                    datum,
                    expected_type,
                    collection_check_strategy=_COLLECTION_CHECK_STRATEGIES[level],
                )
            except TypeCheckError as e:
                raise TypeError(
                    f"Node {self} received data of type {type(datum)} from upstream {self._upstreams[i]},\n"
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
        datas, min_of_latests = self._get_from_upstream()
        if (level := self.check_upstream_types) != "off":
            self._check_data_matches_expected_upstream(datas, level)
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
        if not len(self._upstreams):
            raise ValueError("No upstream nodes available")

        # Create waiting threads to monitor new data from any upstream node
        threads: list[threading.Thread] = []
        result_event = threading.Event()

        def upstream_watcher(upstream: "Node[*tuple[Any, ...], Any]") -> None:
            upstream._new_data_available.clear()
            upstream._new_data_available.wait()
            result_event.set()  # Set the result event when new data is available from any upstream node

        # Create monitoring threads for each upstream node
        for upstream in self._upstreams:
            t = threading.Thread(target=upstream_watcher, args=(upstream,), daemon=True)
            t.start()
            threads.append(t)

        # Wait for new data from any upstream node
        result_event.wait()
