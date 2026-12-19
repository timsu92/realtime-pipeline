"""Running nodes in tests: sources, a recording target, and runs that clean up.

`Node` has no way to stop its thread, so a test that leaves its nodes running
leaves sources producing data and nodes type-checking it for the rest of the
suite. Enough of them starve the timing-sensitive tests of CPU, so every run here
parks the nodes it started when it is done.
"""

import itertools
import threading
import time
import unittest
from collections.abc import Callable
from typing import Any, NoReturn, Self

from realtime_pipeline import Node

AnyNode = Node[*tuple[Any, ...], Any]

_NEVER = threading.Event()


def _block_forever(*_: object) -> NoReturn:
    _NEVER.wait()
    raise AssertionError("_NEVER is never set")


def wait_until(
    condition: Callable[[], bool], timeout: float = 2.0, what: str = "a condition"
) -> None:
    """Polls `condition` every millisecond; raises `AssertionError` after `timeout`."""
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.001)


def wait_for_data(*nodes: AnyNode, after: int = 0, timeout: float = 2.0) -> None:
    """Waits until each of `nodes` has produced more than `after` data."""
    wait_until(
        lambda: all(node._produced_count > after for node in nodes),  # pyright: ignore[reportPrivateUsage]
        timeout,
        "an upstream to produce data",
    )


def park(*nodes: AnyNode) -> None:
    """Makes `nodes` idle without stopping their threads.

    Each node finishes the call to its target in progress and then blocks forever
    in the next one. A node overriding `run` blocks once its upstreams, parked as
    well, stop producing data.
    """
    for node in nodes:
        node.target = _block_forever


def source(
    output_type: Any = None, value: Any = None, name: str | None = None
) -> AnyNode:
    """A source emitting `value` every 10 ms, declaring `output_type` if given."""

    def produce() -> Any:
        time.sleep(0.01)
        return value

    factory = Node if output_type is None else Node[output_type]
    return factory(target=produce, wait_on_no_upstream="ignore", daemon=True, name=name)


def silent(output_type: Any, name: str | None = None) -> AnyNode:
    """A source subscribed like any other that never produces data."""

    def never() -> Any:
        _block_forever()

    return Node[output_type](
        target=never, wait_on_no_upstream="ignore", daemon=True, name=name
    )


def once(output_type: Any, value: Any, name: str | None = None) -> AnyNode:
    """A source producing `value` once and then nothing."""
    calls = itertools.count()

    def produce() -> Any:
        if next(calls):
            _block_forever()
        return value

    return Node[output_type](
        target=produce, wait_on_no_upstream="ignore", daemon=True, name=name
    )


class Recorder:
    """A target recording the arguments of every call."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.called = threading.Event()

    def __call__(self, *args: Any) -> None:
        self.calls.append(args)
        self.called.set()

    def fixed(self, count: int) -> Any:
        """A target taking exactly `count` positional parameters."""
        return {
            1: lambda a: self(a),
            2: lambda a, b: self(a, b),
            3: lambda a, b, c: self(a, b, c),
        }[count]


class Run:
    """Starts nodes and collects the exceptions raised in their threads.

    Leaving the `with` block parks every node it started. `wake`, if given, is set
    along with `failed` when a node raises.
    """

    def __init__(self, *nodes: AnyNode, wake: threading.Event | None = None) -> None:
        self.errors: list[BaseException] = []
        self.failed = threading.Event()
        self._wake = wake
        self._nodes: list[AnyNode] = []
        self._original_hook = threading.excepthook
        threading.excepthook = self._hook
        self.start(*nodes)

    def start(self, *nodes: AnyNode) -> None:
        for node in nodes:
            node.daemon = True
            node.start()
            self._nodes.append(node)

    def start_producing(self, *nodes: AnyNode, timeout: float = 2.0) -> None:
        """Starts `nodes` and waits until each has produced data."""
        self.start(*nodes)
        wait_for_data(*nodes, timeout=timeout)

    def wait_for(self, recorder: Recorder, timeout: float = 2.0) -> None:
        """Waits until `recorder` is called or a node raises."""
        wait_until(
            lambda: bool(recorder.calls or self.errors), timeout, "a call or an error"
        )

    def _hook(self, args: threading.ExceptHookArgs) -> None:
        if args.exc_value is not None:
            self.errors.append(args.exc_value)
        self.failed.set()
        if self._wake is not None:
            self._wake.set()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        threading.excepthook = self._original_hook
        park(*self._nodes)


def upstreams_of(node: AnyNode) -> list[AnyNode]:
    """The upstreams `node` is subscribed to, in order, without holes."""
    return [up for up in node._upstreams if up is not None]  # pyright: ignore[reportPrivateUsage]


def received(
    node: AnyNode, recorder: Recorder, timeout: float = 2.0
) -> tuple[Any, ...]:
    """Runs `node` and its upstreams and returns the first arguments its target got.

    The upstreams start first and `node` only once each has produced data, so
    under "ignore" none of them is passed over as not having produced any yet.
    """
    with Run() as run:
        run.start_producing(*upstreams_of(node))
        run.start(node)
        recorder.called.wait(timeout)
    if run.errors:
        raise run.errors[0]
    if not recorder.calls:
        raise AssertionError("the target was never called")
    return recorder.calls[0]


class PipelineRun:
    """Runs an untyped source emitting `value` through a chain of nodes into a recorder.

    `chain` receives the recorder target and returns the nodes after the source, in
    order. What the recorder receives and the exceptions raised in the nodes' threads
    are kept.
    """

    def __init__(
        self, value: Any, chain: Callable[[Callable[[Any], None]], list[AnyNode]]
    ):
        self.received: list[Any] = []
        self.errors: list[BaseException] = []
        self._event = threading.Event()
        self.nodes: list[AnyNode] = [source(value=value), *chain(self.record)]

    def record(self, datum: Any) -> None:
        self.received.append(datum)
        self._event.set()

    def run(self, timeout: float = 2.0) -> "PipelineRun":
        for upstream, downstream in itertools.pairwise(self.nodes):
            downstream.subscribe_to(upstream)
        with Run(wake=self._event) as run:
            self.errors = run.errors
            run.start(*self.nodes)
            self._event.wait(timeout)
        return self


def run_upstream_check(value: Any, expected: Any, **options: Any) -> PipelineRun:
    """Feeds `value` to a node expecting `expected` from its upstream."""
    return PipelineRun(
        value,
        lambda record: [
            Node[expected, None](target=record, wait_on_no_upstream=True, **options)
        ],
    ).run()


class UpstreamCheckCase(unittest.TestCase):
    """Asserts whether a datum passes the runtime check of a node's upstream slot."""

    def assertAccepted(self, value: Any, expected: Any, **options: Any) -> None:
        run = run_upstream_check(value, expected, **options)
        self.assertEqual(run.errors, [])
        self.assertEqual(run.received[:1], [value])

    def assertRejected(self, value: Any, expected: Any, **options: Any) -> None:
        run = run_upstream_check(value, expected, **options)
        self.assertEqual(run.received, [])
        self.assertEqual(len(run.errors), 1)
        self.assertIsInstance(run.errors[0], TypeError)
