"""`copy_from_upstream` / `copy_for_downstream`: opt-in deep copies between nodes."""

import queue
import threading
import time
import unittest
from collections.abc import Callable
from typing import Any, Self

from realtime_pipeline import Node
from tests.harness import AnyNode, Recorder, Run


def wait_until(condition: Callable[[], bool], timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("timed out")
        time.sleep(0.001)


class Tracked:
    """A datum that logs its value to `copies` every time it is deep-copied."""

    def __init__(self, value: int, copies: list[int]) -> None:
        self.value = value
        self.copies = copies

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        self.copies.append(self.value)
        return type(self)(self.value, self.copies)


class Feeder:
    """A source that produces exactly the items fed to it, and remembers them."""

    def __init__(self, **options: Any) -> None:
        self._items: queue.SimpleQueue[Any] = queue.SimpleQueue()
        self.produced: list[Any] = []
        self.node: AnyNode = Node(
            target=self._next, wait_on_no_upstream="ignore", **options
        )

    def _next(self) -> Any:
        item = self._items.get()
        self.produced.append(item)
        return item

    def feed(self, item: Any) -> None:
        """Produces `item` and waits until the node has stored it."""
        count = len(self.produced)
        self._items.put(item)
        wait_until(lambda: self.node._produced_count > count)  # pyright: ignore[reportPrivateUsage]


def sink(
    recorder: Recorder,
    then: Callable[[Any], object] = lambda _: None,
    **options: Any,
) -> AnyNode:
    """A downstream recording what it receives, then calling `then` on it."""

    def target(datum: Any) -> None:
        recorder(datum)
        then(datum)

    return Node(target=target, wait_on_no_upstream=True, **options)


def append_one(datum: Any) -> None:
    datum[0].append(1)


def wait_for_calls(*recorders: Recorder, count: int = 1) -> None:
    wait_until(lambda: all(len(r.calls) >= count for r in recorders))


class TestDefaults(unittest.TestCase):
    def test_both_options_are_off(self):
        node = Node(target=lambda: None, wait_on_no_upstream="ignore")
        self.assertIs(node.copy_from_upstream, False)
        self.assertIs(node.copy_for_downstream, False)


class TestSharedByDefault(unittest.TestCase):
    def test_every_downstream_receives_the_upstream_object(self):
        feeder, a, b = Feeder(), Recorder(), Recorder()
        nodes = [sink(a), sink(b)]
        for node in nodes:
            node.subscribe_to(feeder.node)
        with Run(feeder.node, *nodes):
            feeder.feed([[0]])
            wait_for_calls(a, b)
        self.assertIs(a.calls[0][0], feeder.produced[0])
        self.assertIs(b.calls[0][0], feeder.produced[0])

    def test_a_mutating_target_changes_what_the_others_see(self):
        feeder, a, b = Feeder(), Recorder(), Recorder()
        nodes = [sink(a, append_one), sink(b)]
        for node in nodes:
            node.subscribe_to(feeder.node)
        with Run(feeder.node, *nodes):
            feeder.feed([[0]])
            wait_for_calls(a, b)
        self.assertEqual(feeder.produced[0], [[0, 1]])
        self.assertEqual(b.calls[0][0], [[0, 1]])


class TestCopyFromUpstream(unittest.TestCase):
    def test_target_mutations_stay_inside_the_node(self):
        feeder, a, b = Feeder(), Recorder(), Recorder()
        nodes = [sink(a, append_one, copy_from_upstream=True), sink(b)]
        for node in nodes:
            node.subscribe_to(feeder.node)
        with Run(feeder.node, *nodes):
            feeder.feed([[0]])
            wait_for_calls(a, b)
        self.assertEqual(a.calls[0][0], [[0, 1]])
        self.assertIsNot(a.calls[0][0], feeder.produced[0])
        self.assertEqual(feeder.produced[0], [[0]])
        self.assertIs(b.calls[0][0], feeder.produced[0])
        self.assertEqual(b.calls[0][0], [[0]])

    def test_copies_with_deepcopy(self):
        copies: list[int] = []
        feeder, a = Feeder(), Recorder()
        node = sink(a, copy_from_upstream=True)
        node.subscribe_to(feeder.node)
        with Run(feeder.node, node):
            feeder.feed(Tracked(7, copies))
            wait_for_calls(a)
        self.assertEqual(copies, [7])
        self.assertEqual(a.calls[0][0].value, 7)

    def test_the_runtime_check_sees_the_copy(self):
        class CopiesAsText(Tracked):
            def __deepcopy__(self, memo: dict[int, Any]) -> Any:
                return "a copy"

        for copy_from_upstream, expected_errors in ((False, 0), (True, 1)):
            with self.subTest(copy_from_upstream=copy_from_upstream):
                feeder, a = Feeder(), Recorder()
                node = Node[Tracked, None](
                    target=a.fixed(1),
                    wait_on_no_upstream=True,
                    copy_from_upstream=copy_from_upstream,
                )
                node.subscribe_to(feeder.node)
                with Run(feeder.node, node) as run:
                    feeder.feed(CopiesAsText(0, []))
                    wait_until(lambda: bool(a.calls or run.errors))
                self.assertEqual(len(run.errors), expected_errors)
                self.assertTrue(all(isinstance(e, TypeError) for e in run.errors))


class TestCopyForDownstream(unittest.TestCase):
    def test_each_downstream_receives_its_own_copy(self):
        feeder, a, b = Feeder(copy_for_downstream=True), Recorder(), Recorder()
        nodes = [sink(a, append_one), sink(b)]
        for node in nodes:
            node.subscribe_to(feeder.node)
        with Run(feeder.node, *nodes):
            feeder.feed([[0]])
            wait_for_calls(a, b)
        received_a, received_b = a.calls[0][0], b.calls[0][0]
        self.assertIsNot(received_a, received_b)
        self.assertIsNot(received_a, feeder.produced[0])
        self.assertIsNot(received_b, feeder.produced[0])
        self.assertEqual(received_a, [[0, 1]])
        self.assertEqual(received_b, [[0]])
        self.assertEqual(feeder.produced[0], [[0]])

    def test_copies_with_deepcopy_once_per_downstream(self):
        copies: list[int] = []
        feeder, a, b = Feeder(copy_for_downstream=True), Recorder(), Recorder()
        nodes = [sink(a), sink(b)]
        for node in nodes:
            node.subscribe_to(feeder.node)
        with Run(feeder.node, *nodes):
            feeder.feed(Tracked(7, copies))
            wait_for_calls(a, b)
        self.assertEqual(copies, [7, 7])

    def test_discarded_data_is_not_copied(self):
        copies: list[int] = []
        gate = threading.Event()
        feeder, a = Feeder(copy_for_downstream=True), Recorder()
        node = sink(a, lambda _: gate.wait())
        node.subscribe_to(feeder.node)
        with Run(feeder.node, node):
            feeder.feed(Tracked(1, copies))
            wait_for_calls(a)
            # The downstream is busy, so it skips 2 and takes the newest, 3.
            feeder.feed(Tracked(2, copies))
            feeder.feed(Tracked(3, copies))
            gate.set()
            wait_for_calls(a, count=2)
        self.assertEqual([call[0].value for call in a.calls], [1, 3])
        self.assertEqual(copies, [1, 3])

    def test_with_copy_from_upstream_the_datum_is_copied_once(self):
        copies: list[int] = []
        feeder, a = Feeder(copy_for_downstream=True), Recorder()
        node = sink(a, copy_from_upstream=True)
        node.subscribe_to(feeder.node)
        with Run(feeder.node, node):
            feeder.feed(Tracked(7, copies))
            wait_for_calls(a)
        self.assertEqual(copies, [7])


if __name__ == "__main__":
    unittest.main()
