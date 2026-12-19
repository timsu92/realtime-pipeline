"""`copy_from_upstream` / `copy_for_downstream`: opt-in deep copies between nodes."""

import queue
import threading
import unittest
from collections.abc import Callable
from typing import Any, Self

from realtime_pipeline import Node
from tests.harness import AnyNode, Recorder, Run, wait_for_data, wait_until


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
        wait_for_data(self.node, after=count)


class Sink:
    """A downstream recording what it receives, then calling `then` on it."""

    def __init__(
        self, then: Callable[[Any], object] = lambda _: None, **options: Any
    ) -> None:
        self.recorder = Recorder()

        def target(datum: Any) -> None:
            self.recorder(datum)
            then(datum)

        self.node: AnyNode = Node(target=target, wait_on_no_upstream=True, **options)

    @property
    def received(self) -> list[Any]:
        return [call[0] for call in self.recorder.calls]


def wait_for_calls(*sinks: Sink, count: int = 1) -> None:
    wait_until(lambda: all(len(sink.received) >= count for sink in sinks))


def deliver(item: Any, feeder: Feeder, *sinks: Sink) -> None:
    """Subscribes `sinks` to `feeder`, feeds `item` and waits until each has it."""
    for sink in sinks:
        sink.node.subscribe_to(feeder.node)
    with Run(feeder.node, *(sink.node for sink in sinks)):
        feeder.feed(item)
        wait_for_calls(*sinks)


def append_one(datum: Any) -> None:
    datum[0].append(1)


class TestDefaults(unittest.TestCase):
    def test_both_options_are_off(self):
        node = Node(target=lambda: None, wait_on_no_upstream="ignore")
        self.assertIs(node.copy_from_upstream, False)
        self.assertIs(node.copy_for_downstream, False)


class TestSharedByDefault(unittest.TestCase):
    def test_every_downstream_receives_the_upstream_object(self):
        feeder, a, b = Feeder(), Sink(), Sink()
        deliver([[0]], feeder, a, b)
        self.assertIs(a.received[0], feeder.produced[0])
        self.assertIs(b.received[0], feeder.produced[0])

    def test_a_mutating_target_changes_what_the_others_see(self):
        feeder, a, b = Feeder(), Sink(append_one), Sink()
        deliver([[0]], feeder, a, b)
        self.assertEqual(feeder.produced[0], [[0, 1]])
        self.assertEqual(b.received[0], [[0, 1]])


class TestCopyFromUpstream(unittest.TestCase):
    def test_target_mutations_stay_inside_the_node(self):
        feeder, a, b = Feeder(), Sink(append_one, copy_from_upstream=True), Sink()
        deliver([[0]], feeder, a, b)
        self.assertEqual(a.received[0], [[0, 1]])
        self.assertIsNot(a.received[0], feeder.produced[0])
        self.assertEqual(feeder.produced[0], [[0]])
        self.assertIs(b.received[0], feeder.produced[0])
        self.assertEqual(b.received[0], [[0]])

    def test_copies_with_deepcopy(self):
        copies: list[int] = []
        feeder, a = Feeder(), Sink(copy_from_upstream=True)
        deliver(Tracked(7, copies), feeder, a)
        self.assertEqual(copies, [7])
        self.assertEqual(a.received[0].value, 7)

    def test_the_runtime_check_sees_the_copy(self):
        class CopiesAsText(Tracked):
            def __deepcopy__(self, memo: dict[int, Any]) -> Any:
                return "a copy"

        for copy_from_upstream, expected_errors in ((False, 0), (True, 1)):
            with self.subTest(copy_from_upstream=copy_from_upstream):
                feeder, recorder = Feeder(), Recorder()
                node = Node[Tracked, None](
                    target=recorder.fixed(1),
                    wait_on_no_upstream=True,
                    copy_from_upstream=copy_from_upstream,
                )
                node.subscribe_to(feeder.node)
                with Run(feeder.node, node) as run:
                    feeder.feed(CopiesAsText(0, []))
                    run.wait_for(recorder)
                self.assertEqual(len(run.errors), expected_errors)
                self.assertTrue(all(isinstance(e, TypeError) for e in run.errors))


class TestCopyForDownstream(unittest.TestCase):
    def test_each_downstream_receives_its_own_copy(self):
        feeder, a, b = Feeder(copy_for_downstream=True), Sink(append_one), Sink()
        deliver([[0]], feeder, a, b)
        received_a, received_b = a.received[0], b.received[0]
        self.assertIsNot(received_a, received_b)
        self.assertIsNot(received_a, feeder.produced[0])
        self.assertIsNot(received_b, feeder.produced[0])
        self.assertEqual(received_a, [[0, 1]])
        self.assertEqual(received_b, [[0]])
        self.assertEqual(feeder.produced[0], [[0]])

    def test_copies_with_deepcopy_once_per_downstream(self):
        copies: list[int] = []
        feeder, a, b = Feeder(copy_for_downstream=True), Sink(), Sink()
        deliver(Tracked(7, copies), feeder, a, b)
        self.assertEqual(copies, [7, 7])

    def test_discarded_data_is_not_copied(self):
        copies: list[int] = []
        gate = threading.Event()
        feeder, a = Feeder(copy_for_downstream=True), Sink(lambda _: gate.wait())
        a.node.subscribe_to(feeder.node)
        with Run(feeder.node, a.node):
            feeder.feed(Tracked(1, copies))
            wait_for_calls(a)
            # The downstream is busy, so it skips 2 and takes the newest, 3.
            feeder.feed(Tracked(2, copies))
            feeder.feed(Tracked(3, copies))
            gate.set()
            wait_for_calls(a, count=2)
        self.assertEqual([datum.value for datum in a.received], [1, 3])
        self.assertEqual(copies, [1, 3])

    def test_with_copy_from_upstream_the_datum_is_copied_once(self):
        copies: list[int] = []
        feeder = Feeder(copy_for_downstream=True)
        a = Sink(copy_from_upstream=True)
        deliver(Tracked(7, copies), feeder, a)
        self.assertEqual(copies, [7])


if __name__ == "__main__":
    unittest.main()
