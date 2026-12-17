"""Which target argument each upstream feeds: subscribe order, `position`, holes."""

import contextlib
import threading
import time
import unittest
from typing import Any, Self

from realtime_pipeline import Node
from tests.parking import park

AnyNode = Node[*tuple[Any, ...], Any]


def source(output_type: Any, value: Any = None, name: str | None = None) -> AnyNode:
    """A typed source emitting `value` every 10 ms."""

    def produce() -> Any:
        time.sleep(0.01)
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

    Leaving the `with` block parks every node it started.
    """

    def __init__(self, *nodes: AnyNode) -> None:
        self.errors: list[BaseException] = []
        self.failed = threading.Event()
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
        deadline = time.monotonic() + timeout
        while any(node._produced_count == 0 for node in nodes):  # pyright: ignore[reportPrivateUsage]
            if time.monotonic() > deadline:
                raise AssertionError("an upstream produced no data")
            time.sleep(0.001)

    def _hook(self, args: threading.ExceptHookArgs) -> None:
        if args.exc_value is not None:
            self.errors.append(args.exc_value)
        self.failed.set()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        threading.excepthook = self._original_hook
        park(*self._nodes)


def received(
    node: AnyNode, recorder: Recorder, timeout: float = 2.0
) -> tuple[Any, ...]:
    """Runs `node` and its upstreams and returns the first arguments its target got.

    The upstreams start first and `node` only once each has produced data, so
    under "ignore" none of them is passed over as not having produced any yet.
    """
    with Run() as run:
        run.start_producing(*_upstreams(node))
        run.start(node)
        recorder.called.wait(timeout)
    if run.errors:
        raise run.errors[0]
    if not recorder.calls:
        raise AssertionError("the target was never called")
    return recorder.calls[0]


def _upstreams(node: AnyNode) -> list[AnyNode]:
    # Upstreams are the nodes whose downstream positions include `node`.
    return [up for up in _ALL_SOURCES if node in up._last_downstream_gots]  # pyright: ignore[reportPrivateUsage]


_ALL_SOURCES: list[AnyNode] = []


def tracked(node: AnyNode) -> AnyNode:
    _ALL_SOURCES.append(node)
    return node


def src(output_type: Any, value: Any = None, name: str | None = None) -> AnyNode:
    return tracked(source(output_type, value, name))


def taken_by(name: str) -> str:
    """Pattern of the `ValueError` for a fixed slot occupied by the node `name`."""
    return rf"already taken by <Node\({name}, "


class TestSubscribeOrder(unittest.TestCase):
    def test_first_subscribed_upstream_is_the_first_argument(self):
        recorder = Recorder()
        node = Node[int, str, None](target=recorder.fixed(2), wait_on_no_upstream=True)
        node.subscribe_to(src(int, 1))
        node.subscribe_to(src(str, "a"))
        self.assertEqual(received(node, recorder), (1, "a"))

    def test_wrong_order_raises_type_error(self):
        node = Node[int, str, None](
            target=Recorder().fixed(2), wait_on_no_upstream=True
        )
        with self.assertRaises(TypeError):
            node.subscribe_to(src(str, "a"))

    def test_untyped_upstreams_fill_slots_in_order(self):
        recorder = Recorder()
        node = Node(target=lambda a, b: recorder(a, b), wait_on_no_upstream=True)
        node.subscribe_to(src(Any, "first"))
        node.subscribe_to(src(Any, "second"))
        self.assertEqual(received(node, recorder), ("first", "second"))


class TestTooManyUpstreams(unittest.TestCase):
    def test_more_upstreams_than_slots_raises_value_error(self):
        node = Node[int, None](target=Recorder().fixed(1), wait_on_no_upstream=True)
        node.subscribe_to(src(int))
        with self.assertRaises(ValueError):
            node.subscribe_to(src(int))

    def test_counted_from_the_target_signature(self):
        node = Node(target=lambda a: a, wait_on_no_upstream=True)
        node.subscribe_to(src(int))
        with self.assertRaises(ValueError):
            node.subscribe_to(src(int))

    def test_variadic_part_takes_any_number(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(src(int, 1))
        for value in "abc":
            node.subscribe_to(src(str, value))
        self.assertEqual(received(node, recorder), (1, "a", "b", "c"))

    def test_rejected_subscription_leaves_the_node_unchanged(self):
        node = Node[int, None](target=Recorder().fixed(1), wait_on_no_upstream=True)
        first = src(int)
        node.subscribe_to(first)
        extra = src(int)
        with self.assertRaises(ValueError):
            node.subscribe_to(extra)
        self.assertNotIn(node, extra._last_downstream_gots)  # pyright: ignore[reportPrivateUsage]
        node.unsubscribe_from(first)
        node.subscribe_to(extra)


class TestAssignment(unittest.TestCase):
    """`Node[int, *tuple[str, ...], str, int, None]`, as in the spec's worked example."""

    def make(self, recorder: Recorder, **options: Any) -> AnyNode:
        return Node[int, *tuple[str, ...], str, int, None](
            target=recorder, wait_on_no_upstream=True, **options
        )

    def test_worked_example_assigns_fixed_slots_first(self):
        recorder = Recorder()
        node = self.make(recorder)
        node.subscribe_to(src(int, 1))
        node.subscribe_to(src(str, "a"))  # the trailing str slot
        node.subscribe_to(src(str, "b"))  # "a" moves into the variadic part
        node.subscribe_to(src(int, 2))  # the trailing int slot
        self.assertEqual(received(node, recorder), (1, "a", "b", 2))

    def test_no_valid_assignment_raises_type_error(self):
        node = self.make(Recorder())
        node.subscribe_to(src(int))
        node.subscribe_to(src(str))
        node.subscribe_to(src(int))
        # (int, str, int, str): the last str fits neither the trailing int slot
        # nor, with the int before it, the variadic part.
        with self.assertRaises(TypeError):
            node.subscribe_to(src(str))

    def test_type_error_leaves_the_node_unchanged(self):
        recorder = Recorder()
        node = Node[int, str, None](target=recorder.fixed(2), wait_on_no_upstream=True)
        node.subscribe_to(src(int, 1))
        with self.assertRaises(TypeError):
            node.subscribe_to(src(int, 2))
        node.subscribe_to(src(str, "a"))
        self.assertEqual(received(node, recorder), (1, "a"))

    def test_with_the_check_off_assignment_uses_counts_only(self):
        recorder = Recorder()
        node = self.make(recorder, check_upstream_types="off")
        node.subscribe_to(src(int, 1))
        node.subscribe_to(src(str, "a"))
        node.subscribe_to(src(int, 2))
        # Types are not compared, so the wrong order is accepted and runs.
        self.assertEqual(received(node, recorder), (1, "a", 2))


class TestPosition(unittest.TestCase):
    def three_slots(self, recorder: Recorder, **options: Any) -> AnyNode:
        return Node[int, int, int, None](
            target=recorder.fixed(3), wait_on_no_upstream=True, **options
        )

    def test_position_places_an_upstream_in_a_fixed_slot(self):
        recorder = Recorder()
        node = self.three_slots(recorder)
        node.subscribe_to(src(int, 3), position=2)
        node.subscribe_to(src(int, 1), position=0)
        node.subscribe_to(src(int, 2), position=1)
        self.assertEqual(received(node, recorder), (1, 2, 3))

    def test_negative_position_counts_from_the_end(self):
        recorder = Recorder()
        node = self.three_slots(recorder)
        node.subscribe_to(src(int, 3), position=-1)
        node.subscribe_to(src(int, 1), position=-3)
        node.subscribe_to(src(int, 2), position=-2)
        self.assertEqual(received(node, recorder), (1, 2, 3))

    def test_negative_position_reaches_trailing_slots_of_a_variadic_node(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], str, int, None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(src(int, 2), position=-1)
        node.subscribe_to(src(int, 1))  # fills the first hole
        node.subscribe_to(src(str, "a"))  # fills the remaining hole
        self.assertEqual(received(node, recorder), (1, "a", 2))

    def test_position_in_the_variadic_part_inserts(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(src(int, 1))
        node.subscribe_to(src(str, "b"))
        node.subscribe_to(src(str, "a"), position=1)
        self.assertEqual(received(node, recorder), (1, "a", "b"))

    def test_position_right_after_an_empty_variadic_part_inserts_into_it(self):
        # [A, B] with B in the trailing str slot: positions are [A, B, (int)], and
        # 1 (= -2) is both B's fixed slot and the end of the empty variadic part.
        for position in (1, -2):
            with self.subTest(position=position):
                recorder = Recorder()
                node = Node[int, *tuple[str, ...], str, int, None](
                    target=recorder, wait_on_no_upstream=True
                )
                node.subscribe_to(src(int, 1))
                node.subscribe_to(src(str, "b"))
                node.subscribe_to(src(str, "c"), position=position)
                node.subscribe_to(src(int, 2), position=-1)
                self.assertEqual(received(node, recorder), (1, "c", "b", 2))

    def test_position_right_after_a_variadic_part_appends_to_it(self):
        # Positions are [A, V, B, (int)]; 2 is B's fixed slot and the end of the
        # variadic part.
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], str, int, None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(src(int, 1))
        node.subscribe_to(src(str, "b"))
        node.subscribe_to(src(str, "v"), position=1)
        node.subscribe_to(src(str, "c"), position=2)
        node.subscribe_to(src(int, 2), position=-1)
        self.assertEqual(received(node, recorder), (1, "v", "c", "b", 2))

    def test_occupied_fixed_slot_raises_value_error(self):
        node = self.three_slots(Recorder())
        node.subscribe_to(src(int, name="occupant"), position=1)
        for position in (1, -2):
            with (
                self.subTest(position=position),
                self.assertRaisesRegex(ValueError, taken_by("occupant")),
            ):
                node.subscribe_to(src(int), position=position)

    def test_occupied_fixed_slot_outside_the_variadic_part_raises_value_error(self):
        # Positions are [A, (variadic: V), B, D]; 1 and 2 insert into the variadic
        # part, while A's leading slot and D's trailing slot stay taken.
        node = Node[int, *tuple[str, ...], str, int, None](
            target=Recorder(), wait_on_no_upstream=True
        )
        node.subscribe_to(src(int, name="A"))
        node.subscribe_to(src(str, name="B"))
        node.subscribe_to(src(int, name="D"))
        for position, occupant in ((0, "A"), (-3, "A"), (2, "D"), (-1, "D")):
            with (
                self.subTest(position=position),
                self.assertRaisesRegex(ValueError, taken_by(occupant)),
            ):
                node.subscribe_to(src(str), position=position)
        node.subscribe_to(src(str, name="V"), position=1)
        for position, occupant in ((0, "A"), (3, "D"), (-1, "D")):
            with (
                self.subTest(position=position, variadic="V"),
                self.assertRaisesRegex(ValueError, taken_by(occupant)),
            ):
                node.subscribe_to(src(str), position=position)

    def test_out_of_range_position_raises_index_error(self):
        node = self.three_slots(Recorder())
        for position in (3, -4):
            with (
                self.subTest(position=position),
                self.assertRaisesRegex(
                    IndexError, rf"Position {position} is out of range"
                ),
            ):
                node.subscribe_to(src(int), position=position)

    def test_wrong_type_at_position_raises_type_error(self):
        node = Node[int, str, None](
            target=Recorder().fixed(2), wait_on_no_upstream=True
        )
        with self.assertRaises(TypeError):
            node.subscribe_to(src(int), position=1)

    def test_position_applies_with_the_check_off(self):
        recorder = Recorder()
        node = self.three_slots(recorder, check_upstream_types="off")
        node.subscribe_to(src(int, 3), position=-1)
        node.subscribe_to(src(int, 1, name="first"))
        node.subscribe_to(src(int, 2))
        self.assertEqual(received(node, recorder), (1, 2, 3))
        with self.assertRaisesRegex(ValueError, taken_by("first")):
            node.subscribe_to(src(int), position=0)
        with self.assertRaisesRegex(IndexError, "Position 5 is out of range"):
            node.subscribe_to(src(int), position=5)


class TestUnsubscribe(unittest.TestCase):
    def test_fixed_slot_leaves_a_hole_that_is_filled_first(self):
        recorder = Recorder()
        node = Node[int, int, int, None](
            target=recorder.fixed(3), wait_on_no_upstream=True
        )
        first, second, third = src(int, 1), src(int, 2), src(int, 3)
        for up in (first, second, third):
            node.subscribe_to(up)
        node.unsubscribe_from(second)
        node.subscribe_to(src(int, 20))
        self.assertEqual(received(node, recorder), (1, 20, 3))

    def test_variadic_part_is_removed_without_a_hole(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(src(int, 1))
        middle = src(str, "a")
        node.subscribe_to(middle)
        node.subscribe_to(src(str, "b"))
        node.unsubscribe_from(middle)
        self.assertEqual(received(node, recorder), (1, "b"))

    def test_hole_keeps_its_position_with_the_check_off(self):
        recorder = Recorder()
        node = Node[int, int, None](
            target=recorder.fixed(2),
            wait_on_no_upstream=True,
            check_upstream_types="off",
        )
        first = src(int, 1)
        node.subscribe_to(first)
        node.subscribe_to(src(int, 2))
        node.unsubscribe_from(first)
        node.subscribe_to(src(int, 10))
        self.assertEqual(received(node, recorder), (10, 2))


class TestHolesAreMissingUpstreams(unittest.TestCase):
    def node_with_a_hole(self, recorder: Recorder, policy: Any) -> AnyNode:
        node = Node[int, int, None](
            target=recorder.fixed(2), wait_on_no_upstream=policy
        )
        first = src(int, 1)
        node.subscribe_to(first)
        node.subscribe_to(src(int, 2))
        node.unsubscribe_from(first)
        return node

    def test_error_raises(self):
        node = self.node_with_a_hole(Recorder(), "error")
        with Run(node, *_upstreams(node)) as run:
            run.failed.wait(2.0)
        self.assertEqual(len(run.errors), 1)
        self.assertIsInstance(run.errors[0], ValueError)

    def test_waiting_policies_wait_until_the_hole_is_filled(self):
        for policy in (True, "warn_once", "warn_always"):
            with self.subTest(policy=policy):
                recorder = Recorder()
                node = self.node_with_a_hole(recorder, policy)
                with (
                    contextlib.nullcontext()
                    if policy is True
                    else self.assertLogs("realtime_pipeline", "WARNING"),
                    Run(node, *_upstreams(node)) as run,
                ):
                    self.assertFalse(recorder.called.wait(0.2))
                    filler = source(int, 10)
                    node.subscribe_to(filler)
                    run.start(filler)
                    self.assertTrue(recorder.called.wait(2.0))
                self.assertEqual(run.errors, [])
                self.assertEqual(recorder.calls[0], (10, 2))

    def test_unreached_fixed_slot_waits_like_a_hole(self):
        recorder = Recorder()
        node = Node[int, int, None](target=recorder.fixed(2), wait_on_no_upstream=True)
        node.subscribe_to(src(int, 1))
        with Run(node, *_upstreams(node)) as run:
            self.assertFalse(recorder.called.wait(0.2))
        self.assertEqual(run.errors, [])


if __name__ == "__main__":
    unittest.main()
