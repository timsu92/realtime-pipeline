"""Which target argument each upstream feeds: subscribe order, `position`, holes."""

import contextlib
import unittest
from typing import Any

from realtime_pipeline import Node
from tests.harness import AnyNode, Recorder, Run, received, source, upstreams_of


def taken_by(name: str) -> str:
    """Pattern of the `ValueError` for a fixed slot occupied by the node `name`."""
    return rf"already taken by <Node\({name}, "


class TestSubscribeOrder(unittest.TestCase):
    def test_first_subscribed_upstream_is_the_first_argument(self):
        recorder = Recorder()
        node = Node[int, str, None](target=recorder.fixed(2), wait_on_no_upstream=True)
        node.subscribe_to(source(int, 1))
        node.subscribe_to(source(str, "a"))
        self.assertEqual(received(node, recorder), (1, "a"))

    def test_wrong_order_raises_type_error(self):
        node = Node[int, str, None](
            target=Recorder().fixed(2), wait_on_no_upstream=True
        )
        with self.assertRaises(TypeError):
            node.subscribe_to(source(str, "a"))

    def test_untyped_upstreams_fill_slots_in_order(self):
        recorder = Recorder()
        node = Node(target=lambda a, b: recorder(a, b), wait_on_no_upstream=True)
        node.subscribe_to(source(Any, "first"))
        node.subscribe_to(source(Any, "second"))
        self.assertEqual(received(node, recorder), ("first", "second"))


class TestTooManyUpstreams(unittest.TestCase):
    def test_more_upstreams_than_slots_raises_value_error(self):
        node = Node[int, None](target=Recorder().fixed(1), wait_on_no_upstream=True)
        node.subscribe_to(source(int))
        with self.assertRaises(ValueError):
            node.subscribe_to(source(int))

    def test_counted_from_the_target_signature(self):
        node = Node(target=lambda a: a, wait_on_no_upstream=True)
        node.subscribe_to(source(int))
        with self.assertRaises(ValueError):
            node.subscribe_to(source(int))

    def test_variadic_part_takes_any_number(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(source(int, 1))
        for value in "abc":
            node.subscribe_to(source(str, value))
        self.assertEqual(received(node, recorder), (1, "a", "b", "c"))

    def test_rejected_subscription_leaves_the_node_unchanged(self):
        node = Node[int, None](target=Recorder().fixed(1), wait_on_no_upstream=True)
        first = source(int)
        node.subscribe_to(first)
        extra = source(int)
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
        node.subscribe_to(source(int, 1))
        node.subscribe_to(source(str, "a"))  # the trailing str slot
        node.subscribe_to(source(str, "b"))  # "a" moves into the variadic part
        node.subscribe_to(source(int, 2))  # the trailing int slot
        self.assertEqual(received(node, recorder), (1, "a", "b", 2))

    def test_no_valid_assignment_raises_type_error(self):
        node = self.make(Recorder())
        node.subscribe_to(source(int))
        node.subscribe_to(source(str))
        node.subscribe_to(source(int))
        # (int, str, int, str): the last str fits neither the trailing int slot
        # nor, with the int before it, the variadic part.
        with self.assertRaises(TypeError):
            node.subscribe_to(source(str))

    def test_type_error_leaves_the_node_unchanged(self):
        recorder = Recorder()
        node = Node[int, str, None](target=recorder.fixed(2), wait_on_no_upstream=True)
        node.subscribe_to(source(int, 1))
        with self.assertRaises(TypeError):
            node.subscribe_to(source(int, 2))
        node.subscribe_to(source(str, "a"))
        self.assertEqual(received(node, recorder), (1, "a"))

    def test_with_the_check_off_assignment_uses_counts_only(self):
        recorder = Recorder()
        node = self.make(recorder, check_upstream_types="off")
        node.subscribe_to(source(int, 1))
        node.subscribe_to(source(str, "a"))
        node.subscribe_to(source(int, 2))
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
        node.subscribe_to(source(int, 3), position=2)
        node.subscribe_to(source(int, 1), position=0)
        node.subscribe_to(source(int, 2), position=1)
        self.assertEqual(received(node, recorder), (1, 2, 3))

    def test_negative_position_counts_from_the_end(self):
        recorder = Recorder()
        node = self.three_slots(recorder)
        node.subscribe_to(source(int, 3), position=-1)
        node.subscribe_to(source(int, 1), position=-3)
        node.subscribe_to(source(int, 2), position=-2)
        self.assertEqual(received(node, recorder), (1, 2, 3))

    def test_negative_position_reaches_trailing_slots_of_a_variadic_node(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], str, int, None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(source(int, 2), position=-1)
        node.subscribe_to(source(int, 1))  # fills the first hole
        node.subscribe_to(source(str, "a"))  # fills the remaining hole
        self.assertEqual(received(node, recorder), (1, "a", 2))

    def test_position_in_the_variadic_part_inserts(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(source(int, 1))
        node.subscribe_to(source(str, "b"))
        node.subscribe_to(source(str, "a"), position=1)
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
                node.subscribe_to(source(int, 1))
                node.subscribe_to(source(str, "b"))
                node.subscribe_to(source(str, "c"), position=position)
                node.subscribe_to(source(int, 2), position=-1)
                self.assertEqual(received(node, recorder), (1, "c", "b", 2))

    def test_position_right_after_a_variadic_part_appends_to_it(self):
        # Positions are [A, V, B, (int)]; 2 is B's fixed slot and the end of the
        # variadic part.
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], str, int, None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(source(int, 1))
        node.subscribe_to(source(str, "b"))
        node.subscribe_to(source(str, "v"), position=1)
        node.subscribe_to(source(str, "c"), position=2)
        node.subscribe_to(source(int, 2), position=-1)
        self.assertEqual(received(node, recorder), (1, "v", "c", "b", 2))

    def test_position_right_after_a_variadic_part_at_the_end_appends_to_it(self):
        # Nothing follows the variadic part, so the position right after its end
        # is one past the last: 0 for an empty node, 2 for [A, V].
        recorder = Recorder()
        node = Node[*tuple[str, ...], None](target=recorder, wait_on_no_upstream=True)
        node.subscribe_to(source(str, "a"), position=0)
        node.subscribe_to(source(str, "b"), position=1)
        self.assertEqual(received(node, recorder), ("a", "b"))

        recorder = Recorder()
        node = Node[int, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(source(int, 1))
        node.subscribe_to(source(str, "a"))
        node.subscribe_to(source(str, "c"), position=2)
        self.assertEqual(received(node, recorder), (1, "a", "c"))

    def test_negative_position_never_appends(self):
        # Like `list.insert`, -1 is the last position, so it inserts before V.
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(source(int, 1))
        node.subscribe_to(source(str, "b"))
        node.subscribe_to(source(str, "a"), position=-1)
        self.assertEqual(received(node, recorder), (1, "a", "b"))
        for position in (4, -4):
            with (
                self.subTest(position=position),
                self.assertRaisesRegex(
                    IndexError, rf"Position {position} is out of range"
                ),
            ):
                node.subscribe_to(source(str), position=position)

    def test_occupied_fixed_slot_raises_value_error(self):
        node = self.three_slots(Recorder())
        node.subscribe_to(source(int, name="occupant"), position=1)
        for position in (1, -2):
            with (
                self.subTest(position=position),
                self.assertRaisesRegex(ValueError, taken_by("occupant")),
            ):
                node.subscribe_to(source(int), position=position)

    def test_occupied_fixed_slot_outside_the_variadic_part_raises_value_error(self):
        # Positions are [A, (variadic: V), B, D]; 1 and 2 insert into the variadic
        # part, while A's leading slot and D's trailing slot stay taken.
        node = Node[int, *tuple[str, ...], str, int, None](
            target=Recorder(), wait_on_no_upstream=True
        )
        node.subscribe_to(source(int, name="A"))
        node.subscribe_to(source(str, name="B"))
        node.subscribe_to(source(int, name="D"))
        for position, occupant in ((0, "A"), (-3, "A"), (2, "D"), (-1, "D")):
            with (
                self.subTest(position=position),
                self.assertRaisesRegex(ValueError, taken_by(occupant)),
            ):
                node.subscribe_to(source(str), position=position)
        node.subscribe_to(source(str, name="V"), position=1)
        for position, occupant in ((0, "A"), (3, "D"), (-1, "D")):
            with (
                self.subTest(position=position, variadic="V"),
                self.assertRaisesRegex(ValueError, taken_by(occupant)),
            ):
                node.subscribe_to(source(str), position=position)

    def test_out_of_range_position_raises_index_error(self):
        node = self.three_slots(Recorder())
        for position in (3, -4):
            with (
                self.subTest(position=position),
                self.assertRaisesRegex(
                    IndexError, rf"Position {position} is out of range"
                ),
            ):
                node.subscribe_to(source(int), position=position)

    def test_wrong_type_at_position_raises_type_error(self):
        node = Node[int, str, None](
            target=Recorder().fixed(2), wait_on_no_upstream=True
        )
        with self.assertRaises(TypeError):
            node.subscribe_to(source(int), position=1)

    def test_position_applies_with_the_check_off(self):
        recorder = Recorder()
        node = self.three_slots(recorder, check_upstream_types="off")
        node.subscribe_to(source(int, 3), position=-1)
        node.subscribe_to(source(int, 1, name="first"))
        node.subscribe_to(source(int, 2))
        self.assertEqual(received(node, recorder), (1, 2, 3))
        with self.assertRaisesRegex(ValueError, taken_by("first")):
            node.subscribe_to(source(int), position=0)
        with self.assertRaisesRegex(IndexError, "Position 5 is out of range"):
            node.subscribe_to(source(int), position=5)


class TestUnsubscribe(unittest.TestCase):
    def test_fixed_slot_leaves_a_hole_that_is_filled_first(self):
        recorder = Recorder()
        node = Node[int, int, int, None](
            target=recorder.fixed(3), wait_on_no_upstream=True
        )
        first, second, third = source(int, 1), source(int, 2), source(int, 3)
        for up in (first, second, third):
            node.subscribe_to(up)
        node.unsubscribe_from(second)
        node.subscribe_to(source(int, 20))
        self.assertEqual(received(node, recorder), (1, 20, 3))

    def test_variadic_part_is_removed_without_a_hole(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream=True
        )
        node.subscribe_to(source(int, 1))
        middle = source(str, "a")
        node.subscribe_to(middle)
        node.subscribe_to(source(str, "b"))
        node.unsubscribe_from(middle)
        self.assertEqual(received(node, recorder), (1, "b"))

    def test_hole_keeps_its_position_with_the_check_off(self):
        recorder = Recorder()
        node = Node[int, int, None](
            target=recorder.fixed(2),
            wait_on_no_upstream=True,
            check_upstream_types="off",
        )
        first = source(int, 1)
        node.subscribe_to(first)
        node.subscribe_to(source(int, 2))
        node.unsubscribe_from(first)
        node.subscribe_to(source(int, 10))
        self.assertEqual(received(node, recorder), (10, 2))


class TestHolesAreMissingUpstreams(unittest.TestCase):
    def node_with_a_hole(self, recorder: Recorder, policy: Any) -> AnyNode:
        node = Node[int, int, None](
            target=recorder.fixed(2), wait_on_no_upstream=policy
        )
        first = source(int, 1)
        node.subscribe_to(first)
        node.subscribe_to(source(int, 2))
        node.unsubscribe_from(first)
        return node

    def test_error_raises(self):
        node = self.node_with_a_hole(Recorder(), "error")
        with Run(node, *upstreams_of(node)) as run:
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
                    Run(node, *upstreams_of(node)) as run,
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
        node.subscribe_to(source(int, 1))
        with Run(node, *upstreams_of(node)) as run:
            self.assertFalse(recorder.called.wait(0.2))
        self.assertEqual(run.errors, [])


if __name__ == "__main__":
    unittest.main()
