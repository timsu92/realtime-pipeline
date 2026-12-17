"""Runtime checks of PEP 646 tuples such as `tuple[int, *tuple[str, ...]]`."""

import unittest
from typing import Any, Unpack

from realtime_pipeline import Node
from tests.test_check_options import PipelineRun


def run_upstream_check(value: Any, expected: Any, **options: Any) -> PipelineRun:
    """Feeds `value` to a node expecting `expected` from its upstream."""
    return PipelineRun(
        value,
        lambda record: [
            Node[expected, None](target=record, wait_on_no_upstream=True, **options)
        ],
    ).run()


class UpstreamCheckCase(unittest.TestCase):
    def assertAccepted(self, value: Any, expected: Any, **options: Any) -> None:
        run = run_upstream_check(value, expected, **options)
        self.assertEqual(run.errors, [])
        self.assertEqual(run.received[:1], [value])

    def assertRejected(self, value: Any, expected: Any, **options: Any) -> None:
        run = run_upstream_check(value, expected, **options)
        self.assertEqual(run.received, [])
        self.assertEqual(len(run.errors), 1)
        self.assertIsInstance(run.errors[0], TypeError)


class TestUnpackedTupleUpstream(UpstreamCheckCase):
    def test_accepts_fixed_prefix_then_unbounded_strs(self):
        self.assertAccepted((1, "a", "b"), tuple[int, *tuple[str, ...]])

    def test_rejects_a_wrong_item_in_the_unbounded_part(self):
        self.assertRejected((1, 2), tuple[int, *tuple[str, ...]])

    def test_unpack_spelling_behaves_the_same(self):
        expected = tuple[int, Unpack[tuple[str, ...]]]  # noqa: UP044 (the spelling under test)
        self.assertAccepted((1, "a", "b"), expected)
        self.assertRejected((1, 2), expected)

    def test_accepts_an_empty_unbounded_part(self):
        self.assertAccepted((1,), tuple[int, *tuple[str, ...]])

    def test_rejects_too_few_items_for_the_fixed_positions(self):
        self.assertRejected(("a",), tuple[*tuple[str, ...], int, int])

    def test_checks_fixed_items_after_the_unbounded_part(self):
        expected = tuple[int, *tuple[str, ...], float]
        self.assertAccepted((1, "a", "b", 2.0), expected)
        self.assertRejected((1, "a", "b", "c"), expected)

    def test_rejects_a_non_tuple(self):
        self.assertRejected([1, "a"], tuple[int, *tuple[str, ...]])

    def test_unpacked_fixed_tuple_counts_as_fixed_positions(self):
        expected = tuple[int, *tuple[str, bytes]]
        self.assertAccepted((1, "a", b"b"), expected)
        self.assertRejected((1, "a", b"b", b"c"), expected)
        self.assertRejected((1, "a", "b"), expected)


class TestNestedUnpackedTuple(UpstreamCheckCase):
    def test_accepts_inside_a_list(self):
        self.assertAccepted([(1, "a", "b")], list[tuple[int, *tuple[str, ...]]])

    def test_rejects_inside_a_list(self):
        self.assertRejected([(1, 2)], list[tuple[int, *tuple[str, ...]]])


class TestCheckLevel(UpstreamCheckCase):
    """Fixed positions are always checked; the unbounded part follows the level."""

    expected = tuple[int, *tuple[str, ...], float]

    def test_first_skips_unbounded_items_after_the_first(self):
        value = (1, "a", 2, 3.0)
        self.assertAccepted(value, self.expected, check_upstream_types="first")

    def test_all_checks_every_unbounded_item(self):
        value = (1, "a", 2, 3.0)
        self.assertRejected(value, self.expected, check_upstream_types="all")

    def test_first_checks_the_first_unbounded_item(self):
        value = (1, 2, "a", 3.0)
        self.assertRejected(value, self.expected, check_upstream_types="first")

    def test_first_still_checks_every_fixed_position(self):
        self.assertRejected((1, "a", "b"), self.expected, check_upstream_types="first")
        self.assertRejected(
            ("x", "a", 3.0), self.expected, check_upstream_types="first"
        )

    def test_downstream_check_uses_the_checker_too(self):
        run = PipelineRun(
            (1, "a", 2),
            lambda record: [
                Node[Any, tuple[int, *tuple[str, ...]]](
                    target=lambda datum: datum,
                    wait_on_no_upstream=True,
                    check_downstream_type="all",
                ),
                Node(target=record, wait_on_no_upstream=True),
            ],
        ).run()
        self.assertEqual(run.received, [])
        self.assertEqual(len(run.errors), 1)
        self.assertIsInstance(run.errors[0], TypeError)


if __name__ == "__main__":
    unittest.main()
