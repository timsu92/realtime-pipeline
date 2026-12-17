"""Nodes with a variadic part, optionally followed by trailing fixed slots.

pyright rejects a `*args` target for trailing fixed slots (see the #106 notes),
hence the `reportArgumentType` ignores on such targets.
"""

import time
import unittest
from typing import Unpack

from realtime_pipeline import MISSING, Missing, Node
from tests.test_slot_assignment import AnyNode, Recorder, Run, received, src


class Fan(Node[int, *tuple[str, ...], str, int, None]):
    """The spec's worked example, declared in a subclass's bases."""


class TestDeclarations(unittest.TestCase):
    def subscribe_worked_example(self, node: AnyNode) -> None:
        for tp, value in ((int, 1), (str, "a"), (str, "b"), (int, 2)):
            node.subscribe_to(src(tp, value))

    def test_subclass_bases_declare_the_variadic_part(self):
        recorder = Recorder()
        node = Fan(target=recorder, wait_on_no_upstream=True)  # pyright: ignore[reportArgumentType]
        self.subscribe_worked_example(node)
        self.assertEqual(received(node, recorder), (1, "a", "b", 2))

    def test_subclass_bases_check_types_at_subscribe(self):
        node = Fan(target=Recorder(), wait_on_no_upstream=True)  # pyright: ignore[reportArgumentType]
        node.subscribe_to(src(int))
        node.subscribe_to(src(str))
        node.subscribe_to(src(int))
        with self.assertRaises(TypeError):
            node.subscribe_to(src(str))

    def test_unpack_spelling_behaves_like_star(self):
        recorder = Recorder()
        node = Node[int, Unpack[tuple[str, ...]], str, int, None](  # noqa: UP044 (the spelling under test)
            target=recorder,  # pyright: ignore[reportArgumentType]
            wait_on_no_upstream=True,
        )
        self.subscribe_worked_example(node)
        self.assertEqual(received(node, recorder), (1, "a", "b", 2))

    def test_args_in_the_target_signature_is_the_variadic_part(self):
        recorder = Recorder()

        def target(a: int, *rest: str) -> None:
            recorder(a, *rest)

        node = Node(target=target, wait_on_no_upstream=True)
        node.subscribe_to(src(int, 1))
        for value in ("a", "b", "c"):
            node.subscribe_to(src(str, value))
        with self.assertRaises(TypeError):
            node.subscribe_to(src(int))
        self.assertEqual(received(node, recorder), (1, "a", "b", "c"))


class TestCountOnlyAssignment(unittest.TestCase):
    def test_fixed_slots_are_filled_before_the_variadic_part(self):
        recorder = Recorder()
        node = Node[
            int | Missing, *tuple[str, ...], str | Missing, int | Missing, None
        ](
            target=recorder,  # pyright: ignore[reportArgumentType]
            wait_on_no_upstream="ignore",
            check_upstream_types="off",
        )
        node.subscribe_to(src(str, "x"))
        node.subscribe_to(src(str, "y"))
        # With types ignored, the second upstream takes the trailing str slot,
        # not the variadic part, and only the trailing int slot is missing.
        self.assertEqual(received(node, recorder), ("x", "y", MISSING))

    def test_extra_upstreams_grow_the_variadic_part(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], str, int, None](
            target=recorder,  # pyright: ignore[reportArgumentType]
            wait_on_no_upstream=True,
            check_upstream_types="off",
        )
        for value in (1, 2, 3, 4, 5):
            node.subscribe_to(src(int, value))
        self.assertEqual(received(node, recorder), (1, 2, 3, 4, 5))


class TestRuntimeCheck(unittest.TestCase):
    def run_until_called_or_failed(
        self, node: AnyNode, recorder: Recorder, *upstreams: AnyNode
    ) -> list[BaseException]:
        with Run(node, *upstreams) as run:
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and not (recorder.calls or run.errors):
                time.sleep(0.01)
        return run.errors

    def test_every_variadic_argument_is_checked(self):
        for level in ("first", "all"):
            with self.subTest(level=level):
                recorder = Recorder()
                node = Node[int, *tuple[str, ...], None](
                    target=recorder,
                    wait_on_no_upstream=True,
                    check_upstream_types=level,
                )
                # The third upstream declares `str` but produces an int.
                upstreams = [src(int, 1), src(str, "a"), src(str, 2)]
                for up in upstreams:
                    node.subscribe_to(up)
                errors = self.run_until_called_or_failed(node, recorder, *upstreams)
                self.assertEqual(recorder.calls, [])
                self.assertIsInstance(errors[0], TypeError)

    def test_trailing_slot_after_the_variadic_part_is_checked(self):
        recorder = Recorder()
        node = Node[int, *tuple[str, ...], int, None](
            target=recorder,  # pyright: ignore[reportArgumentType]
            wait_on_no_upstream=True,
        )
        # The last upstream declares `int` but produces a str.
        upstreams = [src(int, 1), src(str, "a"), src(int, "b")]
        for up in upstreams:
            node.subscribe_to(up)
        errors = self.run_until_called_or_failed(node, recorder, *upstreams)
        self.assertEqual(recorder.calls, [])
        self.assertIsInstance(errors[0], TypeError)


if __name__ == "__main__":
    unittest.main()
