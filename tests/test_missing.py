"""`wait_on_no_upstream="ignore"` passes `MISSING` for every empty slot."""

import threading
import time
import unittest
from typing import Any, NoReturn

import realtime_pipeline
from realtime_pipeline import MISSING, Missing, Node
from tests.harness import Recorder, Run, received, silent, source


class TestSentinel(unittest.TestCase):
    def test_exported_from_the_package_root(self):
        self.assertIn("Missing", realtime_pipeline.__all__)
        self.assertIn("MISSING", realtime_pipeline.__all__)
        self.assertIsInstance(MISSING, Missing)

    def test_is_not_none(self):
        self.assertIsNot(MISSING, None)
        self.assertNotEqual(MISSING, None)
        self.assertEqual(repr(MISSING), "MISSING")

    def test_is_a_singleton(self):
        self.assertIs(Missing(), MISSING)


def first_call(node: Node[*tuple[Any, ...], Any], recorder: Recorder) -> Any:
    """Runs a node without upstreams and returns the first arguments its target got."""
    with Run(node) as run:
        recorder.called.wait(2.0)
    if run.errors:
        raise run.errors[0]
    return recorder.calls[0]


class TestAllSlotsEmpty(unittest.TestCase):
    def test_every_slot_receives_missing_at_the_current_time(self):
        recorder = Recorder()
        stamps: list[float] = []
        node = Node(target=recorder.fixed(2), wait_on_no_upstream="ignore")
        original = node._after_target  # pyright: ignore[reportPrivateUsage]

        def after(result: Any, timestamp: float) -> None:
            stamps.append(timestamp)
            original(result, timestamp)

        node._after_target = after  # pyright: ignore[reportPrivateUsage]
        before = time.time()
        self.assertEqual(first_call(node, recorder), (MISSING, MISSING))
        time.sleep(0.05)
        self.assertGreaterEqual(stamps[0], before)
        self.assertLessEqual(stamps[0], time.time())

    def test_typed_slots_receive_missing(self):
        recorder = Recorder()
        node = Node[int | Missing, str | Missing, None](
            target=recorder.fixed(2), wait_on_no_upstream="ignore"
        )
        self.assertEqual(first_call(node, recorder), (MISSING, MISSING))

    def test_variadic_part_receives_nothing(self):
        recorder = Recorder()
        node = Node[int | Missing, *tuple[str, ...], None](
            target=recorder, wait_on_no_upstream="ignore"
        )
        self.assertEqual(first_call(node, recorder), (MISSING,))

    def test_node_without_slots_is_called_without_arguments(self):
        recorder = Recorder()
        node = Node[None](target=lambda: recorder(), wait_on_no_upstream="ignore")
        self.assertEqual(first_call(node, recorder), ())


class TestSomeSlotsEmpty(unittest.TestCase):
    def test_unreached_fixed_slots_receive_missing(self):
        recorder = Recorder()
        node = Node[int | Missing, str | Missing, None](
            target=recorder.fixed(2), wait_on_no_upstream="ignore"
        )
        node.subscribe_to(source(int, 1))
        self.assertEqual(received(node, recorder), (1, MISSING))

    def test_hole_receives_missing_in_its_position(self):
        recorder = Recorder()
        node = Node[int | Missing, str | Missing, None](
            target=recorder.fixed(2), wait_on_no_upstream="ignore"
        )
        first = source(int, 1)
        node.subscribe_to(first)
        node.subscribe_to(source(str, "a"))
        node.unsubscribe_from(first)
        self.assertEqual(received(node, recorder), (MISSING, "a"))

    def test_worked_example(self):
        """The spec's `Node[int, *tuple[str, ...], str, int, None]` subscribed `int, str, str, int`.

        The variadic part never receives `MISSING`: it grows only once the trailing
        fixed slots it would push to the right are reached.
        """
        steps = [
            ([(int, 1)], (1, MISSING, MISSING)),
            ([(int, 1), (str, "a")], (1, "a", MISSING)),
            ([(int, 1), (str, "a"), (str, "b")], (1, "a", "b", MISSING)),
            ([(int, 1), (str, "a"), (str, "b"), (int, 2)], (1, "a", "b", 2)),
        ]
        for upstreams, expected in steps:
            with self.subTest(upstreams=upstreams):
                recorder = Recorder()
                node = Node[
                    int | Missing,
                    *tuple[str | Missing, ...],
                    str | Missing,
                    int | Missing,
                    None,
                ](
                    # pyright rejects trailing fixed slots fed by `*args` (see #106 notes)
                    target=recorder,  # pyright: ignore[reportArgumentType]
                    wait_on_no_upstream="ignore",
                )
                for tp, value in upstreams:
                    node.subscribe_to(source(tp, value))
                self.assertEqual(received(node, recorder), expected)

    def test_upstream_producing_none_is_not_missing(self):
        recorder = Recorder()
        node = Node[None | Missing, None | Missing, None](
            target=recorder.fixed(2), wait_on_no_upstream="ignore"
        )
        node.subscribe_to(source(type(None), None))
        self.assertEqual(received(node, recorder), (None, MISSING))

    def test_time_alignment_runs_among_present_upstreams_only(self):
        recorder = Recorder()
        node = Node[int | Missing, int | Missing, None](
            target=recorder.fixed(2),
            wait_on_no_upstream="ignore",
            acceptable_time_bias=0.001,
        )
        node.subscribe_to(source(int, 1))
        self.assertEqual(received(node, recorder), (1, MISSING))


class TestSilentUpstreams(unittest.TestCase):
    """Under "ignore", an upstream that has not produced data yet does not block the rest."""

    def run_with(
        self,
        node: Node[*tuple[Any, ...], Any],
        recorder: Recorder,
        producing: Any,
        *silent_ups: Any,
    ) -> tuple[Any, ...]:
        with Run(*silent_ups) as run:
            run.start_producing(producing)
            run.start(node)
            recorder.called.wait(2.0)
        if run.errors:
            raise run.errors[0]
        if not recorder.calls:
            raise AssertionError("the target was never called")
        return recorder.calls[0]

    def test_silent_upstream_in_a_fixed_slot_receives_missing(self):
        recorder = Recorder()
        node = Node[int | Missing, int | Missing, None](
            target=recorder.fixed(2), wait_on_no_upstream="ignore"
        )
        producing, quiet = source(int, 1), silent(int)
        node.subscribe_to(producing)
        node.subscribe_to(quiet)
        self.assertEqual(self.run_with(node, recorder, producing, quiet), (1, MISSING))

    def test_silent_upstream_before_one_with_data(self):
        recorder = Recorder()
        node = Node[int | Missing, int | Missing, None](
            target=recorder.fixed(2), wait_on_no_upstream="ignore"
        )
        quiet, producing = silent(int), source(int, 2)
        node.subscribe_to(quiet)
        node.subscribe_to(producing)
        self.assertEqual(self.run_with(node, recorder, producing, quiet), (MISSING, 2))

    def test_silent_upstream_in_a_slot_with_a_default_receives_the_default(self):
        recorder = Recorder()

        def target(a: int | Missing, b: str = "b") -> None:
            recorder(a, b)

        node = Node(target=target, wait_on_no_upstream="ignore")
        producing, quiet = source(int, 1), silent(str)
        node.subscribe_to(producing)
        node.subscribe_to(quiet)
        self.assertEqual(self.run_with(node, recorder, producing, quiet), (1, "b"))

    def test_silent_upstream_in_the_variadic_part_is_left_out(self):
        recorder = Recorder()
        node = Node[int | Missing, *tuple[str | Missing, ...], None](
            target=recorder, wait_on_no_upstream="ignore"
        )
        first, quiet, second = source(int, 1), silent(str), source(str, "a")
        for up in (first, quiet, second):
            node.subscribe_to(up)
        with Run(quiet) as run:
            run.start_producing(first, second)
            run.start(node)
            recorder.called.wait(2.0)
        self.assertEqual(run.errors, [])
        self.assertEqual(recorder.calls[0], (1, "a"))

    def test_waiting_node_wakes_when_an_upstream_with_data_subscribes(self):
        recorder = Recorder()
        node = Node[int | Missing, int | Missing, None](
            target=recorder.fixed(2), wait_on_no_upstream="ignore"
        )
        quiet, producing = silent(int), source(int, 2)
        node.subscribe_to(quiet)
        with Run(quiet, node) as run:
            time.sleep(0.1)  # Every upstream is silent, so the node waits.
            run.start_producing(producing)
            node.subscribe_to(producing)
            recorder.called.wait(2.0)
        self.assertEqual(run.errors, [])
        self.assertEqual(recorder.calls[:1], [(MISSING, 2)])

    def test_waiting_node_wakes_when_its_silent_upstream_unsubscribes(self):
        recorder = Recorder()
        node = Node[int | Missing, None](
            target=recorder.fixed(1), wait_on_no_upstream="ignore"
        )
        quiet = silent(int)
        node.subscribe_to(quiet)
        with Run(quiet, node) as run:
            time.sleep(0.1)
            node.unsubscribe_from(quiet)
            recorder.called.wait(2.0)
        self.assertEqual(run.errors, [])
        self.assertEqual(recorder.calls[:1], [(MISSING,)])


class TestRuntimeCheck(unittest.TestCase):
    def run_until_called_or_failed(
        self, node: Node[*tuple[Any, ...], Any], recorder: Recorder
    ) -> list[BaseException]:
        with Run(node) as run:
            run.wait_for(recorder)
        return run.errors

    def test_plain_slot_rejects_missing(self):
        recorder = Recorder()
        node = Node[int, None](target=recorder.fixed(1), wait_on_no_upstream="ignore")
        errors = self.run_until_called_or_failed(node, recorder)
        self.assertEqual(recorder.calls, [])
        self.assertIsInstance(errors[0], TypeError)

    def test_rejection_tells_how_to_accept_missing(self):
        recorder = Recorder()
        node = Node[int, None](target=recorder.fixed(1), wait_on_no_upstream="ignore")
        errors = self.run_until_called_or_failed(node, recorder)
        message = str(errors[0])
        self.assertIn("annotate the parameter `X | Missing`", message)
        self.assertIn("give it a default", message)

    def test_missing_annotation_accepts_missing(self):
        recorder = Recorder()
        node = Node[int | Missing, None](
            target=recorder.fixed(1), wait_on_no_upstream="ignore"
        )
        self.assertEqual(self.run_until_called_or_failed(node, recorder), [])
        self.assertEqual(recorder.calls[0], (MISSING,))

    def test_unknown_slot_accepts_missing(self):
        recorder = Recorder()
        node = Node(target=recorder.fixed(1), wait_on_no_upstream="ignore")
        self.assertEqual(self.run_until_called_or_failed(node, recorder), [])
        self.assertEqual(recorder.calls[0], (MISSING,))

    def test_annotation_from_the_target_signature(self):
        recorder = Recorder()

        def target(a: int | Missing) -> None:
            recorder(a)

        node = Node(target=target, wait_on_no_upstream="ignore")
        self.assertEqual(self.run_until_called_or_failed(node, recorder), [])
        self.assertEqual(recorder.calls[0], (MISSING,))


class TestTargetDefaults(unittest.TestCase):
    """An empty fixed slot whose target parameter has a default receives the default."""

    def test_unreached_slot_with_a_default_receives_the_default(self):
        recorder = Recorder()

        def target(a: int | Missing, b: str = "b") -> None:
            recorder(a, b)

        node = Node(target=target, wait_on_no_upstream="ignore")
        node.subscribe_to(source(int, 1))
        self.assertEqual(received(node, recorder), (1, "b"))

    def test_slot_without_a_default_still_receives_missing(self):
        recorder = Recorder()

        def target(a: int | Missing, b: str = "b") -> None:
            recorder(a, b)

        node = Node(target=target, wait_on_no_upstream="ignore")
        self.assertEqual(first_call(node, recorder), (MISSING, "b"))

    def test_hole_with_a_default_receives_the_default(self):
        recorder = Recorder()

        def target(a: int = 0, b: str | Missing = MISSING) -> None:
            recorder(a, b)

        node = Node(target=target, wait_on_no_upstream="ignore")
        first = source(int, 1)
        node.subscribe_to(first)
        node.subscribe_to(source(str, "a"))
        node.unsubscribe_from(first)
        self.assertEqual(received(node, recorder), (0, "a"))

    def test_default_of_a_positional_only_parameter_before_args(self):
        recorder = Recorder()

        def target(a: int | Missing, b: int = 2, /, *rest: str) -> None:
            recorder(a, b, *rest)

        node = Node(target=target, wait_on_no_upstream="ignore")
        self.assertEqual(first_call(node, recorder), (MISSING, 2))

    def test_default_is_checked_against_the_slot_type(self):
        recorder = Recorder()

        def target(a: int | Missing, b: str = 0) -> None:  # pyright: ignore[reportArgumentType]
            recorder(a, b)

        node = Node(target=target, wait_on_no_upstream="ignore")
        with Run(node) as run:
            run.failed.wait(2.0)
        self.assertEqual(recorder.calls, [])
        self.assertIsInstance(run.errors[0], TypeError)
        self.assertIn("default", str(run.errors[0]))

    def test_node_overriding_run_without_target_receives_missing(self):
        calls: list[tuple[Any, ...]] = []
        called = threading.Event()

        class Sub(Node[int | Missing, str | Missing, None]):
            def run(self) -> NoReturn:
                while True:
                    datas, _ = self._before_target()
                    calls.append(datas)
                    called.set()

        node = Sub(wait_on_no_upstream="ignore")
        upstream = source(int, 1)
        node.subscribe_to(upstream)
        with Run(node, upstream):
            called.wait(2.0)
        self.assertEqual(calls[0], (1, MISSING))


class TestOtherPoliciesNeverPassMissing(unittest.TestCase):
    def test_waiting_policies_wait_for_the_missing_slot(self):
        for policy in (True, "warn_once", "warn_always"):
            with self.subTest(policy=policy):
                recorder = Recorder()
                node = Node[int | Missing, str | Missing, None](
                    target=recorder.fixed(2), wait_on_no_upstream=policy
                )
                upstream = source(int, 1)
                node.subscribe_to(upstream)
                with Run(node, upstream):
                    called = recorder.called.wait(0.3)
                self.assertFalse(called)

    def test_error_raises_value_error(self):
        recorder = Recorder()
        node = Node[int | Missing, str | Missing, None](
            target=recorder.fixed(2), wait_on_no_upstream="error"
        )
        node.subscribe_to(source(int, 1))
        with Run(node) as run:
            run.failed.wait(2.0)
        self.assertEqual(recorder.calls, [])
        self.assertIsInstance(run.errors[0], ValueError)


if __name__ == "__main__":
    unittest.main()
