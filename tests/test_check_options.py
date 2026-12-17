"""`check_upstream_types` / `check_downstream_type`: "all", "first" or "off"."""

import itertools
import threading
import time
import unittest
import warnings
from collections.abc import Callable
from typing import Any

from realtime_pipeline import Node
from tests.parking import park

AnyNode = Node[*tuple[Any, ...], Any]


class PipelineRun:
    """Runs an untyped source emitting `value` through a chain of nodes into a recorder.

    `chain` receives the recorder target and returns the nodes after the source, in
    order. What the recorder receives and the exceptions raised in the nodes' threads
    (captured through `threading.excepthook`) are kept.
    """

    def __init__(
        self, value: Any, chain: Callable[[Callable[[Any], None]], list[AnyNode]]
    ):
        self.received: list[Any] = []
        self.errors: list[BaseException] = []
        self._event = threading.Event()
        self.nodes: list[AnyNode] = [
            Node(target=slow_source(value), wait_on_no_upstream="ignore", daemon=True),
            *chain(self.record),
        ]

    def record(self, datum: Any) -> None:
        self.received.append(datum)
        self._event.set()

    def run(self, timeout: float = 2.0) -> "PipelineRun":
        original_hook = threading.excepthook

        def hook(args: threading.ExceptHookArgs) -> None:
            if args.exc_value is not None:
                self.errors.append(args.exc_value)
            self._event.set()

        threading.excepthook = hook
        try:
            for upstream, downstream in itertools.pairwise(self.nodes):
                downstream.subscribe_to(upstream)
            for node in self.nodes:
                node.daemon = True
                node.start()
            self._event.wait(timeout)
        finally:
            threading.excepthook = original_hook
            park(*self.nodes)
        return self


def slow_source(value: Any):
    def produce() -> Any:
        time.sleep(0.01)
        return value

    return produce


class TestUpstreamCheckOption(unittest.TestCase):
    def run_with(self, value: Any, **options: Any) -> PipelineRun:
        return PipelineRun(
            value,
            lambda record: [
                Node[list[int], None](
                    target=record, wait_on_no_upstream=True, **options
                )
            ],
        ).run()

    def test_all_rejects_a_bad_item_after_the_first(self):
        run = self.run_with([1, "x"], check_upstream_types="all")
        self.assertEqual(run.received, [])
        self.assertEqual(len(run.errors), 1)
        self.assertIsInstance(run.errors[0], TypeError)

    def test_first_accepts_a_bad_item_after_the_first(self):
        run = self.run_with([1, "x"], check_upstream_types="first")
        self.assertEqual(run.errors, [])
        self.assertEqual(run.received[0], [1, "x"])

    def test_first_rejects_a_bad_first_item(self):
        run = self.run_with(["x", 1], check_upstream_types="first")
        self.assertEqual(run.received, [])
        self.assertEqual(len(run.errors), 1)
        self.assertIsInstance(run.errors[0], TypeError)

    def test_off_accepts_anything(self):
        run = self.run_with("not a list", check_upstream_types="off")
        self.assertEqual(run.errors, [])
        self.assertEqual(run.received[0], "not a list")

    def test_default_is_first(self):
        run = self.run_with([1, "x"])
        self.assertEqual(run.errors, [])
        self.assertEqual(run.received[0], [1, "x"])


class TestDownstreamCheckOption(unittest.TestCase):
    def run_with(self, value: Any, **options: Any) -> PipelineRun:
        return PipelineRun(
            value,
            lambda record: [
                Node[Any, list[int]](
                    target=lambda datum: datum, wait_on_no_upstream=True, **options
                ),
                Node(target=record, wait_on_no_upstream=True),
            ],
        ).run()

    def test_all_rejects_a_bad_item_after_the_first(self):
        run = self.run_with([1, "x"], check_downstream_type="all")
        self.assertEqual(run.received, [])
        self.assertEqual(len(run.errors), 1)
        self.assertIsInstance(run.errors[0], TypeError)

    def test_first_accepts_a_bad_item_after_the_first(self):
        run = self.run_with([1, "x"], check_downstream_type="first")
        self.assertEqual(run.errors, [])
        self.assertEqual(run.received[0], [1, "x"])

    def test_first_rejects_a_bad_first_item(self):
        run = self.run_with(["x", 1], check_downstream_type="first")
        self.assertEqual(run.received, [])
        self.assertEqual(len(run.errors), 1)
        self.assertIsInstance(run.errors[0], TypeError)

    def test_default_is_off(self):
        run = self.run_with("not a list")
        self.assertEqual(run.errors, [])
        self.assertEqual(run.received[0], "not a list")


class TestSubscribeTimeCheckOption(unittest.TestCase):
    def test_off_skips_the_subscribe_time_check(self):
        downstream = Node[str, None](
            target=lambda _: None, wait_on_no_upstream=True, check_upstream_types="off"
        )
        upstream = Node[int](target=lambda: 1, wait_on_no_upstream="ignore")
        downstream.subscribe_to(upstream)  # does not raise

    def test_all_keeps_the_subscribe_time_check(self):
        downstream = Node[str, None](
            target=lambda _: None, wait_on_no_upstream=True, check_upstream_types="all"
        )
        upstream = Node[int](target=lambda: 1, wait_on_no_upstream="ignore")
        with self.assertRaises(TypeError):
            downstream.subscribe_to(upstream)

    def test_changing_the_option_later_does_not_compare_types_per_datum(self):
        class CountingMeta(type):
            subclass_checks = 0

            def __subclasscheck__(cls, subclass: type) -> bool:
                CountingMeta.subclass_checks += 1
                return super().__subclasscheck__(subclass)

        class Base(metaclass=CountingMeta):
            pass

        class Child(Base):
            pass

        def produce() -> Child:
            time.sleep(0.005)
            return Child()

        received: list[Base] = []
        enough = threading.Event()

        def record(datum: Base) -> None:
            received.append(datum)
            if len(received) >= 5:
                enough.set()

        upstream = Node[Child](target=produce, wait_on_no_upstream="ignore")
        downstream = Node[Base, None](
            target=record, wait_on_no_upstream=True, check_upstream_types="off"
        )
        downstream.subscribe_to(upstream)
        downstream.check_upstream_types = "first"
        checks_before = CountingMeta.subclass_checks
        for node in (upstream, downstream):
            node.daemon = True
            node.start()
        try:
            self.assertTrue(enough.wait(2.0))
        finally:
            park(upstream, downstream)
        self.assertEqual(CountingMeta.subclass_checks, checks_before)


class TestDeprecatedBooleanOptions(unittest.TestCase):
    def test_booleans_map_to_first_and_off_with_a_warning(self):
        cases = [
            ("check_upstream_types", True, "first"),
            ("check_upstream_types", False, "off"),
            ("check_downstream_type", True, "first"),
            ("check_downstream_type", False, "off"),
        ]
        for option, value, replacement in cases:
            with self.subTest(option=option, value=value):
                options: dict[str, Any] = {option: value}
                with self.assertWarns(DeprecationWarning) as caught:
                    node = Node[None](wait_on_no_upstream=True, **options)
                self.assertIn(f'"{replacement}"', str(caught.warning))
                self.assertIn("deprecated since 1.0.0", str(caught.warning))
                self.assertEqual(caught.filename, __file__)
                self.assertEqual(getattr(node, option), replacement)

    def test_warning_points_at_a_subclass_calling_super_init(self):
        class Sub(Node[int, None]):
            def __init__(self) -> None:
                super().__init__(
                    wait_on_no_upstream=True,
                    check_upstream_types=True,  # line the warning points at
                )

        with self.assertWarns(DeprecationWarning) as caught:
            Sub()
        self.assertEqual(caught.filename, __file__)

    def test_assigning_a_boolean_attribute_warns_too(self):
        node = Node[None](wait_on_no_upstream=True)
        with self.assertWarns(DeprecationWarning) as caught:
            node.check_upstream_types = False
        self.assertIn('"off"', str(caught.warning))
        self.assertEqual(caught.filename, __file__)
        self.assertEqual(node.check_upstream_types, "off")

    def test_deprecated_false_still_disables_the_runtime_check(self):
        with self.assertWarns(DeprecationWarning):
            run = PipelineRun(
                "not a list",
                lambda record: [
                    Node[list[int], None](
                        target=record,
                        wait_on_no_upstream=True,
                        check_upstream_types=False,
                    )
                ],
            )
        run.run()
        self.assertEqual(run.errors, [])
        self.assertEqual(run.received[0], "not a list")

    def test_new_values_do_not_warn(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            Node(
                wait_on_no_upstream=True,
                check_upstream_types="all",
                check_downstream_type="first",
            )

    def test_unknown_value_is_rejected(self):
        with self.assertRaises(ValueError):
            Node(wait_on_no_upstream=True, check_upstream_types="some")  # pyright: ignore[reportArgumentType]

    def test_value_of_another_type_is_a_type_error(self):
        for value in (1, None, ["all"]):
            with self.subTest(value=value):
                with self.assertRaises(TypeError):
                    Node(wait_on_no_upstream=True, check_upstream_types=value)  # pyright: ignore[reportArgumentType]
                node = Node(wait_on_no_upstream=True)
                with self.assertRaises(TypeError):
                    node.check_downstream_type = value  # pyright: ignore[reportAttributeAccessIssue]


if __name__ == "__main__":
    unittest.main()
