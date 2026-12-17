"""Upstream slots and their types, from generic parameters or the target's signature."""

import functools
import threading
import time
import unittest
from collections.abc import Sequence
from typing import Any, NamedTuple, Unpack

from realtime_pipeline import Node
from tests.parking import park


def source(output_type: Any) -> Node[*tuple[Any, ...], Any]:
    return Node[output_type](wait_on_no_upstream="ignore")


class TestSlotsFromTargetSignature(unittest.TestCase):
    def test_annotated_parameter_is_checked_at_subscribe(self):
        def target(x: str) -> None: ...

        node = Node(target=target, wait_on_no_upstream="error")
        with self.assertRaises(TypeError):
            node.subscribe_to(source(int))
        node.subscribe_to(source(str))

    def test_lambda_parameters_are_unknown_and_accept_anything(self):
        node = Node(target=lambda x: x, wait_on_no_upstream="error")
        node.subscribe_to(source(int))

    def test_unknown_slot_accepts_an_upstream_declaring_any(self):
        # An explicit `Any` is accepted only by a wildcard, but unknown is not `Any`.
        node = Node(target=lambda x: x, wait_on_no_upstream="error")
        node.subscribe_to(source(Any))

    def test_variadic_parameter_is_checked_at_subscribe(self):
        def target(*xs: str) -> None: ...

        node = Node(target=target, wait_on_no_upstream="error")
        with self.assertRaises(TypeError):
            node.subscribe_to(source(int))
        node.subscribe_to(source(str))

    def test_partial_and_callable_instance_annotations_are_checked(self):
        def scale(factor: int, x: str) -> None: ...

        class Target:
            def __call__(self, x: "str") -> None: ...

        for target in (functools.partial(scale, 2), Target()):
            with self.subTest(target=target):
                node = Node(target=target, wait_on_no_upstream="error")
                with self.assertRaises(TypeError):
                    node.subscribe_to(source(int))
                node.subscribe_to(source(str))

    def test_annotation_written_as_string_is_resolved(self):
        def target(x: "str") -> None: ...

        node = Node(target=target, wait_on_no_upstream="error")
        with self.assertRaises(TypeError):
            node.subscribe_to(source(int))

    def test_parameters_with_defaults_and_positional_only_are_slots(self):
        # Two slots are declared, so a target with three positional parameters
        # conflicts while one with exactly two agrees.
        def three(a: int, /, b: int, c: int = 0) -> None: ...

        def two(a: int, /, b: int = 0) -> None: ...

        with self.assertRaises(TypeError):
            subscribed(Node[int, int, None](target=three, wait_on_no_upstream="error"))
        subscribed(Node[int, int, None](target=two, wait_on_no_upstream="error"))

    def test_unresolvable_annotation_is_unknown_and_others_are_checked(self):
        def target(a: "Undefined", b: str) -> None: ...  # noqa: F821  # pyright: ignore[reportUndefinedVariable]

        # `a` is unknown, so declaring `int` for it agrees; `b` is still compared.
        subscribed(Node[int, str, None](target=target, wait_on_no_upstream="error"))
        with self.assertRaises(TypeError):
            subscribed(Node[int, int, None](target=target, wait_on_no_upstream="error"))

    def test_data_is_checked_against_annotations_at_runtime(self):
        def target(x: int) -> None: ...

        errors, _ = run_once(Node(target=target, wait_on_no_upstream=True), "text")
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], TypeError)

    def test_data_for_unknown_slot_is_not_checked_at_runtime(self):
        errors, received = run_once(
            Node(target=lambda x: x, wait_on_no_upstream=True), "text"
        )
        self.assertEqual(errors, [])
        self.assertEqual(received[:1], ["text"])


class TestUntypedNode(unittest.TestCase):
    def test_subclass_overriding_run_skips_checks(self):
        class Untyped(Node):  # pyright: ignore[reportMissingTypeArgument]
            def run(self) -> Any:
                pass

        node = Untyped(wait_on_no_upstream="error")
        node.subscribe_to(source(int))
        node.subscribe_to(source(str))

    def test_unreadable_signature_skips_checks(self):
        node = Node(target=print, wait_on_no_upstream="error")
        node.subscribe_to(source(int))


class TestDeclarationsMustAgree(unittest.TestCase):
    def test_conflicting_types_raise_at_subscribe(self):
        def target(x: str) -> None: ...

        node = Node[int, None](target=target, wait_on_no_upstream="error")
        with self.assertRaises(TypeError):
            node.subscribe_to(source(int))

    def test_conflicting_types_raise_at_run(self):
        def target(x: str) -> None: ...

        # Never subscribed, so the slots are first computed when the node runs.
        node = Node[int, None](target=target, wait_on_no_upstream=True, daemon=True)
        errors: list[BaseException] = []
        original_hook = threading.excepthook
        threading.excepthook = lambda args: errors.append(args.exc_value)  # pyright: ignore[reportAttributeAccessIssue]
        try:
            node.start()
            node.join(2.0)
        finally:
            threading.excepthook = original_hook
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], TypeError)

    def test_conflicting_types_raise_at_subscribe_with_the_check_off(self):
        # The slot structure applies with the check off, so it is computed anyway.
        def target(x: str) -> None: ...

        node = Node[int, None](
            target=target, wait_on_no_upstream=True, check_upstream_types="off"
        )
        with self.assertRaises(TypeError):
            node.subscribe_to(source(int))

    def test_target_accepting_a_supertype_agrees(self):
        def target(x: object) -> None: ...

        subscribed(Node[bool, None](target=target, wait_on_no_upstream="error"))

    def test_conflicting_count_raises(self):
        with self.assertRaises(TypeError):
            subscribed(
                Node[int, None](target=lambda a, b: None, wait_on_no_upstream="error")
            )

    def test_variadic_declaration_needs_args_in_target(self):
        with self.assertRaises(TypeError):
            subscribed(
                Node[int, *tuple[int, ...], None](
                    target=lambda a: None, wait_on_no_upstream="error"
                )
            )

    def test_args_in_target_needs_variadic_declaration(self):
        with self.assertRaises(TypeError):
            subscribed(
                Node[int, int, None](
                    target=lambda *xs: None, wait_on_no_upstream="error"
                )
            )

    def test_fixed_slots_around_the_variadic_part_may_fall_into_args(self):
        def target(a: int, *rest: str | int) -> None: ...

        subscribed(
            Node[int, *tuple[str, ...], str, int, None](
                target=target, wait_on_no_upstream="error"
            )
        )

    def test_declared_slot_in_args_is_compared_with_its_annotation(self):
        def target(a: int, *rest: str) -> None: ...

        with self.assertRaises(TypeError):
            subscribed(
                Node[int, *tuple[str, ...], int, None](
                    target=target, wait_on_no_upstream="error"
                )
            )

    def test_target_needing_more_fixed_arguments_than_declared_conflicts(self):
        with self.assertRaises(TypeError):
            subscribed(
                Node[*tuple[int, ...], None](
                    target=lambda a, *rest: None, wait_on_no_upstream="error"
                )
            )

    def test_subclass_bases_are_compared_with_the_target(self):
        class Typed(Node[int, None]):
            pass

        def target(x: str) -> None: ...

        with self.assertRaises(TypeError):
            subscribed(Typed(target=target, wait_on_no_upstream="error"))


class Point(NamedTuple):
    x: int
    y: int


class TestTupleDeclarationsAgainstTargets(unittest.TestCase):
    """The declared tuple must fit the target's annotation, as at subscribe time."""

    def test_fixed_tuple_agrees_with_an_unbounded_annotation(self):
        def target(x: tuple[int, ...]) -> None: ...

        subscribed(
            Node[tuple[int, int], None](target=target, wait_on_no_upstream="error")
        )

    def test_unbounded_tuple_conflicts_with_a_fixed_annotation(self):
        def target(x: tuple[int, int]) -> None: ...

        with self.assertRaises(TypeError):
            subscribed(
                Node[tuple[int, ...], None](target=target, wait_on_no_upstream="error")
            )

    def test_pep646_declaration_must_fit_at_every_length(self):
        def ends_in_str(x: tuple[*tuple[int | str, ...], str]) -> None: ...

        def items(x: Sequence[int | str]) -> None: ...

        def same(x: tuple[int, *tuple[str, ...]]) -> None: ...

        with self.assertRaises(TypeError):
            subscribed(
                Node[tuple[int, *tuple[str, ...]], None](
                    target=ends_in_str, wait_on_no_upstream="error"
                )
            )
        for target in (items, same):
            with self.subTest(target=target):
                subscribed(
                    Node[tuple[int, *tuple[str, ...]], None](
                        target=target, wait_on_no_upstream="error"
                    )
                )

    def test_tuples_falling_into_args_are_compared_with_its_annotation(self):
        def sequences(a: int, *rest: Sequence[int | str]) -> None: ...

        def int_tuples(a: int, *rest: tuple[int, ...]) -> None: ...

        subscribed(
            Node[int, *tuple[tuple[int, str], ...], None](
                target=sequences, wait_on_no_upstream="error"
            )
        )
        with self.assertRaises(TypeError):
            subscribed(
                Node[int, *tuple[tuple[int, str], ...], None](
                    target=int_tuples, wait_on_no_upstream="error"
                )
            )

    def test_named_tuple_declaration_uses_its_field_types(self):
        def ints(x: tuple[int, ...]) -> None: ...

        def strs(x: tuple[str, ...]) -> None: ...

        subscribed(Node[Point, None](target=ints, wait_on_no_upstream="error"))
        with self.assertRaises(TypeError):
            subscribed(Node[Point, None](target=strs, wait_on_no_upstream="error"))


class TestTargetParameters(unittest.TestCase):
    def test_required_keyword_only_parameter_raises_at_construction(self):
        def target(x: int, *, scale: int) -> int:
            return x * scale

        with self.assertRaises(TypeError):
            Node(target=target, wait_on_no_upstream="error")

    def test_optional_keyword_only_and_kwargs_are_ignored(self):
        def target(x: int, *, scale: int = 1, **options: Any) -> int:
            return x * scale

        node = Node[int, int](target=target, wait_on_no_upstream="error")
        subscribed(node)


class TestMissingDownstreamType(unittest.TestCase):
    def test_unpacked_last_parameter_raises(self):
        with self.assertRaises(TypeError):
            Node[int, *tuple[str, ...]]  # pyright: ignore[reportInvalidTypeForm]

    def test_unpack_form_raises(self):
        with self.assertRaises(TypeError):
            Node[int, Unpack[tuple[str, ...]]]  # noqa: UP044  # pyright: ignore[reportInvalidTypeForm]

    def test_unpacked_last_parameter_in_bases_raises(self):
        with self.assertRaises(TypeError):

            class Sub(Node[int, *tuple[str, ...]]):  # pyright: ignore[reportInvalidTypeForm]
                pass

    def test_variadic_part_followed_by_downstream_is_fine(self):
        Node[int, *tuple[str, ...], None]


def subscribed(node: Node[*tuple[Any, ...], Any]) -> Node[*tuple[Any, ...], Any]:
    """Subscribes `node` to an untyped upstream, computing its expected types."""
    node.subscribe_to(Node(target=lambda: None, wait_on_no_upstream="ignore"))
    return node


def run_once(
    node: Node[*tuple[Any, ...], Any], value: Any
) -> tuple[list[BaseException], list[Any]]:
    """Feeds `value` from an untyped source through `node` into a recorder.

    Returns the exceptions raised in the nodes' threads and what the recorder received.
    """
    errors: list[BaseException] = []
    received: list[Any] = []
    done = threading.Event()

    def produce() -> Any:
        time.sleep(0.01)
        return value

    def record(datum: Any) -> None:
        received.append(datum)
        done.set()

    original_hook = threading.excepthook

    def hook(args: threading.ExceptHookArgs) -> None:
        if args.exc_value is not None:
            errors.append(args.exc_value)
            done.set()

    nodes = [
        Node(target=produce, wait_on_no_upstream="ignore"),
        node,
        Node(target=record, wait_on_no_upstream=True),
    ]
    threading.excepthook = hook
    try:
        node.subscribe_to(nodes[0])
        nodes[2].subscribe_to(node)
        for n in nodes:
            n.daemon = True
            n.start()
        done.wait(2.0)
    finally:
        threading.excepthook = original_hook
        park(*nodes)
    return errors, received
