"""Subscribe-time type compatibility, observed through ``Node.subscribe_to``."""

import unittest
from collections import Counter, OrderedDict, deque
from collections.abc import Callable, Iterable, Mapping, MutableSequence, Sequence
from typing import Any, Concatenate, Generic, Optional, ParamSpec, TypeVar, Union

from realtime_pipeline import Node

T = TypeVar("T")
P = ParamSpec("P")


def connect(upstream_type: Any, downstream_expects: Any) -> None:
    """Subscribe a node expecting ``downstream_expects`` to one producing ``upstream_type``."""
    upstream = Node[None, upstream_type](wait_on_no_upstream="ignore")
    downstream = Node[downstream_expects, None](wait_on_no_upstream="error")
    downstream.subscribe_to(upstream)


class CompatTestCase(unittest.TestCase):
    def assertAccepted(self, upstream_type: Any, downstream_expects: Any) -> None:
        with self.subTest(upstream=upstream_type, downstream=downstream_expects):
            connect(upstream_type, downstream_expects)

    def assertRejected(self, upstream_type: Any, downstream_expects: Any) -> None:
        with (
            self.subTest(upstream=upstream_type, downstream=downstream_expects),
            self.assertRaises(TypeError),
        ):
            connect(upstream_type, downstream_expects)


class TestNestedGenerics(CompatTestCase):
    def test_mismatched_item_type_is_rejected(self):
        self.assertRejected(list[int], list[str])

    def test_matching_item_type_is_accepted(self):
        self.assertAccepted(list[int], list[int])

    def test_every_nesting_level_is_checked(self):
        self.assertAccepted(dict[str, list[int]], dict[str, list[int]])
        self.assertRejected(dict[str, list[int]], dict[str, list[str]])
        self.assertRejected(dict[str, list[int]], dict[bytes, list[int]])
        self.assertRejected(
            dict[str, list[tuple[int, str]]], dict[str, list[tuple[int, int]]]
        )


class Frame:
    pass


class ColorFrame(Frame):
    pass


FrameT = TypeVar("FrameT", bound=Frame)
StrOrBytesT = TypeVar("StrOrBytesT", str, bytes)


class Box(Generic[T]):
    pass


class IntBox(Box[int]):
    pass


class LabeledBox(Box[T], Generic[T]):
    pass


class TestSubclasses(CompatTestCase):
    def test_builtin_subclass_is_accepted(self):
        self.assertAccepted(bool, int)
        self.assertRejected(int, bool)

    def test_nested_subclass_is_accepted(self):
        self.assertAccepted(list[bool], list[int])
        self.assertRejected(list[int], list[bool])
        self.assertAccepted(dict[str, list[ColorFrame]], dict[str, list[Frame]])

    def test_user_subclass_is_accepted(self):
        self.assertAccepted(ColorFrame, Frame)
        self.assertRejected(Frame, ColorFrame)

    def test_unrelated_classes_are_rejected(self):
        self.assertRejected(float, int)
        self.assertRejected(str, bytes)
        self.assertRejected(list[int], dict[int, int])

    def test_parameters_are_followed_through_orig_bases(self):
        self.assertAccepted(IntBox, Box[int])
        self.assertAccepted(IntBox, Box[float | int])
        self.assertRejected(IntBox, Box[str])

    def test_type_variables_are_substituted_up_the_base_chain(self):
        self.assertAccepted(LabeledBox[int], Box[int])
        self.assertAccepted(LabeledBox[bool], Box[int])
        self.assertRejected(LabeledBox[int], Box[str])
        self.assertAccepted(list[LabeledBox[int]], list[Box[int]])
        self.assertRejected(list[LabeledBox[int]], list[Box[str]])


class Frames(list[int]):
    pass


class Opaque:
    """A virtual ``Sequence`` whose item type neither Python nor typeshed knows."""


Sequence.register(Opaque)


class TestStdlibBaseChains(CompatTestCase):
    """Stdlib classes have no ``__orig_bases__``; their bases come from typeshed."""

    def test_builtin_containers_fit_their_abstract_bases(self):
        self.assertAccepted(list[int], Sequence[int])
        self.assertAccepted(list[bool], Iterable[int])
        self.assertRejected(list[int], Sequence[str])
        self.assertAccepted(dict[str, int], Mapping[str, int])
        self.assertRejected(dict[str, int], Mapping[str, str])
        self.assertAccepted(dict[str, int], Iterable[str])
        self.assertRejected(dict[str, int], Iterable[int])
        self.assertAccepted(str, Sequence[str])
        self.assertRejected(str, Sequence[int])
        self.assertAccepted(bytes, Sequence[int])

    def test_collections_classes_follow_typeshed(self):
        self.assertAccepted(Counter[str], dict[str, int])
        self.assertRejected(Counter[str], dict[str, str])
        self.assertRejected(Counter[str], dict[int, int])
        self.assertAccepted(OrderedDict[str, bytes], Mapping[str, bytes])
        self.assertRejected(OrderedDict[str, bytes], Mapping[str, int])
        self.assertAccepted(deque[int], MutableSequence[int])
        self.assertRejected(deque[int], Iterable[str])

    def test_user_subclass_of_a_builtin_is_followed_into_typeshed(self):
        self.assertAccepted(Frames, Sequence[int])
        self.assertAccepted(Frames, Iterable[int])
        self.assertRejected(Frames, Sequence[str])

    def test_classes_typeshed_does_not_know_compare_by_origin_only(self):
        self.assertAccepted(Opaque, Sequence[int])
        self.assertAccepted(Opaque, Sequence[str])
        self.assertRejected(Opaque, Mapping[str, int])


class TestUnions(CompatTestCase):
    SPELLINGS = (
        int | None,
        # Legacy spellings are kept on purpose: they must behave like PEP 604.
        Optional[int],  # noqa: UP045
        Union[int, None],  # noqa: UP007
        Union[None, int],  # noqa: UP007
    )

    def test_member_is_accepted_by_union(self):
        for expected in self.SPELLINGS:
            self.assertAccepted(int, expected)
            self.assertAccepted(bool, expected)
            self.assertAccepted(None, expected)
            self.assertRejected(str, expected)

    def test_union_is_rejected_by_one_of_its_members(self):
        for actual in self.SPELLINGS:
            self.assertRejected(actual, int)

    def test_union_is_accepted_by_superset_in_any_order(self):
        for actual in self.SPELLINGS:
            for expected in self.SPELLINGS:
                self.assertAccepted(actual, expected)
        self.assertAccepted(int | str, str | bytes | int)
        self.assertAccepted(bool | ColorFrame, Frame | int)
        self.assertRejected(int | str, int | bytes)

    def test_unions_are_checked_when_nested(self):
        self.assertAccepted(list[int], list[int | None])
        self.assertRejected(list[int | None], list[int])


class TestDownstreamWildcards(CompatTestCase):
    def test_any_and_object_accept_everything(self):
        for expected in (Any, object):
            for actual in (int, list[str], int | None, None, Any, list[Any]):
                self.assertAccepted(actual, expected)

    def test_bare_generic_accepts_every_parameterisation(self):
        self.assertAccepted(list[int], list)
        self.assertAccepted(dict[str, list[int]], dict)
        self.assertAccepted(LabeledBox[str], Box)
        self.assertRejected(list[int], dict)

    def test_unbound_type_variable_accepts_everything(self):
        self.assertAccepted(int, T)
        self.assertAccepted(list[str], list[T])
        self.assertRejected(list[str], dict[str, T])

    def test_bound_type_variable_accepts_its_bound(self):
        self.assertAccepted(ColorFrame, FrameT)
        self.assertRejected(str, FrameT)

    def test_constrained_type_variable_accepts_its_constraints(self):
        self.assertAccepted(str, StrOrBytesT)
        self.assertAccepted(bytes, StrOrBytesT)
        self.assertRejected(int, StrOrBytesT)

    def test_wildcard_at_one_position_checks_only_the_others(self):
        self.assertAccepted(dict[str, int], dict[str, Any])
        self.assertAccepted(dict[str, list[bytes]], dict[str, Any])
        self.assertRejected(dict[int, int], dict[str, Any])
        self.assertAccepted(dict[str, list[int]], dict[str, list[object]])


class TestExplicitAnyUpstream(CompatTestCase):
    def test_any_is_accepted_only_by_a_wildcard(self):
        self.assertRejected(Any, int)
        self.assertRejected(Any, list[int])
        self.assertAccepted(Any, Any)
        self.assertAccepted(Any, object)
        self.assertAccepted(Any, T)

    def test_nested_any_is_accepted_only_by_a_wildcard_at_that_position(self):
        self.assertRejected(list[Any], list[int])
        self.assertAccepted(list[Any], list[Any])
        self.assertAccepted(list[Any], list)
        self.assertAccepted(list[Any], list[object])
        self.assertRejected(dict[str, Any], dict[str, int])
        self.assertAccepted(dict[str, Any], dict[str, Any])

    def test_any_inside_a_union_is_still_strict(self):
        self.assertRejected(int | Any, int)


class Inherited(Node[int, float, str]):
    pass


Direct = Node[int, float, str]


class Untyped(Node):
    pass


class TestDeclaredTypes(unittest.TestCase):
    """Upstream and downstream types are read from ``Node[...]`` and subclass bases."""

    TYPED_FACTORIES = (("inherited", Inherited), ("direct", Direct))

    def test_upstream_types_are_read(self):
        for name, factory in self.TYPED_FACTORIES:
            with self.subTest(declared=name):
                node = factory(wait_on_no_upstream="error")
                with self.assertRaises(TypeError):
                    node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))
                node.subscribe_to(Node[None, int](wait_on_no_upstream="ignore"))
                with self.assertRaises(TypeError):
                    node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))
                node.subscribe_to(Node[None, float](wait_on_no_upstream="ignore"))

    def test_downstream_type_is_read(self):
        for name, factory in self.TYPED_FACTORIES:
            with self.subTest(declared=name):
                Node[str, None](wait_on_no_upstream="error").subscribe_to(
                    factory(wait_on_no_upstream="error")
                )
                with self.assertRaises(TypeError):
                    Node[bytes, None](wait_on_no_upstream="error").subscribe_to(
                        factory(wait_on_no_upstream="error")
                    )

    def test_untyped_node_accepts_any_upstream(self):
        for name, factory in (("generic", Node), ("untyped subclass", Untyped)):
            with self.subTest(declared=name):
                node = factory(wait_on_no_upstream="error")
                node.subscribe_to(Node[None, int](wait_on_no_upstream="ignore"))
                node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))

    def test_untyped_upstream_is_not_checked(self):
        for name, factory in (("generic", Node), ("untyped subclass", Untyped)):
            with self.subTest(declared=name):
                Node[bytes, None](wait_on_no_upstream="error").subscribe_to(
                    factory(wait_on_no_upstream="error")
                )


ParamSpecToInt = Callable[P, int]
ParamSpecToStr = Callable[P, str]
ConcatenateToInt = Callable[Concatenate[int, P], int]
ConcatenateToStr = Callable[Concatenate[int, P], str]


class TestCallables(CompatTestCase):
    def test_parameters_are_contravariant(self):
        self.assertAccepted(Callable[[object], int], Callable[[int], int])
        self.assertRejected(Callable[[int], int], Callable[[object], int])
        self.assertAccepted(Callable[[Frame], None], Callable[[ColorFrame], None])
        self.assertRejected(Callable[[ColorFrame], None], Callable[[Frame], None])

    def test_return_type_is_covariant(self):
        self.assertAccepted(Callable[[int], bool], Callable[[int], int])
        self.assertRejected(Callable[[int], int], Callable[[int], bool])

    def test_parameter_count_must_match(self):
        self.assertRejected(Callable[[int, str], int], Callable[[int], int])
        self.assertRejected(Callable[[int], int], Callable[[int, str], int])
        self.assertAccepted(Callable[[], int], Callable[[], int])

    def test_downstream_ellipsis_accepts_any_parameters(self):
        self.assertAccepted(Callable[[int, str], int], Callable[..., int])
        self.assertAccepted(Callable[[], int], Callable[..., int])
        self.assertAccepted(Callable[..., int], Callable[..., int])
        self.assertRejected(Callable[[int], str], Callable[..., int])

    def test_upstream_ellipsis_is_accepted_only_by_ellipsis(self):
        self.assertRejected(Callable[..., int], Callable[[int], int])
        self.assertRejected(Callable[..., int], Callable[[], int])

    def test_explicit_any_parameter_follows_the_ellipsis_rule(self):
        self.assertAccepted(Callable[[int], int], Callable[[Any], int])
        self.assertAccepted(Callable[[Any], int], Callable[[Any], int])
        self.assertRejected(Callable[[Any], int], Callable[[int], int])

    def test_param_spec_and_concatenate_are_treated_as_ellipsis(self):
        for returns_int, returns_str in (
            (ParamSpecToInt, ParamSpecToStr),
            (ConcatenateToInt, ConcatenateToStr),
        ):
            with self.subTest(params=returns_int):
                self.assertAccepted(Callable[[int], int], returns_int)
                self.assertAccepted(Callable[..., int], returns_int)
                self.assertAccepted(returns_int, Callable[..., int])
                self.assertRejected(returns_int, Callable[[int], int])
                self.assertRejected(Callable[[int], int], returns_str)

    def test_stdlib_base_chains_apply_inside_callables(self):
        self.assertAccepted(Callable[[Sequence[int]], int], Callable[[list[int]], int])
        self.assertRejected(Callable[[list[int]], int], Callable[[Sequence[int]], int])
        self.assertRejected(Callable[[Sequence[str]], int], Callable[[list[int]], int])
        self.assertAccepted(Callable[[], list[int]], Callable[[], Sequence[int]])
        self.assertRejected(Callable[[], list[str]], Callable[[], Sequence[int]])


if __name__ == "__main__":
    unittest.main()
