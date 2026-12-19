"""Subscribe-time type compatibility, observed through `Node.subscribe_to`."""

import unittest
from collections import Counter, OrderedDict, deque, namedtuple
from collections.abc import Callable, Iterable, Mapping, MutableSequence, Sequence
from enum import Enum
from typing import (
    Annotated,
    Any,
    Concatenate,
    Generic,
    Literal,
    NamedTuple,
    NewType,
    Optional,
    ParamSpec,
    Protocol,
    Self,
    TypeVar,
    TypeVarTuple,
    Union,
    Unpack,
)

from realtime_pipeline import Node
from tests.harness import UpstreamCheckCase

T = TypeVar("T")
P = ParamSpec("P")
Ts = TypeVarTuple("Ts")


def connect(upstream_type: Any, downstream_expects: Any) -> None:
    """Subscribe a node expecting `downstream_expects` to one producing `upstream_type`."""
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

    def test_plain_bases_are_followed_too(self):
        self.assertAccepted(PlainSubclassOfIntBox, Box[int])
        self.assertRejected(PlainSubclassOfIntBox, Box[str])


class PlainSubclassOfIntBox(IntBox):
    pass


class Frames(list[int]):
    pass


class Opaque:
    """A virtual `Sequence` whose item type neither Python nor typeshed knows."""


Sequence.register(Opaque)


class TestStdlibBaseChains(CompatTestCase):
    """Stdlib classes have no `__orig_bases__`; their bases come from typeshed."""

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

    def test_union_with_a_wildcard_member_accepts_any(self):
        self.assertAccepted(Any, int | Any)
        self.assertAccepted(Any, int | object)
        self.assertAccepted(list[Any], list[int | Any])
        self.assertAccepted(dict[str, Any], dict[str, bytes | Any])
        self.assertRejected(Any, int | str)
        self.assertRejected(list[Any], list[int | str])
        # Inside callable parameters the downstream is on the other side.
        self.assertAccepted(Callable[[Any], None], Callable[[int | Any], None])
        self.assertRejected(Callable[[Any], None], Callable[[int | str], None])


class Inherited(Node[int, float, str]):
    pass


Direct = Node[int, float, str]


class Untyped(Node):
    pass


class SameInOut(Node[T, T], Generic[T]):
    pass


class IntInOut(SameInOut[int]):
    pass


class Pairwise(Node[*Ts, T], Generic[T, *Ts]):
    pass


class TestDeclaredTypes(unittest.TestCase):
    """Upstream and downstream types are read from `Node[...]` and subclass bases."""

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

    def test_type_variables_of_a_generic_subclass_are_substituted(self):
        for name, factory in (
            ("instance", SameInOut[int]),
            ("subclass", IntInOut),
            ("subclass of subclass", type("Sub", (IntInOut,), {})),
        ):
            with self.subTest(declared=name):
                node = factory(wait_on_no_upstream="error")
                with self.assertRaises(TypeError):
                    node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))
                node.subscribe_to(Node[None, int](wait_on_no_upstream="ignore"))
                Node[int, None](wait_on_no_upstream="error").subscribe_to(
                    factory(wait_on_no_upstream="error")
                )
                with self.assertRaises(TypeError):
                    Node[str, None](wait_on_no_upstream="error").subscribe_to(
                        factory(wait_on_no_upstream="error")
                    )

    def test_type_variable_tuple_of_a_generic_subclass_is_substituted(self):
        node = Pairwise[bytes, int, str](wait_on_no_upstream="error")
        with self.assertRaises(TypeError):
            node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))
        node.subscribe_to(Node[None, int](wait_on_no_upstream="ignore"))
        node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))
        with self.assertRaises(ValueError):
            node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))
        Node[bytes, None](wait_on_no_upstream="error").subscribe_to(
            Pairwise[bytes, int, str](wait_on_no_upstream="error")
        )

    def test_unspecialised_generic_subclass_accepts_anything(self):
        node = SameInOut(wait_on_no_upstream="error")
        node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))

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

    def test_any_nested_inside_a_parameter_keeps_its_side_meaning(self):
        # The downstream's `Any` stays a wildcard and the upstream's stays strict,
        # even though parameters are compared in the reverse direction.
        self.assertAccepted(Callable[[list[int]], int], Callable[[list[Any]], int])
        self.assertRejected(Callable[[list[Any]], int], Callable[[list[int]], int])
        self.assertAccepted(Callable[[list[Any]], int], Callable[[list[Any]], int])
        self.assertAccepted(
            Callable[[dict[str, int]], int], Callable[[dict[str, Any]], int]
        )
        self.assertRejected(
            Callable[[dict[str, Any]], int], Callable[[dict[str, int]], int]
        )

    def test_nested_callables_flip_direction_twice(self):
        # A callback's parameters sit in a covariant position again.
        self.assertAccepted(
            Callable[[Callable[[int], None]], None],
            Callable[[Callable[[object], None]], None],
        )
        self.assertRejected(
            Callable[[Callable[[object], None]], None],
            Callable[[Callable[[int], None]], None],
        )
        self.assertAccepted(
            Callable[[Callable[[Any], None]], None],
            Callable[[Callable[[Any], None]], None],
        )
        self.assertAccepted(
            Callable[[Callable[[int], None]], None],
            Callable[[Callable[[Any], None]], None],
        )
        self.assertRejected(
            Callable[[Callable[[Any], None]], None],
            Callable[[Callable[[int], None]], None],
        )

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


IntThenTs = tuple[int, *Ts]
StrThenTs = tuple[str, *Ts]


class Pair(tuple[int, str]):
    pass


class LabelledPair(Pair):
    pass


class IntPair(tuple[int, int]):
    pass


class Ints(tuple[int, ...]):
    pass


class Point(NamedTuple):
    x: int
    y: int


class Labelled(NamedTuple):
    label: str
    value: int


UntypedPair = namedtuple("UntypedPair", "a b")


class Cell(NamedTuple, Generic[T]):
    row: int
    value: T


class TestTuples(CompatTestCase):
    def test_fixed_tuples_compare_positionally_with_equal_length(self):
        self.assertAccepted(tuple[bool, str], tuple[int, str])
        self.assertRejected(tuple[int, str], tuple[str, int])
        self.assertRejected(tuple[int, str], tuple[int])
        self.assertRejected(tuple[int], tuple[int, str])

    def test_fixed_tuple_is_accepted_by_unbounded_tuple_of_fitting_items(self):
        self.assertAccepted(tuple[int, int], tuple[int, ...])
        self.assertAccepted(tuple[int, bool], tuple[int, ...])
        self.assertRejected(tuple[int, str], tuple[int, ...])

    def test_unbounded_tuple_is_rejected_by_any_fixed_length(self):
        self.assertRejected(tuple[int, ...], tuple[int, int])
        self.assertRejected(tuple[int, ...], tuple[int])
        self.assertRejected(tuple[int, ...], tuple[()])

    def test_tuple_counts_as_union_of_its_items_against_sequences(self):
        self.assertAccepted(tuple[int, str], Sequence[int | str])
        self.assertAccepted(tuple[int, str], Iterable[int | str])
        self.assertRejected(tuple[int, str], Sequence[int])
        self.assertRejected(tuple[int, str], Sequence[bytes])
        self.assertAccepted(tuple[int, ...], Sequence[int])
        self.assertRejected(tuple[int, ...], Sequence[str])
        self.assertAccepted(tuple[int, *tuple[str, ...]], Iterable[int | str])
        self.assertRejected(tuple[int, *tuple[str, ...]], Iterable[str])

    def test_tuple_is_rejected_by_unrelated_classes(self):
        self.assertRejected(tuple[int, str], list[int | str])
        self.assertRejected(tuple[()], list[int])
        self.assertRejected(tuple[int], Mapping[int, int])

    def test_fixed_tuple_is_accepted_by_pep646_tuple_it_fits(self):
        self.assertAccepted(tuple[int, str], tuple[int, *tuple[str, ...]])
        self.assertAccepted(tuple[int], tuple[int, *tuple[str, ...]])
        self.assertAccepted(
            tuple[int, str, str, bytes], tuple[int, *tuple[str, ...], bytes]
        )
        self.assertRejected(tuple[int, str], tuple[int, *tuple[str, ...], bytes])
        self.assertRejected(tuple[str, str], tuple[int, *tuple[str, ...]])

    def test_pep646_tuple_is_rejected_by_fixed_tuple(self):
        self.assertRejected(tuple[int, *tuple[str, ...]], tuple[int, str])
        self.assertRejected(tuple[int, *tuple[str, ...]], tuple[int])

    def test_pep646_tuples_need_enough_fixed_items(self):
        self.assertAccepted(tuple[int, *tuple[str, ...]], tuple[int, *tuple[str, ...]])
        self.assertAccepted(tuple[int, *tuple[int, ...]], tuple[int, ...])
        self.assertAccepted(
            tuple[int, int, *tuple[str, ...]], tuple[int, *tuple[int | str, ...]]
        )
        self.assertRejected(tuple[int, ...], tuple[int, *tuple[int, ...]])
        self.assertRejected(
            tuple[int, *tuple[str, ...]], tuple[int, *tuple[str, ...], bytes]
        )
        self.assertRejected(
            tuple[int, *tuple[str, ...], bytes], tuple[int, *tuple[str, ...]]
        )

    def test_every_length_of_an_unbounded_upstream_must_fit(self):
        # Stricter than pyright, which accepts the first pair even though the
        # upstream may produce `(1,)`, whose last item is not a str.
        self.assertRejected(
            tuple[int, *tuple[str, ...]], tuple[*tuple[int | str, ...], str]
        )
        self.assertRejected(
            tuple[int, *tuple[int, ...]], tuple[*tuple[int, ...], int, int]
        )
        self.assertRejected(tuple[str, *tuple[int, ...]], tuple[*tuple[str, ...], int])
        self.assertAccepted(tuple[int, *tuple[int, ...]], tuple[*tuple[int, ...], int])
        self.assertAccepted(
            tuple[int, *tuple[str, ...], str], tuple[*tuple[int | str, ...], str]
        )
        self.assertAccepted(
            tuple[int, *tuple[bool, ...], int], tuple[int, *tuple[int, ...], int]
        )
        self.assertRejected(
            tuple[int, *tuple[str, ...]], tuple[*tuple[int | str, ...], int]
        )
        self.assertRejected(
            tuple[int, int, *tuple[str, ...]], tuple[int, *tuple[int | str, ...], int]
        )

    def test_unpack_spelling_is_equivalent_to_star(self):
        self.assertAccepted(tuple[int, str], tuple[int, Unpack[tuple[str, ...]]])  # noqa: UP044
        self.assertRejected(tuple[int, Unpack[tuple[str, ...]]], tuple[int, str])  # noqa: UP044

    def test_empty_tuple_is_accepted_only_by_empty_or_unbounded_tuple(self):
        self.assertAccepted(tuple[()], tuple[()])
        self.assertAccepted(tuple[()], tuple[int, ...])
        self.assertAccepted(tuple[()], tuple[*tuple[str, ...]])
        self.assertAccepted(tuple[()], Sequence[int])
        self.assertRejected(tuple[()], tuple[int])
        self.assertRejected(tuple[int], tuple[()])
        self.assertRejected(tuple[()], tuple[int, *tuple[str, ...]])

    def test_type_var_tuple_items_are_unknown(self):
        self.assertAccepted(IntThenTs, tuple[int, *tuple[str, ...]])
        self.assertRejected(StrThenTs, tuple[int, *tuple[str, ...]])
        self.assertRejected(IntThenTs, tuple[int, str])

    def test_tuples_are_compared_when_nested(self):
        self.assertAccepted(list[tuple[int, int]], list[tuple[int, ...]])
        self.assertRejected(list[tuple[int, ...]], list[tuple[int, int]])
        self.assertAccepted(
            dict[str, tuple[int, str]], Mapping[str, Sequence[int | str]]
        )
        self.assertRejected(dict[str, tuple[int, str]], Mapping[str, Sequence[int]])

    def test_bare_tuple_accepts_every_tuple(self):
        self.assertAccepted(tuple[int, str], tuple)
        self.assertAccepted(tuple[int, *tuple[str, ...]], tuple)
        self.assertAccepted(tuple[()], tuple)


class TestTupleSubclasses(CompatTestCase):
    def test_subclass_follows_its_tuple_base(self):
        self.assertAccepted(IntPair, tuple[int, ...])
        self.assertAccepted(IntPair, tuple[int, int])
        self.assertAccepted(Pair, tuple[int, str])
        self.assertAccepted(LabelledPair, tuple[int, str])
        self.assertRejected(Pair, tuple[int, ...])
        self.assertRejected(LabelledPair, tuple[int, ...])
        self.assertRejected(Pair, tuple[str, int])
        self.assertRejected(Ints, tuple[int, int])
        self.assertAccepted(Ints, tuple[int, ...])

    def test_subclass_counts_as_union_of_its_items_against_sequences(self):
        self.assertAccepted(IntPair, Sequence[int])
        self.assertAccepted(Pair, Sequence[int | str])
        self.assertRejected(Pair, Sequence[int])

    def test_subclasses_are_still_compared_as_classes(self):
        self.assertAccepted(LabelledPair, Pair)
        self.assertRejected(Pair, LabelledPair)
        self.assertRejected(Pair, IntPair)
        self.assertRejected(tuple[int, str], Pair)

    def test_named_tuple_uses_its_field_types(self):
        self.assertAccepted(Point, tuple[int, int])
        self.assertAccepted(Point, tuple[int, ...])
        self.assertAccepted(Point, Sequence[int])
        self.assertAccepted(Labelled, tuple[str, int])
        self.assertRejected(Labelled, tuple[int, ...])
        self.assertRejected(Labelled, Sequence[str])
        self.assertRejected(Point, tuple[int, int, int])
        self.assertAccepted(Point, Point)
        self.assertRejected(Point, Labelled)

    def test_untyped_namedtuple_has_unknown_items_but_a_fixed_length(self):
        self.assertAccepted(UntypedPair, tuple[int, str])
        self.assertRejected(UntypedPair, tuple[int])

    def test_generic_named_tuple_substitutes_its_parameters(self):
        self.assertAccepted(Cell[int], tuple[int, ...])
        self.assertRejected(Cell[str], tuple[int, ...])
        self.assertAccepted(Cell[str], tuple[int, str])

    def test_subclasses_are_compared_when_nested(self):
        self.assertAccepted(list[Point], list[tuple[int, int]])
        self.assertRejected(list[Labelled], Sequence[tuple[int, int]])


T_co = TypeVar("T_co", covariant=True)


class Box2(Generic[T_co]):
    """A covariant box."""


class TestNumericPromotion(CompatTestCase):
    """`int` → `float` and `int`/`float` → `complex`, as PEP 484 and pyright allow."""

    def test_scalars_are_promoted(self):
        self.assertAccepted(int, float)
        self.assertAccepted(int, complex)
        self.assertAccepted(float, complex)
        self.assertAccepted(bool, float)
        self.assertAccepted(bool, complex)

    def test_promotion_is_one_way(self):
        self.assertRejected(float, int)
        self.assertRejected(complex, float)
        self.assertRejected(complex, int)

    def test_promotion_applies_inside_unions_callables_and_tuples(self):
        self.assertAccepted(int | None, float | None)
        self.assertAccepted(
            Optional[int],  # noqa: UP045
            Union[float, str, None],  # noqa: UP007
        )
        self.assertAccepted(Callable[[], int], Callable[[], float])
        self.assertAccepted(Callable[[float], None], Callable[[int], None])
        self.assertRejected(Callable[[int], None], Callable[[float], None])
        self.assertAccepted(tuple[int, float], tuple[float, complex])
        self.assertAccepted(tuple[int, ...], tuple[float, ...])
        self.assertRejected(tuple[float, ...], tuple[int, ...])

    def test_covariant_containers_promote_their_items(self):
        self.assertAccepted(Sequence[int], Sequence[float])
        self.assertAccepted(list[int], Sequence[float])
        self.assertAccepted(tuple[int, ...], Sequence[complex])
        self.assertAccepted(frozenset[bool], frozenset[float])
        self.assertAccepted(Mapping[str, int], Mapping[str, float])
        self.assertAccepted(Box2[int], Box2[float])

    def test_invariant_containers_promote_like_they_accept_subclasses(self):
        # `list[bool]` → `list[int]` is accepted, so `list[int]` → `list[float]` is too.
        self.assertAccepted(list[bool], list[int])
        self.assertAccepted(list[int], list[float])
        self.assertAccepted(list[bool], list[complex])
        self.assertAccepted(dict[str, int], dict[str, float])
        self.assertAccepted(Mapping[int, str], Mapping[float, str])
        self.assertAccepted(Box[int], Box[float])
        self.assertAccepted(list[Sequence[int]], list[Sequence[float]])
        self.assertAccepted(Sequence[list[int]], Sequence[list[float]])
        self.assertAccepted(list[Callable[[float], None]], list[Callable[[int], None]])

    def test_promotion_inside_invariant_containers_is_still_one_way(self):
        self.assertRejected(list[float], list[int])
        self.assertRejected(dict[str, complex], dict[str, float])
        self.assertRejected(list[Callable[[int], None]], list[Callable[[float], None]])


class TestAnnotated(CompatTestCase):
    def test_metadata_is_ignored_on_both_sides(self):
        self.assertAccepted(Annotated[int, "ms"], int)
        self.assertAccepted(int, Annotated[int, "ms"])
        self.assertAccepted(Annotated[bool, "flag"], Annotated[int, "ms"])
        self.assertRejected(Annotated[int, "ms"], str)
        self.assertRejected(str, Annotated[int, "ms"])

    def test_metadata_is_ignored_when_nested(self):
        self.assertAccepted(list[Annotated[int, "ms"]], list[int])
        self.assertAccepted(dict[str, int], Mapping[str, Annotated[int, "ms"]])
        self.assertRejected(list[Annotated[int, "ms"]], list[str])

    def test_slot_types_drop_the_metadata(self):
        def sink(value: Annotated[int, "ms"]) -> None: ...

        for name, node in (
            ("declared", Node[Annotated[int, "ms"], None](wait_on_no_upstream="error")),
            ("target", Node(target=sink, wait_on_no_upstream="error")),
        ):
            with (
                self.subTest(slots=name),
                self.assertRaisesRegex(TypeError, r"its slots \(<class 'int'>\)"),
            ):
                node.subscribe_to(Node[None, str](wait_on_no_upstream="ignore"))

    def test_target_annotation_with_metadata(self):
        def sink(value: Annotated[int, "ms"]) -> None: ...

        Node[int, None](target=sink, wait_on_no_upstream="error").subscribe_to(
            Node[None, bool](wait_on_no_upstream="ignore")
        )
        with self.assertRaises(TypeError):
            Node(target=sink, wait_on_no_upstream="error").subscribe_to(
                Node[None, str](wait_on_no_upstream="ignore")
            )


class Color(Enum):
    RED = 1
    GREEN = 2


class TestLiteral(CompatTestCase):
    def test_literal_upstream_is_accepted_as_the_type_of_its_values(self):
        self.assertAccepted(Literal["a"], str)
        self.assertAccepted(Literal["a", "b"], str)
        self.assertAccepted(Literal[True], int)
        self.assertAccepted(Literal[1], float)
        self.assertAccepted(Literal[Color.RED], Color)
        self.assertAccepted(Literal["a", 1], str | int)
        self.assertAccepted(Literal[None], None)  # noqa: PYI061
        self.assertRejected(Literal["a", 1], str)
        self.assertRejected(Literal[1], str)

    def test_literal_downstream_rejects_the_plain_type(self):
        self.assertRejected(str, Literal["a"])
        self.assertRejected(bool, Literal[True, False])
        self.assertRejected(Color, Literal[Color.RED])

    def test_literals_compare_their_values(self):
        self.assertAccepted(Literal["a"], Literal["a", "b"])
        self.assertAccepted(Literal["b", "a"], Literal["a", "b"])
        self.assertAccepted(Literal["a"], Literal["a"] | Literal["b"])  # noqa: PYI030
        self.assertAccepted(Literal["a", "b"], Literal["a"] | Literal["b"])  # noqa: PYI030
        self.assertRejected(Literal["a", "c"], Literal["a", "b"])
        self.assertRejected(Literal[1], Literal[True])
        self.assertRejected(Literal[True], Literal[1])

    def test_literals_are_compared_when_nested(self):
        self.assertAccepted(list[Literal["a"]], Sequence[str])
        self.assertAccepted(tuple[Literal[1], str], tuple[int, str])
        self.assertRejected(list[str], list[Literal["a"]])


UserId = NewType("UserId", int)
OrderId = NewType("OrderId", int)
AdminId = NewType("AdminId", UserId)


class TestNewType(CompatTestCase):
    def test_new_type_upstream_is_accepted_as_its_supertype(self):
        self.assertAccepted(UserId, int)
        self.assertAccepted(UserId, float)
        self.assertAccepted(AdminId, UserId)
        self.assertAccepted(AdminId, int)
        self.assertAccepted(list[UserId], Sequence[int])

    def test_new_type_downstream_accepts_only_itself(self):
        self.assertAccepted(UserId, UserId)
        self.assertRejected(int, UserId)
        self.assertRejected(OrderId, UserId)
        self.assertRejected(UserId, AdminId)
        self.assertRejected(list[int], list[UserId])


class HasData(Protocol):
    def data(self) -> bytes: ...


class HasMoreData(HasData, Protocol):
    def more(self) -> int: ...


class HasSize(Protocol):
    size: int


class Reader(Protocol[T_co]):
    def read(self) -> T_co: ...


class TakesInt(Protocol):
    def write(self, item: int, /) -> None: ...


class IntCallback(Protocol):
    def __call__(self, item: int, /) -> None: ...


class Chained(Protocol):
    def next(self) -> "Chained": ...


class Addable(Protocol):
    def add(self, other: Self) -> Self: ...


class Camera:
    def data(self) -> bytes:
        return b""


class Microphone:
    def data(self) -> str:
        return ""


class Blank:
    pass


class ExplicitCamera(HasData):
    def data(self) -> bytes:
        return b""


class Sized3:
    size: int = 3


class IntReader:
    def read(self) -> int:
        return 0


class GenericReader(Generic[T]):
    def read(self) -> T:
        raise NotImplementedError


class ObjectWriter:
    def write(self, item: object, /) -> None: ...


class BoolWriter:
    def write(self, item: bool, /) -> None: ...


class Link:
    def next(self) -> "Link":
        return self


class Money:
    def add(self, other: "Money") -> "Money":
        return self


class AssignedSize:
    def __init__(self) -> None:
        self.size = 3


class AnnotatedAssignedSize:
    def __init__(self) -> None:
        self.size: int = 3


class StrAssignedSize:
    def __init__(self) -> None:
        self.size: str = "3"


class ResetSize:
    def reset(self) -> None:
        self.size = 0


class InheritedStrSize(StrAssignedSize):
    pass


class Greeter(Protocol):
    def greet(self, who: str) -> str: ...


class KeywordGreeter(Protocol):
    def greet(self, *, who: str) -> str: ...


class OptionalKeywordGreeter(Protocol):
    def greet(self, *, who: str = "") -> str: ...


class KeywordOnly:
    def greet(self, *, who: str) -> str:
        return who


class KeywordOnlyObject:
    def greet(self, *, who: object) -> str:
        return ""


class KeywordOnlyInt:
    def greet(self, *, who: int) -> str:
        return ""


class KeywordOnlyRenamed:
    def greet(self, *, name: str) -> str:
        return name


class PositionalOnly:
    def greet(self, who: str, /) -> str:
        return who


class Renamed:
    def greet(self, name: str) -> str:
        return name


class ExtraOptional:
    def greet(self, who: str, loud: bool = False, *, end: str = "") -> str:
        return who


class ExtraRequired:
    def greet(self, who: str, loud: bool) -> str:
        return who


class ExtraKeywordRequired:
    def greet(self, who: str, *, loud: bool) -> str:
        return who


class StarArgs:
    def greet(self, *args: str) -> str:
        return ""


class StarArgsAndKwargs:
    def greet(self, *args: str, **kwargs: str) -> str:
        return ""


class OnlyKwargs:
    def greet(self, **kwargs: str) -> str:
        return ""


class UntypedGreeter:
    def greet(self, who):  # pyright: ignore[reportMissingParameterType, reportUnknownParameterType]
        return who  # pyright: ignore[reportUnknownVariableType]


class UntypedKeywordOnly:
    def greet(self, *, who):  # pyright: ignore[reportMissingParameterType, reportUnknownParameterType]
        return who  # pyright: ignore[reportUnknownVariableType]


class IntReaderProtocol(Reader[int], Protocol):
    pass


class StrReader:
    def read(self) -> str:
        return ""


class StrGenericReader(GenericReader[str]):
    pass


class IntGenericReader(GenericReader[int]):
    pass


class SizeOf(Generic[T]):
    size: T


class StrSizeOf(SizeOf[str]):
    pass


class IntSizeOf(SizeOf[int]):
    pass


class TestProtocols(CompatTestCase):
    def test_structural_implementation_is_accepted(self):
        self.assertAccepted(Camera, HasData)
        self.assertAccepted(Sized3, HasSize)
        self.assertAccepted(list[Camera], Sequence[HasData])

    def test_missing_or_mismatched_members_are_rejected(self):
        self.assertRejected(Blank, HasData)
        self.assertRejected(Microphone, HasData)
        self.assertRejected(Camera, HasSize)

    def test_explicit_subclass_is_accepted(self):
        self.assertAccepted(ExplicitCamera, HasData)

    def test_protocols_compare_with_each_other(self):
        self.assertAccepted(HasMoreData, HasData)
        self.assertRejected(HasData, HasMoreData)
        self.assertRejected(HasData, Camera)

    def test_generic_protocol_substitutes_its_parameters(self):
        self.assertAccepted(IntReader, Reader[int])
        self.assertAccepted(IntReader, Reader[float])
        self.assertAccepted(IntReader, Reader)
        self.assertRejected(IntReader, Reader[str])
        self.assertAccepted(GenericReader[int], Reader[int])
        self.assertRejected(GenericReader[str], Reader[int])

    def test_method_parameters_are_contravariant(self):
        self.assertAccepted(ObjectWriter, TakesInt)
        self.assertRejected(BoolWriter, TakesInt)

    def test_callable_is_compared_with_a_callback_protocol(self):
        self.assertAccepted(Callable[[object], None], IntCallback)
        self.assertRejected(Callable[[bool], None], IntCallback)
        self.assertRejected(Callable[[int], None], HasData)

    def test_recursive_protocols_terminate(self):
        self.assertAccepted(Link, Chained)
        self.assertAccepted(Money, Addable)
        self.assertRejected(Camera, Chained)

    def test_attributes_assigned_in_methods_are_members(self):
        self.assertAccepted(AssignedSize, HasSize)
        self.assertAccepted(AnnotatedAssignedSize, HasSize)
        self.assertAccepted(ResetSize, HasSize)
        self.assertRejected(StrAssignedSize, HasSize)
        self.assertRejected(InheritedStrSize, HasSize)

    def test_method_parameters_are_matched_by_kind_and_name(self):
        self.assertAccepted(ExtraOptional, Greeter)
        self.assertAccepted(StarArgsAndKwargs, Greeter)
        self.assertAccepted(UntypedGreeter, Greeter)
        self.assertRejected(KeywordOnly, Greeter)
        self.assertRejected(PositionalOnly, Greeter)
        self.assertRejected(Renamed, Greeter)
        self.assertRejected(ExtraRequired, Greeter)
        self.assertRejected(ExtraKeywordRequired, Greeter)
        self.assertRejected(StarArgs, Greeter)
        self.assertRejected(UntypedKeywordOnly, Greeter)

    def test_keyword_only_parameters_are_compared_by_name(self):
        self.assertAccepted(KeywordOnly, KeywordGreeter)
        self.assertAccepted(KeywordOnlyObject, KeywordGreeter)
        self.assertAccepted(ExtraOptional, KeywordGreeter)
        self.assertAccepted(OnlyKwargs, KeywordGreeter)
        self.assertRejected(KeywordOnlyInt, KeywordGreeter)
        self.assertRejected(KeywordOnlyRenamed, KeywordGreeter)
        self.assertRejected(PositionalOnly, KeywordGreeter)

    def test_optional_parameter_needs_a_default(self):
        self.assertRejected(KeywordOnly, OptionalKeywordGreeter)
        self.assertRejected(KeywordOnlyObject, OptionalKeywordGreeter)

    def test_members_inherited_through_a_parameterised_base_are_substituted(self):
        self.assertRejected(StrReader, IntReaderProtocol)
        self.assertAccepted(IntReader, IntReaderProtocol)
        self.assertRejected(StrGenericReader, Reader[int])
        self.assertAccepted(IntGenericReader, Reader[int])
        self.assertRejected(StrSizeOf, HasSize)
        self.assertAccepted(IntSizeOf, HasSize)

    def test_target_annotated_with_a_protocol(self):
        def sink(frame: HasData) -> None: ...

        node = Node[Camera, None](target=sink, wait_on_no_upstream="error")
        node.subscribe_to(Node[None, Camera](wait_on_no_upstream="ignore"))
        with self.assertRaises(TypeError):
            Node(target=sink, wait_on_no_upstream="error").subscribe_to(
                Node[None, Microphone](wait_on_no_upstream="ignore")
            )


class TestSpecialFormsAtRuntime(UpstreamCheckCase):
    """Data typed with the forms above passes the runtime check, wrong data does not."""

    def test_annotated(self):
        self.assertAccepted(1, Annotated[int, "ms"])
        self.assertRejected("1", Annotated[int, "ms"])

    def test_literal(self):
        self.assertAccepted("a", Literal["a", "b"])
        self.assertRejected("c", Literal["a", "b"])

    def test_new_type(self):
        self.assertAccepted(1, UserId)
        self.assertRejected("1", UserId)

    def test_protocol(self):
        camera = Camera()
        self.assertAccepted(camera, HasData)
        self.assertRejected(Blank(), HasData)


if __name__ == "__main__":
    unittest.main()
