import unittest
from typing import TYPE_CHECKING, Optional, Union

from realtime_pipeline import Node
from realtime_pipeline.utils.typings import (
    is_type_compatible,
    node_downstream_from_class,
    node_downstream_from_instance,
    node_upstream_from_class,
    node_upstream_from_instance,
)


class TestTyping(unittest.TestCase):
    """Test typing-related functionalities of Node class"""

    class Inherited(Node[int, float, str]):
        pass

    Direct = Node[int, float, str]

    def setUp(self) -> None:
        super().setUp()
        self.node_direct = TestTyping.Direct()

        self.node_inherited = TestTyping.Inherited()

    ##### Tests for upstream type detection #####

    def test_upstream_when_supplied_inherit_class(self):
        """Test upstream arity detection when concrete types are supplied"""
        upstreams = node_upstream_from_class(TestTyping.Inherited)
        self.assertIsNotNone(upstreams)
        if TYPE_CHECKING:
            assert isinstance(upstreams, tuple)
        self.assertTupleEqual(upstreams, (int, float))

    def test_upstream_when_supplied_inherit_instance(self):
        """Test upstream arity detection when concrete types are supplied"""
        upstreams = node_upstream_from_instance(self.node_inherited)
        self.assertIsNotNone(upstreams)
        if TYPE_CHECKING:
            assert isinstance(upstreams, tuple)
        self.assertTupleEqual(upstreams, (int, float))

    def test_upstream_when_supplied_direct_class(self):
        """Test upstream arity detection when concrete types are supplied"""
        upstreams = node_upstream_from_class(TestTyping.Direct)
        self.assertIsNotNone(upstreams)
        if TYPE_CHECKING:
            assert isinstance(upstreams, tuple)
        self.assertTupleEqual(upstreams, (int, float))

    def test_upstream_when_supplied_direct_instance(self):
        """Test upstream arity detection when concrete types are supplied"""
        upstreams = node_upstream_from_instance(self.node_direct)
        self.assertIsNotNone(upstreams)
        if TYPE_CHECKING:
            assert isinstance(upstreams, tuple)
        self.assertTupleEqual(upstreams, (int, float))

    def test_upstream_when_generic_instance(self):
        """Test upstream arity detection when generic types are used"""
        generic_node = Node()
        upstreams = node_upstream_from_instance(generic_node)
        self.assertIsNone(upstreams)

    def test_upstream_when_generic_class(self):
        """Test upstream arity detection when generic types are used"""
        upstreams = node_upstream_from_class(Node)
        self.assertIsNone(upstreams)

    ##### Tests for downstream type detection #####

    def test_downstream_when_supplied_inherit_class(self):
        """Test downstream type detection when concrete types are supplied"""
        downstream = node_downstream_from_class(TestTyping.Inherited)
        self.assertEqual(downstream, str)

    def test_downstream_when_supplied_inherit_instance(self):
        """Test downstream type detection when concrete types are supplied"""
        downstream = node_downstream_from_instance(self.node_inherited)
        self.assertEqual(downstream, str)

    def test_downstream_when_supplied_direct_class(self):
        """Test downstream type detection when concrete types are supplied"""
        downstream = node_downstream_from_class(TestTyping.Direct)
        self.assertEqual(downstream, str)

    def test_downstream_when_supplied_direct_instance(self):
        """Test downstream type detection when concrete types are supplied"""
        downstream = node_downstream_from_instance(self.node_direct)
        self.assertEqual(downstream, str)

    def test_downstream_when_generic_class(self):
        """Test downstream type detection when generic types are used"""
        downstream = node_downstream_from_class(Node)
        self.assertIsNone(downstream)

    def test_downstream_when_generic_instance(self):
        """Test downstream type detection when generic types are used"""
        generic_node = Node()
        downstream = node_downstream_from_instance(generic_node)
        self.assertIsNone(downstream)


class TestIsTypeCompatibleUnions(unittest.TestCase):
    """`X | None` (PEP 604) and `Optional[X]` / `Union[X, None]` must behave alike.

    On Python 3.11-3.13 ``get_origin(int | None)`` is ``types.UnionType`` while
    ``get_origin(Optional[int])`` is ``typing.Union``; they only became the same
    object in Python 3.14.
    """

    UNION_SPELLINGS = (
        ("pep604", int | None),
        # Legacy spellings are kept on purpose: this class checks they still work.
        ("optional", Optional[int]),  # noqa: UP045
        ("union", Union[int, None]),  # noqa: UP007
    )

    def test_concrete_is_compatible_with_union_expected(self):
        for name, expected in self.UNION_SPELLINGS:
            with self.subTest(expected=name):
                self.assertTrue(is_type_compatible(int, expected))

    def test_unrelated_type_is_not_compatible_with_union_expected(self):
        for name, expected in self.UNION_SPELLINGS:
            with self.subTest(expected=name):
                self.assertFalse(is_type_compatible(str, expected))

    def test_union_actual_is_not_compatible_with_concrete_expected(self):
        for name, actual in self.UNION_SPELLINGS:
            with self.subTest(actual=name):
                self.assertFalse(is_type_compatible(actual, int))

    def test_union_actual_is_compatible_with_union_expected(self):
        for actual_name, actual in self.UNION_SPELLINGS:
            for expected_name, expected in self.UNION_SPELLINGS:
                with self.subTest(actual=actual_name, expected=expected_name):
                    self.assertTrue(is_type_compatible(actual, expected))
