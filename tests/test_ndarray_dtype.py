"""NDArray dtype checks, at subscribe time and at run time."""

from collections.abc import Callable
from typing import Any, TypeVar

import numpy as np
from numpy.typing import NDArray
from typing_extensions import TypeAliasType

from tests.test_type_compat import CompatTestCase

ScalarT = TypeVar("ScalarT", bound=np.generic)

# numpy >= 2.5 defines `NDArray` as a PEP 695 type alias, older versions as a plain
# generic alias of `ndarray`. Which one `NDArray` is depends on the installed numpy,
# so both spellings are also built explicitly here.
AliasNDArray = TypeAliasType(
    "AliasNDArray",
    np.ndarray[tuple[Any, ...], np.dtype[ScalarT]],
    type_params=(ScalarT,),
)


def legacy_ndarray(scalar: Any) -> Any:
    return np.ndarray[Any, np.dtype[scalar]]


def ndarray_alias(scalar: Any) -> Any:
    return NDArray[scalar]


def explicit_alias(scalar: Any) -> Any:
    return AliasNDArray[scalar]


SPELLINGS: dict[str, Callable[[Any], Any]] = {
    "NDArray": ndarray_alias,
    "type alias": explicit_alias,
    "ndarray[Any, dtype[...]]": legacy_ndarray,
}


class TestSubscribeNDArray(CompatTestCase):
    def test_mismatched_dtype_is_rejected(self):
        for up in SPELLINGS.values():
            for down in SPELLINGS.values():
                self.assertRejected(up(np.uint8), down(np.str_))
                self.assertRejected(up(np.float64), down(np.uint8))

    def test_matching_dtype_is_accepted(self):
        for up in SPELLINGS.values():
            for down in SPELLINGS.values():
                self.assertAccepted(up(np.uint8), down(np.uint8))

    def test_dtype_subclass_is_accepted(self):
        for up in SPELLINGS.values():
            for down in SPELLINGS.values():
                self.assertAccepted(up(np.float64), down(np.floating))
                self.assertRejected(up(np.floating), down(np.float64))

    def test_bare_ndarray_downstream_accepts_any_dtype(self):
        for bare in (NDArray, AliasNDArray, np.ndarray, NDArray[Any]):
            for up in SPELLINGS.values():
                self.assertAccepted(up(np.uint8), bare)

    def test_bare_ndarray_upstream_is_unchecked(self):
        for bare in (NDArray, AliasNDArray, np.ndarray):
            for down in SPELLINGS.values():
                self.assertAccepted(bare, down(np.uint8))

    def test_explicit_any_dtype_upstream_needs_a_wildcard_downstream(self):
        for up in SPELLINGS.values():
            self.assertRejected(up(Any), NDArray[np.uint8])
            self.assertAccepted(up(Any), NDArray[Any])
            self.assertAccepted(up(Any), NDArray)

    def test_dtype_union_is_compared_as_a_union(self):
        self.assertAccepted(NDArray[np.uint8], NDArray[np.uint8 | np.int8])
        self.assertRejected(NDArray[np.uint8 | np.int8], NDArray[np.uint8])

    def test_nested_ndarray_is_checked(self):
        self.assertAccepted(list[NDArray[np.uint8]], list[NDArray[np.uint8]])
        self.assertRejected(list[NDArray[np.uint8]], list[NDArray[np.str_]])
        self.assertRejected(
            dict[str, AliasNDArray[np.uint8]], dict[str, legacy_ndarray(np.str_)]
        )

    def test_ndarray_is_not_another_type(self):
        self.assertRejected(NDArray[np.uint8], list[int])
        self.assertRejected(list[int], NDArray[np.uint8])
        self.assertRejected(int, AliasNDArray[np.uint8])

    def test_ndarray_subclass_is_accepted_but_not_the_reverse(self):
        self.assertAccepted(np.memmap[Any, np.dtype[np.uint8]], NDArray[np.uint8])
        self.assertRejected(np.memmap[Any, np.dtype[np.uint8]], NDArray[np.str_])
        self.assertRejected(NDArray[np.uint8], np.memmap[Any, np.dtype[np.uint8]])
