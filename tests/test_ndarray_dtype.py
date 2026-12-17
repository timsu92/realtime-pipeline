"""NDArray dtype checks, at subscribe time and at run time."""

import subprocess
import sys
import textwrap
import unittest
from collections.abc import Callable, Sequence
from typing import Any, TypeVar

import numpy as np
from numpy.typing import NDArray
from typing_extensions import TypeAliasType

from tests.test_pep646_runtime import run_upstream_check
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

    def test_dtype_is_not_numerically_promoted(self):
        for up in SPELLINGS.values():
            for down in SPELLINGS.values():
                self.assertRejected(up(np.int64), down(np.float64))
                self.assertRejected(up(np.float64), down(np.complex128))
        self.assertRejected(Sequence[NDArray[np.int64]], Sequence[NDArray[np.float64]])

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


class TestRuntimeNDArray(unittest.TestCase):
    def assertAccepted(self, value: Any, expected: Any, **options: Any) -> None:
        with self.subTest(expected=expected):
            run = run_upstream_check(value, expected, **options)
            self.assertEqual(run.errors, [])
            self.assertIs(run.received[0], value)

    def assertRejected(self, value: Any, expected: Any, **options: Any) -> None:
        with self.subTest(expected=expected):
            run = run_upstream_check(value, expected, **options)
            self.assertEqual(run.received, [])
            self.assertEqual(len(run.errors), 1)
            self.assertIsInstance(run.errors[0], TypeError)

    def test_wrong_dtype_is_rejected(self):
        array = np.zeros(3, dtype=np.float64)
        for spelling in SPELLINGS.values():
            self.assertRejected(array, spelling(np.uint8))

    def test_matching_dtype_is_accepted(self):
        array = np.zeros(3, dtype=np.uint8)
        for spelling in SPELLINGS.values():
            self.assertAccepted(array, spelling(np.uint8))
            self.assertAccepted(array, spelling(np.integer))
            self.assertAccepted(array, spelling(np.uint8 | np.str_))

    def test_bare_ndarray_accepts_any_dtype(self):
        array = np.zeros(3, dtype=np.float64)
        for bare in (NDArray, AliasNDArray, np.ndarray, NDArray[Any]):
            self.assertAccepted(array, bare)

    def test_non_array_is_rejected(self):
        for spelling in SPELLINGS.values():
            self.assertRejected([1, 2, 3], spelling(np.uint8))

    def test_nested_array_dtype_is_checked(self):
        good = np.zeros(3, dtype=np.uint8)
        bad = np.zeros(3, dtype=np.float64)
        self.assertRejected([bad], list[NDArray[np.uint8]])
        self.assertRejected({"a": bad}, dict[str, AliasNDArray[np.uint8]])
        self.assertAccepted([good, good], list[legacy_ndarray(np.uint8)])

    def test_collection_strategy_applies_to_nested_arrays(self):
        good = np.zeros(3, dtype=np.uint8)
        bad = np.zeros(3, dtype=np.float64)
        expected = list[NDArray[np.uint8]]
        self.assertAccepted([good, bad], expected, check_upstream_types="first")
        self.assertRejected([good, bad], expected, check_upstream_types="all")


class TestWithoutNumpy(unittest.TestCase):
    def test_library_works_when_numpy_cannot_be_imported(self):
        script = textwrap.dedent("""
            import sys
            sys.modules["numpy"] = None  # makes `import numpy` raise ImportError
            from tests.test_pep646_runtime import run_upstream_check
            from tests.test_type_compat import connect
            connect(list[int], list[int])
            run = run_upstream_check([1, 2], list[int], check_upstream_types="all")
            assert run.errors == [] and run.received[:1] == [[1, 2]], run.errors
            run = run_upstream_check(["a"], list[int], check_upstream_types="all")
            assert len(run.errors) == 1, run.errors
        """)
        result = subprocess.run(
            [sys.executable, "-c", script],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
