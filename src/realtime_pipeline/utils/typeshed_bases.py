"""Generic bases of standard-library classes, as typeshed declares them.

Builtins and ``collections`` classes are implemented in C or without
``typing.Generic``, so at runtime ``list`` does not say that it is a
``MutableSequence[_T]``. Pyright reads that from typeshed, and so does this
module, through ``typeshed_client`` and its bundled copy of typeshed's stdlib
stubs. Results are cached per class, so each stub is parsed at most once and
only when types are compared, never per datum.
"""

import ast
import functools
import importlib
import sys
from typing import TypeVar, cast

import typeshed_client

GenericBases = tuple[tuple[object, ...], tuple[object, ...]]
"""``(type parameters, parameterised bases)`` of a class, like
``(cls.__parameters__, cls.__orig_bases__)`` of a user-defined generic class."""

_GENERIC_MARKERS = frozenset({("typing", "Generic"), ("typing", "Protocol")})


class _Unresolvable(Exception):
    """A stub expression that has no runtime counterpart here."""


@functools.cache
def _resolver() -> typeshed_client.Resolver:
    context = typeshed_client.get_search_context(
        search_path=[], version=sys.version_info[:2], platform=sys.platform
    )
    return typeshed_client.Resolver(context)


def _lookup(module: str, name: str) -> tuple[str, typeshed_client.NameInfo] | None:
    """Where the stub of ``module`` gets ``name`` from, following imports."""
    try:
        found = _resolver().get_fully_qualified_name(f"{module}.{name}")
    except (typeshed_client.InvalidStub, SyntaxError):
        return None
    if isinstance(found, typeshed_client.ImportedInfo):
        return ".".join(found.source_module), found.info
    if isinstance(found, typeshed_client.NameInfo):
        return module, found
    return None


@functools.cache
def typeshed_generic_bases(cls: type) -> GenericBases | None:
    """The type parameters and parameterised bases typeshed gives ``cls``.

    The type variables are fresh ``TypeVar`` objects standing for those of the
    stub. ``None`` if typeshed does not know ``cls``.
    """
    found = _lookup(cls.__module__, cls.__qualname__)
    if found is None:
        return None
    module, info = found
    class_def = info.ast
    if not isinstance(class_def, ast.ClassDef):
        return None
    return _StubClass(module).generic_bases(class_def)


class _StubClass:
    """Evaluates the base list of one stub class into runtime typing objects."""

    def __init__(self, module: str) -> None:
        self._module = module
        self._type_vars: dict[str, TypeVar] = {}

    def generic_bases(self, class_def: ast.ClassDef) -> GenericBases:
        declared: tuple[object, ...] | None = None
        bases: list[object] = []
        for node in class_def.bases:
            target = node.value if isinstance(node, ast.Subscript) else node
            if isinstance(target, ast.Name) and self._is_generic_marker(target.id):
                if isinstance(node, ast.Subscript):
                    declared = self._evaluate_args(node.slice)
                continue
            try:
                bases.append(self._evaluate(node))
            except _Unresolvable:
                continue
        # Without ``Generic[...]`` the parameters are the type variables of the
        # bases in order of first appearance, as for runtime classes.
        params = declared if declared is not None else tuple(self._type_vars.values())
        return params, tuple(bases)

    def _is_generic_marker(self, name: str) -> bool:
        found = _lookup(self._module, name)
        return found is not None and (found[0], found[1].name) in _GENERIC_MARKERS

    def _evaluate(self, node: ast.expr) -> object:
        if isinstance(node, ast.Name):
            return self._evaluate_name(node.id)
        if isinstance(node, ast.Subscript):
            value = self._evaluate(node.value)
            args = self._evaluate_args(node.slice)
            try:
                return value[args if len(args) != 1 else args[0]]  # type: ignore[index]
            except TypeError as e:
                raise _Unresolvable from e
        raise _Unresolvable

    def _evaluate_args(self, node: ast.expr) -> tuple[object, ...]:
        elements = node.elts if isinstance(node, ast.Tuple) else [node]
        return tuple(self._evaluate(e) for e in elements)

    def _evaluate_name(self, name: str) -> object:
        # Stubs use builtins without importing them, like Python code does.
        found = _lookup(self._module, name) or _lookup("builtins", name)
        if found is None:
            raise _Unresolvable
        module, info = found
        if _is_type_var_definition(info.ast):
            # A stand-in for the stub's type variable, named after it; pyright
            # only knows TypeVars assigned to a variable of the same name.
            if name not in self._type_vars:
                # The variance is kept for numeric promotion, which only
                # applies under covariant parameters.
                covariant = _is_covariant(info.ast)
                self._type_vars[name] = TypeVar(name, covariant=covariant)  # pyright: ignore[reportGeneralTypeIssues]
            return self._type_vars[name]
        if not isinstance(info.ast, ast.ClassDef):
            raise _Unresolvable
        try:
            return getattr(importlib.import_module(module), info.name)
        except (ImportError, AttributeError) as e:
            raise _Unresolvable from e


def _is_type_var_definition(node: object) -> bool:
    """Whether ``node`` is ``_T = TypeVar(...)``."""
    if not isinstance(node, ast.Assign) or not isinstance(node.value, ast.Call):
        return False
    func = node.value.func
    return isinstance(func, ast.Name) and func.id == "TypeVar"


def _is_covariant(node: object) -> bool:
    """Whether ``node`` is ``_T = TypeVar(..., covariant=True)``."""
    if not _is_type_var_definition(node):
        return False
    call = cast("ast.Call", cast("ast.Assign", node).value)
    return any(
        k.arg == "covariant"
        and isinstance(k.value, ast.Constant)
        and k.value.value is True
        for k in call.keywords
    )
