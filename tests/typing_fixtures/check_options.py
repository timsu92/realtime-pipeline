"""`TypeCheckLevel` is importable from the package root and types the options."""

from typing import assert_type

from realtime_pipeline import Node, TypeCheckLevel

level: TypeCheckLevel = "all"
node = Node[int, str](target=str, wait_on_no_upstream=True, check_upstream_types=level)

assert_type(node.check_upstream_types, TypeCheckLevel)
assert_type(node.check_downstream_type, TypeCheckLevel)

node.check_downstream_type = "first"
node.check_downstream_type = "everything"  # pyright: ignore[reportAttributeAccessIssue]
