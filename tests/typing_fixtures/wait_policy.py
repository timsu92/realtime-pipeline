"""`WaitPolicy` is importable from the package root and types `wait_on_no_upstream`."""

from typing import assert_type

from realtime_pipeline import Node, WaitPolicy

policy: WaitPolicy = "warn_once"
node = Node[int, str](target=str, wait_on_no_upstream=policy)

assert_type(node.wait_on_no_upstream, WaitPolicy)

node.wait_on_no_upstream = "ignore"
node.wait_on_no_upstream = "sometimes"  # pyright: ignore[reportAttributeAccessIssue]
