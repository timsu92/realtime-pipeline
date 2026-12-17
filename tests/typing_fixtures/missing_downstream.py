"""The last parameter of `Node[...]` is the downstream type, never a variadic part."""

from realtime_pipeline import Node

with_downstream = Node[int, *tuple[str, ...], None]
without_downstream = Node[int, *tuple[str, ...]]  # pyright: ignore[reportInvalidTypeForm]


class Sub(Node[int, *tuple[str, ...]]):  # pyright: ignore[reportInvalidTypeForm]
    pass
