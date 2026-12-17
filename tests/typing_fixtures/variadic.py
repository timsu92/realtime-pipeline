"""Variadic declarations, on the instance and in a subclass's bases."""

from realtime_pipeline import Node


class Fan(Node[int, *tuple[str, ...], str, int, None]):
    pass


def fan_in(a: int, *rest: str) -> None: ...


def mixed(a: int, *rest: str | int) -> None: ...


prefix_only = Node[int, *tuple[str, ...], None](target=fan_in, wait_on_no_upstream=True)

# The runtime accepts trailing fixed slots falling into `*args` (spec story 31),
# pyright does not. If this ignore becomes unnecessary, the runtime and pyright agree.
trailing = Node[int, *tuple[str, ...], str, int, None](
    target=mixed,  # pyright: ignore[reportArgumentType]
    wait_on_no_upstream=True,
)
fan = Fan(target=mixed, wait_on_no_upstream=True)  # pyright: ignore[reportArgumentType]
