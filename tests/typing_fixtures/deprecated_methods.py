"""The reverse-direction `subscribe`/`unsubscribe` are flagged as deprecated."""

from realtime_pipeline import Node


def produce() -> int:
    return 1


def consume(value: int) -> None: ...


upstream = Node(target=produce, wait_on_no_upstream=True)
downstream = Node(target=consume, wait_on_no_upstream=True)

upstream.subscribe(downstream)  # pyright: ignore[reportDeprecated]
upstream.unsubscribe(downstream)  # pyright: ignore[reportDeprecated]
downstream.subscribe_to(upstream)
downstream.unsubscribe_from(upstream)
