"""Stops started nodes from working once a test is done.

`Node` has no way to stop its thread, so a test that leaves its nodes running
leaves sources producing data and nodes type-checking it for the rest of the
suite. Enough of them starve the timing-sensitive tests of CPU.
"""

import threading
from typing import Any, NoReturn

from realtime_pipeline import Node

_NEVER = threading.Event()


def _block_forever(*_: object) -> NoReturn:
    _NEVER.wait()
    raise AssertionError("_NEVER is never set")


def park(*nodes: Node[*tuple[Any, ...], Any]) -> None:
    """Makes `nodes` idle without stopping their threads.

    Each node finishes the call to its target in progress and then blocks forever
    in the next one. A node overriding `run` blocks once its upstreams, parked as
    well, stop producing data.
    """
    for node in nodes:
        node.target = _block_forever
