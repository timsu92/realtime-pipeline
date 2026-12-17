"""A subclass may override `Node.run`, which never returns."""

from typing import NoReturn

from realtime_pipeline import Node


class LoopingRun(Node[int, str]):
    def run(self) -> NoReturn:
        while True:
            pass


class InferredLoopingRun(Node[int, str]):
    def run(self):
        while True:
            pass


class ReturningRun(Node[int, str]):
    # A node thread must not finish, so an override that returns is rejected.
    def run(self) -> None:  # pyright: ignore[reportIncompatibleMethodOverride]
        pass
