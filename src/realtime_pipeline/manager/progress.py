"""Module "progress"
Put all Nodes in a single manager and track their progress on screen
This module requires `progress` extra optional group
"""

import csv
import os
import threading
import time
from bisect import bisect
from dataclasses import dataclass, field
from pathlib import Path
from types import TracebackType
from typing import IO, TYPE_CHECKING, Any, Protocol, Self

try:
    from rich.progress import BarColumn, Progress, TaskID, TextColumn
except ImportError as e:
    raise ImportError(
        "Please install 'progress' extra of realtime-pipeline.\n"
        "You can do something like `pip install 'realtime-pipeline[progress]'`"
    ) from e

if TYPE_CHECKING:
    from realtime_pipeline.realtime_pipeline import Node


class _Reporter(Protocol):
    """What `update_progress` needs of the node reporting: its name.

    Not `Node`, because `Node` itself calls `update_progress`, and when pyright
    checks `realtime_pipeline.py` against this module, the source's `Node` and
    the stub's `Node` imported here are different classes.
    """

    @property
    def name(self) -> str: ...


_CSV_COLUMNS = (
    "wall_time",  # when the row was written (epoch seconds)
    "node",
    "rate_hz",
    "lag_ms",
    "data_timestamp",  # timestamp carried by the data (epoch seconds)
    "elapsed_s",  # data_timestamp relative to the start of the manager
    "process_ms",  # how long `target` took for this datum; empty if not measured
    "discarded",  # data of this node cleaned up without any downstream using it
    "produced",  # all data this node has produced
)


@dataclass
class _NodeInfo:
    task_id: TaskID
    timestamp: list[float]
    # Processing durations (seconds) aligned with `timestamp`; None if not measured
    durations: list[float | None] = field(default_factory=list[float | None])


class ProgressManager:
    def __init__(self, csv_path: str | os.PathLike[str] | None = None) -> None:
        """Tracks the progress of nodes on screen.

        Args:
            csv_path: If given, every update of every node is also appended as a row
                to this CSV file while the manager is started. The file must not exist
                yet, so that earlier results are never overwritten.

        Raises:
            FileExistsError: `csv_path` already exists.
        """
        self._csv_path = Path(csv_path) if csv_path is not None else None
        if self._csv_path is not None and self._csv_path.exists():
            raise FileExistsError(
                f"Refusing to overwrite existing progress CSV: {self._csv_path}"
            )
        self._csv_created = False  # whether this manager has created the file already
        self._csv_file: IO[str] | None = None
        self._csv_writer: Any | None = None
        self._csv_lock = threading.Lock()

        self._nodes_info: dict[tuple[str, _Reporter], _NodeInfo] = {}
        self._progress = Progress(
            TextColumn("[bold blue]{task.description}"),
            BarColumn(bar_width=20),
            TextColumn("[cyan]{task.fields[rate]} Hz"),
            "•",
            TextColumn("[yellow]{task.fields[lag]}ms lag"),
            "•",
            TextColumn("[magenta]{task.fields[proc]}ms proc"),
            "•",
            TextColumn("[red]{task.fields[discard]} dropped"),
            "•",
            TextColumn("[green]{task.fields[timestamp]}"),
            refresh_per_second=4,
        )
        self._data_lock = threading.Lock()
        self._render_lock = threading.Lock()
        self._start_time = time.time()

    def add_node(
        self, node: "Node[*tuple[Any, ...], Any]", name: str | None = None
    ) -> None:
        if name is None:
            name = node.name
        task_id = self._progress.add_task(  # There's an RLock in Rich already
            name,
            total=100,  # 100 means the task is the most responsive one, and will get a green bar
            rate="N/A",
            lag="N/A",
            proc="N/A",
            discard="N/A",
            timestamp="N/A",
        )
        with self._data_lock:
            self._nodes_info[(name, node)] = _NodeInfo(task_id=task_id, timestamp=[])
        node.progress_manager = self

    def remove_node(
        self, node: "Node[*tuple[Any, ...], Any]", name: str | None = None
    ) -> None:
        if name is None:
            name = node.name

        node.progress_manager = None

        # ignore if node not found
        try:
            self._progress.remove_task(
                self._nodes_info[(name, node)].task_id
            )  # There's an RLock in Rich already
        except KeyError:
            pass

        with self._data_lock:
            try:
                del self._nodes_info[(name, node)]
            except KeyError:
                pass

    def update_progress(
        self,
        *,
        name: str | None = None,
        node: _Reporter,
        process_timestamp: float,
        process_duration: float | None = None,
        produced_count: int = 0,
        discarded_count: int = 0,
    ) -> None:
        """Report that `node` has just finished processing the data at `process_timestamp`.

        Args:
            process_duration: Seconds this node spent processing this datum. None if not measured.
            produced_count: All data the node has produced so far.
            discarded_count: Data of the node cleaned up without any downstream using it.
        """
        if name is None:
            name = node.name

        with self._data_lock:
            if (name, node) not in self._nodes_info:
                # just ignore
                return
            node_info = self._nodes_info[(name, node)]

            now = time.time()

            # Calculate speed of process within 2.5 seconds or last 3 timestamps, whichever is more
            cutoff_time = now - 2.5
            cutoff_index = bisect(node_info.timestamp, cutoff_time)
            if len(node_info.timestamp) - cutoff_index < 3:
                cutoff_index = max(0, len(node_info.timestamp) - 3)

            node_info.timestamp = node_info.timestamp[cutoff_index:]
            node_info.durations = node_info.durations[cutoff_index:]

            # Record timestamp
            node_info.timestamp.append(now)
            node_info.durations.append(process_duration)
            measured = [d for d in node_info.durations if d is not None]
            avg_duration = sum(measured) / len(measured) if measured else None

        # stop if not started
        if not self._progress.live.is_started:
            return

        # Calculate process speed (Hz)
        if len(node_info.timestamp) > 1:
            time_span = node_info.timestamp[-1] - node_info.timestamp[0]
            rate = (len(node_info.timestamp) - 1) / time_span
        else:
            rate = 0.0

        # Calculate delay
        lag_ms = (now - process_timestamp) * 1000

        # Calculate relative progress (The slowest is 0%, while the fastest is 100%)
        all_rates: list[float] = []
        with self._data_lock:
            for info in self._nodes_info.values():
                if len(info.timestamp) > 1:
                    time_span = info.timestamp[-1] - info.timestamp[0]
                    node_rate = (len(info.timestamp) - 1) / time_span
                    all_rates.append(node_rate)

        if all_rates:
            min_rate = min(all_rates)
            max_rate = max(all_rates)
            if max_rate > min_rate:
                progress_percent = (rate - min_rate) / (max_rate - min_rate) * 100
            else:
                progress_percent = 100  # Show 100% if all nodes are at the same speed
        else:
            progress_percent = 0

        elapsed = process_timestamp - self._start_time
        discard_percent = (
            discarded_count / produced_count * 100 if produced_count > 0 else 0.0
        )

        with self._render_lock:
            try:
                self._progress.update(
                    node_info.task_id,
                    completed=progress_percent,
                    rate=f"{rate:.1f}",
                    lag=f"{lag_ms:.0f}",
                    proc="N/A"
                    if avg_duration is None
                    else f"{avg_duration * 1000:.1f}",
                    discard=f"{discarded_count}/{produced_count}({discard_percent:.1f}%)",
                    timestamp=f"{elapsed:.3f}",
                )
            except KeyError:  # Possible update after delete task
                pass

        self._write_csv_row(
            [
                now,
                name,
                rate,
                lag_ms,
                process_timestamp,
                elapsed,
                "" if process_duration is None else process_duration * 1000,
                discarded_count,
                produced_count,
            ]
        )

    def _write_csv_row(self, row: list[Any]) -> None:
        with self._csv_lock:
            if self._csv_file is None or self._csv_writer is None:
                return
            self._csv_writer.writerow(row)
            # The program is usually killed with Ctrl+C rather than shut down
            # gracefully, so every row must reach the disk right away.
            self._csv_file.flush()

    def _open_csv(self) -> None:
        if self._csv_path is None:
            return
        # "x" refuses to touch a file that appeared after construction.
        # Restarting the same manager keeps what it has written so far.
        mode = "a" if self._csv_created else "x"
        # Not a `with` block: the file stays open for the manager's lifetime and
        # is closed in `_close_csv`.
        file = open(self._csv_path, mode, newline="", encoding="utf-8")  # noqa: SIM115
        self._csv_created = True
        writer = csv.writer(file)
        if mode == "x":
            writer.writerow(_CSV_COLUMNS)
            file.flush()
        with self._csv_lock:
            self._csv_file, self._csv_writer = file, writer

    def _close_csv(self) -> None:
        with self._csv_lock:
            if self._csv_file is not None:
                self._csv_file.close()
            self._csv_file = self._csv_writer = None

    def start(self) -> None:
        """Start the progress display."""
        self._open_csv()  # first, so that a refused file leaves the display off
        self._start_time = time.time()
        self._progress.start()

    def __enter__(self) -> Self:
        self.start()
        return self

    def stop(self) -> None:
        """Stop the progress display."""
        self._progress.stop()
        self._close_csv()

    @property
    def started(self) -> bool:
        return self._progress.live.is_started

    @started.setter
    def started(self, value: bool) -> None:
        current_state = self.started
        if value and not current_state:
            self.start()
        elif not value and current_state:
            self.stop()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.stop()
