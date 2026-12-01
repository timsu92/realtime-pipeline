import csv
import io
import tempfile
import time
import unittest
from pathlib import Path

from rich.console import Console

from realtime_pipeline import Node
from realtime_pipeline.manager.progress import ProgressManager


def rendered_text(pm: ProgressManager) -> str:
    """What the user would see on screen for the current state of `pm`."""
    console = Console(file=io.StringIO(), width=200, color_system=None)
    console.print(pm._progress.get_renderable())
    return console.file.getvalue()


def read_rows(path: Path) -> list[dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


class DisplayedColumns(unittest.TestCase):
    def setUp(self):
        self.pm = ProgressManager()
        self.node = Node(name="worker")
        self.pm.add_node(self.node)

    def test_discard_ratio_is_shown_as_xx_over_yy_with_percent(self):
        with self.pm:
            self.pm.update_progress(
                node=self.node,
                process_timestamp=time.time(),
                produced_count=10,
                discarded_count=2,
            )
            self.assertIn("2/10(20.0%)", rendered_text(self.pm))

    def test_discard_ratio_with_nothing_produced_does_not_divide_by_zero(self):
        with self.pm:
            self.pm.update_progress(
                node=self.node,
                process_timestamp=time.time(),
                produced_count=0,
                discarded_count=0,
            )
            self.assertIn("0/0(0.0%)", rendered_text(self.pm))

    def test_process_duration_is_averaged_over_recent_updates(self):
        with self.pm:
            for duration in (0.010, 0.020, 0.030):
                self.pm.update_progress(
                    node=self.node,
                    process_timestamp=time.time(),
                    process_duration=duration,
                )
            self.assertIn("20.0ms proc", rendered_text(self.pm))

    def test_process_duration_ignores_updates_without_a_measurement(self):
        with self.pm:
            self.pm.update_progress(
                node=self.node, process_timestamp=time.time(), process_duration=0.040
            )
            self.pm.update_progress(node=self.node, process_timestamp=time.time())
            self.assertIn("40.0ms proc", rendered_text(self.pm))


class CsvExport(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = Path(self._tmp.name) / "progress.csv"

    def make_pm(self) -> tuple[ProgressManager, Node]:
        pm = ProgressManager(csv_path=self.path)
        node = Node(name="worker")
        pm.add_node(node)
        return pm, node

    def test_every_update_is_written_as_one_row(self):
        pm, node = self.make_pm()
        data_time = time.time() - 0.5
        with pm:
            pm.update_progress(
                node=node,
                process_timestamp=data_time,
                process_duration=0.05,
                produced_count=3,
                discarded_count=1,
            )
            pm.update_progress(
                node=node,
                process_timestamp=data_time + 0.1,
                process_duration=0.07,
                produced_count=4,
                discarded_count=1,
            )
        rows = read_rows(self.path)
        self.assertEqual(len(rows), 2)
        first, second = rows
        self.assertEqual(first["node"], "worker")
        self.assertEqual(first["produced"], "3")
        self.assertEqual(first["discarded"], "1")
        self.assertAlmostEqual(float(first["process_ms"]), 50.0, places=3)
        self.assertAlmostEqual(float(first["data_timestamp"]), data_time, places=6)
        self.assertAlmostEqual(float(first["lag_ms"]), 500.0, delta=100)
        self.assertEqual(second["produced"], "4")
        self.assertAlmostEqual(float(second["process_ms"]), 70.0, places=3)
        self.assertGreater(float(second["rate_hz"]), 0.0)
        # second row is 0.1 s of data time after the first (epoch floats are only
        # precise to ~2e-7 s, so don't ask for more)
        self.assertAlmostEqual(
            float(second["elapsed_s"]) - float(first["elapsed_s"]), 0.1, places=5
        )

    def test_rows_reach_the_file_without_stopping_the_manager(self):
        # Ctrl+C kills the program without a graceful shutdown, so rows must be flushed
        pm, node = self.make_pm()
        with pm:
            pm.update_progress(node=node, process_timestamp=time.time())
            self.assertEqual(len(read_rows(self.path)), 1)

    def test_missing_duration_leaves_the_cell_empty(self):
        pm, node = self.make_pm()
        with pm:
            pm.update_progress(node=node, process_timestamp=time.time())
        self.assertEqual(read_rows(self.path)[0]["process_ms"], "")

    def test_updates_before_start_are_not_written(self):
        pm, node = self.make_pm()
        pm.update_progress(node=node, process_timestamp=time.time())
        with pm:
            pass
        self.assertEqual(read_rows(self.path), [])

    def test_restart_keeps_earlier_rows_and_a_single_header(self):
        pm, node = self.make_pm()
        with pm:
            pm.update_progress(node=node, process_timestamp=time.time())
        with pm:
            pm.update_progress(node=node, process_timestamp=time.time())
        self.assertEqual(len(read_rows(self.path)), 2)
        header_lines = [
            line
            for line in self.path.read_text(encoding="utf-8").splitlines()
            if line.startswith("wall_time")
        ]
        self.assertEqual(len(header_lines), 1)

    def test_existing_file_is_refused_and_left_untouched(self):
        self.path.write_text("precious\n", encoding="utf-8")
        with self.assertRaises(FileExistsError):
            ProgressManager(csv_path=self.path)
        self.assertEqual(self.path.read_text(encoding="utf-8"), "precious\n")

    def test_file_created_between_construction_and_start_is_refused(self):
        pm, _ = self.make_pm()
        self.path.write_text("precious\n", encoding="utf-8")
        with self.assertRaises(FileExistsError):
            pm.start()
        self.assertFalse(pm.started)
        self.assertEqual(self.path.read_text(encoding="utf-8"), "precious\n")

    def test_no_file_without_csv_path(self):
        pm = ProgressManager()
        node = Node(name="worker")
        pm.add_node(node)
        with pm:
            pm.update_progress(node=node, process_timestamp=time.time())
        self.assertEqual(list(Path(self._tmp.name).iterdir()), [])

    def test_node_reports_its_counts_into_the_csv(self):
        # Real Node + real ProgressManager, no doubles
        pm, node = self.make_pm()
        node.wait_on_no_upstream = "ignore"
        with pm:
            for _ in range(2):
                _, timestamp = node._before_target()
                node._after_target("result", timestamp)
        rows = read_rows(self.path)
        self.assertEqual([r["produced"] for r in rows], ["1", "2"])
        self.assertEqual([r["discarded"] for r in rows], ["0", "0"])
        self.assertTrue(all(r["process_ms"] != "" for r in rows))


if __name__ == "__main__":
    unittest.main()
