# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

Managed with `uv`; the `dev` dependency group already pulls in the `progress` extra (`rich`).

```bash
uv sync                                          # install deps
uv run python3 -m unittest discover tests        # full suite (what CI runs, Python 3.11–3.14)
uv run python3 -m unittest tests.test_realtime_pipeline.BasicNodeFunctions.test_subscribe  # one test
uv run pre-commit run --all-files                # vermin + ruff check + ruff format
```

Tests use `unittest` (no pytest) and spawn real threads; the suite takes ~12 s.

## Conventions

- Commit messages must be Conventional Commits with a scope where it fits (`fix(node): …`, `feat(progress): …`); the commitizen pre-commit hook rejects anything else. `CHANGELOG.md` and the version are produced by `cz bump`, so leave them alone in ordinary changes.
- Minimum Python is 3.11 because older versions are end-of-life; vermin (`vermin.conf`) enforces it, and code may freely use 3.11 features.
- The ruff version in `pyproject.toml`'s dev group and the ruff `rev` in `.pre-commit-config.yaml` are kept equal; bump both together.
- Errors from type checks and subscription misuse are raised as `ValueError` on purpose (where `TypeError` would be idiomatic) so existing `except ValueError` handlers keep working.
- Releases go to PyPI when a GitHub release is published (`.github/workflows/release-pypi.yml`).

## Architecture

The public API is `Node` (`src/realtime_pipeline/realtime_pipeline.py`) plus the optional `ProgressManager` (`src/realtime_pipeline/manager/progress.py`).

### Node: a thread that always processes the newest aligned data

`Node` is a `threading.Thread` and `Generic[*UpstreamT, DownstreamT]`. Each node keeps its outputs in a `SortedDict[Timestamp, DownstreamT]` guarded by a fair RW lock. Data flows by **pull**:

- `downstream.subscribe_to(upstream)` registers the edge; the upstream records `_last_downstream_gots[downstream]`, the last timestamp it handed that downstream (starts at `-1`). `subscribe`/`unsubscribe` are the deprecated reverse-direction API.
- `run()` loops `_before_target` → `target(*datas)` → `_after_target`. Subclasses may override `run` instead of passing `target`.
- `_get_from_upstream` does **time alignment**: take the minimum of every upstream's latest timestamp, pick each upstream's nearest timestamp to it, and accept only if all lie within `acceptable_time_bias`; otherwise wait for any upstream's new data and retry. The result is stored under that aligned timestamp.
- `_after_target` stores the result, signals `_new_data_available`, then `_cleanup_old_data` drops everything at or below the slowest downstream's position. Data dropped without ever being handed out counts as **discarded**. `_give_data` pushes the "used" mark *before* advancing the downstream position; cleanup relies on that order to classify data correctly.
- `wait_on_no_upstream` decides what a node with missing upstreams or no data does (`True`/`"warn_once"`/`"warn_always"` wait, `"ignore"` passes the `MISSING` sentinel for every empty slot whose target parameter has no default (one with a default gets the default), all of them at `time.time()` when no upstream is present, `"error"` raises). Leaving it `None` is deprecated and behaves as `"error"`; source nodes typically use `"ignore"`.

### Type checking from generic parameters

`utils/typings.py` recovers `UpstreamT`/`DownstreamT` either from the instance's `__orig_class__` (`Node[int, str](...)`) or from a subclass's bases (`class Foo(Node[int, str])`). Python sets `__orig_class__` only after `__init__` returns, which is why `_expected_upstream`/`_expected_downstream` are lazy `cached_property`s; they are unavailable inside `__init__`.

- At subscribe time (`check_upstream_types`, default on): `is_type_compatible` compares declared types and treats `Optional[X]` → `X` as incompatible. Both `typing.Union` and PEP 604 `X | Y` must be handled. Known limitation: generics compare by origin only, so `list[int]` → `list[str]` and `NDArray[np.uint8]` → `NDArray[np.str_]` are accepted.
- At run time: `typeguard.check_type` on received upstream data (`check_upstream_types`) and on produced data (`check_downstream_type`, default off). typeguard checks container items (`list[str]` rejects `[1]`) but not ndarray dtypes, so a `float64` array still passes as `NDArray[np.uint8]`.

### ProgressManager: observes nodes, never controls them

`manager/progress.py` raises `ImportError` on import unless the `progress` extra is installed, so `realtime_pipeline.py` imports it only under `TYPE_CHECKING` and nodes hold it through a `weakref`.

- **Registration**: `add_node(node, name=None)` creates a `rich` task and sets `node.progress_manager`; `remove_node` undoes both. Entries are keyed by `(name, node)`, with `name` defaulting to `node.name`. Updates for unregistered nodes, or for tasks removed mid-update, are silently ignored.
- **Lifecycle**: `start`/`stop`, the context manager and the `started` property control only the display and the CSV file. They neither start nor stop node threads, and leaving the `with` block keeps nodes registered.
- **Reporting**: each node calls `update_progress` from its own thread after every datum, so all state sits behind `_data_lock` (records) and `_render_lock` (rendering). Records are kept even while stopped; only rendering and CSV output are skipped.
- **Metrics**: rate is computed over the last 2.5 s or the last 3 data, whichever is more; lag is wall time minus the datum's timestamp; processing time excludes waiting for upstream. The bar is relative speed: slowest registered node 0%, fastest 100%.
- **CSV export**: `ProgressManager(csv_path=...)` appends one row per update while started. The file must not exist beforehand, restarting the same manager appends to it, and every row is flushed because pipelines are usually stopped with Ctrl+C.
