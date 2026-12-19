# Typing fixtures

These files are never run. CI type-checks them with pyright (`uv run pyright`,
configured under `[tool.pyright]` in `pyproject.toml`) to pin down what users see
in their IDE.

- Files are checked in strict mode, with `reportDeprecated` as an error.
- A line that is expected to error carries a rule-specific
  `# pyright: ignore[ruleName]`. `reportUnnecessaryTypeIgnoreComment` is an error,
  so if the expected error disappears, CI fails.
- File names must not start with `test`, and the directory has no `__init__.py`,
  so `unittest discover` never imports them.
