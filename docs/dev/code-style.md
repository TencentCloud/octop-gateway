# Code Style (`octop-gateway`)

## Language & Runtime

- Python 3.12+, `from __future__ import annotations` on **all** source files.
- ALL comments and docstrings are written in **English**.

## Formatter & Linter (Mandatory Gate)

**ruff** is the single tool for both linting and formatting. The gate is `make all`, which the pre-commit hook runs for you:

```bash
make all     # format + lint + typecheck + test (must be green before committing)
make format  # ruff check --fix + ruff format (rewrites files)
make lint    # ruff check + ruff format --check
```

- Line length: **120** characters (`line-length = 120` in `pyproject.toml`).
- `ruff check . --fix` may be used for safe auto-fixes; use `--unsafe-fixes` only when reviewed.

## PEP 8 Compliance (Enforced by ruff)

| Category | Rule | Requirement |
|----------|------|-------------|
| Imports | E401 | One import per line |
| Imports | E402 | Module-level imports at top of file; use `# noqa: E402` only for path-manipulation patterns (try/except `sys.path`) |
| Imports | F401 | No unused imports |
| Imports | F811 | No redefined names |
| String | UP031 | Use f-strings instead of `%-format` |
| String | RUF001 | No ambiguous Unicode characters in code; add `# noqa: RUF001` only for intentional CJK UI strings |
| Types | UP038 | Use `X | Y` in `isinstance()` instead of `(X, Y)` |
| Types | UP006/UP007 | Use built-in generics (`list[T]`, `dict[K,V]`, `T | None`), never `typing.List/Dict/Optional` |
| Logic | SIM103 | Return conditions directly instead of `if …: return True; return False` |
| Logic | SIM117 | Combine nested `with` statements into a single `with` |
| Tasks | RUF006 | Store `asyncio.create_task()` return value; add a done-callback to a set to prevent GC |
| Variables | F841 | No assigned-but-never-used local variables |
| `__all__` | RUF022 | `__all__` must be isort-sorted |

## Naming Conventions

- Functions / variables: `snake_case`
- Classes / exceptions: `PascalCase`
- Constants: `UPPER_SNAKE_CASE`
- Private helpers: single leading `_`; truly private: double `__`

## Type Annotations

- All public methods and module-level functions must be fully annotated.
- No mutable default arguments; use `dataclasses.field(default_factory=...)`.
- Prefer modern union syntax: `str | None` over `Optional[str]`.
- Use `list[T]` / `dict[K, V]` (PEP 585), never `List` / `Dict` from `typing`.

## Imports

- Order: `__future__` → stdlib → third-party → local; one blank line between groups.
- Sorted alphabetically within each group (ruff / isort enforces this).
- `from module import *` is forbidden.
- Internal private symbols (prefixed `_`) must NOT be re-exported from `__init__.py` unless intentional.

## Docstrings & Comments

- Triple double-quotes `"""` for all docstrings.
- Module, class, and public method docstrings are required.
- Inline comments: `# ` (hash + one space), placed above the relevant line.
- TODO format: `# TODO(name): description`.

## Error Handling

- Catch specific exceptions, never bare `except:`.
- Re-raise with `raise` (not `raise exc`) to preserve the traceback.
- Never silently swallow exceptions in channel workers — log and continue.
