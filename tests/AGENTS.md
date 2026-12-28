# Test Rules (`tests/`)

Scoped rules for `octop-gateway` tests. Supplements root [AGENTS.md](../AGENTS.md).

```bash
make test              # pytest -m "not integration"
make test-integration  # pytest -m integration (needs env vars + network)
uv run pytest tests/channels/test_feishu.py -k media -xvs   # single test while iterating
```

- `tests/` mirrors `src/`; each channel needs `tests/channels/test_{name}.py` with mock-based unit tests (no network).
- Bug fix → reproduce with a failing test first; new channel → copy the closest existing channel's tests; refactor → `make test` before and after.
- Shared fixtures live in `tests/conftest.py`.
- Credentials come from `.env` (git-ignored); never commit real tokens.

Channel requirements: [channel-spec.md](../docs/dev/channel-spec.md).
