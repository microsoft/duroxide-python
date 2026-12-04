# Packaging smoke tests

Cross-platform smoke tests that exercise the **distributable** `duroxide` Python
wheel — not the source tree. Installs into a fresh venv, resolves platform tags,
runs a minimal SQLite-backed orchestration.

Starting with 0.4.0, duroxide requires CPython 3.11 or newer. CI checks the
wheels built by this repository's GitHub workflow for `cp311-abi3` tags and
checks the wheels and sdist for `Requires-Python: >=3.11`. The smoke matrix
installs those wheels on standard CPython 3.11 through 3.15. Version 0.3.0
requires only CPython 3.9; a registry upgrade on 3.9 or 3.10 may select it
instead of the newer release.

Kept in lockstep with `sdks/duroxide-node/ci/smoke/`. The duroxide-update-manager
agent owns parity. See its instructions for the full checklist.

## Files

| File                       | Purpose                                      |
|----------------------------|----------------------------------------------|
| `smoke.py`                 | Hello-world orchestration via `SqliteProvider`. |
| `run-local.sh` / `.ps1`    | Install wheel from local `WHEEL_DIR` (pre-publish). |
| `run-registry.sh` / `.ps1` | Install from PyPI (post-publish).            |
