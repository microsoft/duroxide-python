# Packaging smoke tests

Cross-platform smoke tests that exercise the **distributable** `duroxide` Python
wheel — not the source tree. Installs into a fresh venv, resolves platform tags,
runs a minimal SQLite-backed orchestration.

For the upcoming 0.4.0 release, CI checks that the wheels are tagged
`cp311-abi3`, declare `Requires-Python: >=3.11`, and install on standard
CPython 3.11 through 3.15. On 3.9 and 3.10 a registry upgrade may still
select 0.3.0; it does not validate the new wheels.

Kept in lockstep with `sdks/duroxide-node/ci/smoke/`. The duroxide-update-manager
agent owns parity. See its instructions for the full checklist.

## Files

| File                       | Purpose                                      |
|----------------------------|----------------------------------------------|
| `smoke.py`                 | Hello-world orchestration via `SqliteProvider`. |
| `run-local.sh` / `.ps1`    | Install wheel from local `WHEEL_DIR` (pre-publish). |
| `run-registry.sh` / `.ps1` | Install from PyPI (post-publish).            |
