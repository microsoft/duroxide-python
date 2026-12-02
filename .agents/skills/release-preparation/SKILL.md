---
name: release-preparation
description: Preparing duroxide-python release pull requests. Use when bumping the package version, updating release notes, or preparing a new PyPI release.
---

# Release Preparation

This skill covers release preparation, tagging, and GitHub release notes.
Only Microsoft's internal release pipeline publishes to PyPI, as described
in `RELEASE_POLICY.md`.

Do not publish directly to PyPI, start the internal release pipeline, or
request publishing credentials.

## Prepare the Release

1. Confirm the target semantic version with the user if it was not provided.
   For a 0.x SDK, a change to the minimum supported CPython version requires
   at least the next minor version. The 3.11 floor starts in 0.4.0, not
   `v0.3.0`. No further 0.3.x releases are planned from the current release
   pipeline; users needing fixes must move to CPython 3.11+ and 0.4.x.
2. Set the same version in:
   - `pyproject.toml` under `[project]`
   - `Cargo.toml` under `[package]`
3. Move the relevant entries from `CHANGELOG.md`'s `[Unreleased]` section into
   a section named for the target version and current date.
4. Keep an empty `[Unreleased]` section above the new release entry.
5. Update directly related documentation when the release changes documented
   behavior.
6. Confirm `Cargo.toml` uses registry versions for `duroxide` and
   `duroxide-pg`, with no local path overrides or `[patch.crates-io]` section.

Do not invent changelog entries or include unrelated changes in the release
preparation.

## Validate the Preparation

Before presenting the changes:

- Confirm the versions in `pyproject.toml` and `Cargo.toml` match.
- When changing the CPython minimum, align `pyproject.toml` (`requires-python`
  and classifiers), `Cargo.toml` (PyO3 `abi3-py311` for 0.4.0), the matrix in
  `.github/workflows/build.yml`, `ci/validate_artifacts.py` and its tests in
  `tests/test_artifact_metadata.py`. Update `README.md`, `docs/user-guide.md`,
  `ci/smoke/README.md` and the upgrade guidance in `CHANGELOG.md`.
- Confirm the changelog version and date are correct.
- Confirm the diff contains only the intended release preparation.

## Create the Release Pull Request

Commit the release preparation, push the branch, and create a pull request.
Check that its `Build & Smoke` workflow passes. Do not merge the pull request
on the user's behalf.

## Tag the Merged Release

After the pull request is merged:

1. Resolve the pull request's exact merge commit SHA from GitHub and confirm
   the pull request state is `MERGED`.
2. Fetch `origin/main`, confirm the merge SHA is contained in it, and verify the
   package and changelog versions at that exact commit.
3. Ask the user for explicit approval to create and push the release tag. Prior
   approval to prepare the release or create the pull request is not sufficient.
4. Confirm the `v`-prefixed tag does not already exist locally or on `origin`.
5. Create the tag on the recorded merge SHA and push it to `origin`.

For example, package version `0.1.29` uses tag `v0.1.29`. Treat release tags as
immutable; never move or reuse an existing tag. Never substitute the current
`origin/main` or `HEAD` tip for the release pull request's merge SHA.

## Publish GitHub Release Notes

The maintainer operating the release publishes notes for every new release
tag. `v0.3.0` already has notes. Do not backfill or modify historic releases.

1. Prepare the notes from the matching changelog and upgrade notes in the
   tagged `CHANGELOG.md`. A draft is not a published release. Publish only
   when explicitly authorized by the developer: a request to publish the
   notes is sufficient, but approval to tag is not. Ask if timing is unclear.
2. If publishing before PyPI, include “PyPI publication pending”. Update the
   line once the files are available; if publication is abandoned, say so in
   the notes and leave the tag intact. If publishing after PyPI, verify that
   PyPI lists the expected wheels and sdist for the version first.
3. Before publishing, verify that the tag on `origin` resolves to the release
   PR's approved merge SHA (peel annotated tags to their commit). Stop on a
   missing tag or mismatch. Never create or move a tag in this step.
4. Inspect any existing release before creating one. If it is already public
   and matches the expected notes, status and empty asset list, do not
   duplicate it. For a draft or any discrepancy, confirm the intended action
   rather than overwriting notes or deleting assets.
5. To create the authorized public release, use
   `gh release create "$tag" --verify-tag --notes-file "$notes" --latest="$latest"`.
   Set `latest=true` only for the highest stable version; otherwise use `false`.
   For a prerelease, add `--prerelease` and use `latest=false`. Do not attach
   packages or trigger PyPI publishing.
6. Verify `gh release view "$tag" --json tagName,isDraft,isPrerelease,body,assets`:
   the tag must match, the release must be public (not draft), the prerelease
   status and notes must match, and there must be no uploaded assets. Verify
   GitHub's Latest label matches the intended stable version.
