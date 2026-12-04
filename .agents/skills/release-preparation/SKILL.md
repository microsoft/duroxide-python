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
   Check runtime-floor and maintenance-line decisions against `RELEASE_POLICY.md`.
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
- For a runtime-floor change, check `requires-python` and the classifiers
  against the PyO3 `abi3-py*` feature. Align `.github/workflows/build.yml`,
  `ci/validate_artifacts.py`, its tests, and the install, smoke and upgrade docs.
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

Use `vX.Y.Z` for package version `X.Y.Z`. Never move or reuse a tag or substitute the current
`origin/main` or `HEAD` tip for the release pull request's merge SHA.

## Publish GitHub Release Notes

1. Use the tagged `CHANGELOG.md` entry, including upgrade notes. The developer's
   request to publish authorizes the notes; ask if before/after PyPI timing is
   unclear. For early notes, add “PyPI publication pending” and update that
   line on publication or abandonment. Otherwise verify the expected files on PyPI first.
2. Verify the tag on `origin` resolves to the approved merge SHA, peeling
   annotated tags. Stop on a missing or mismatched tag; never create or move
   one here. If a release exists, verify it instead of creating another.
3. Run `gh release create "$tag" --verify-tag --notes-file "$notes" --latest="$latest"`
   without assets. Set `latest=true` only for the highest stable version; for
   prereleases use `--prerelease --latest=false`.
4. Check `gh release view "$tag" --json tagName,isDraft,isPrerelease,body,assets`
   for the expected tag, public notes, prerelease status and empty assets;
   verify Latest separately. Stop on discrepancies rather than overwriting a release.
