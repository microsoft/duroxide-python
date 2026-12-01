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
   at least the next minor version. For a patch on an older line, branch from
   the original release tag and keep its runtime minimum.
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

Every release tag must have a notes-only GitHub Release. Follow the
developer's requested timing: publish the notes before or after PyPI
publication. If timing is unspecified, ask which order to use.

Once the approved tag exists on `origin`, check whether it already has a
GitHub Release. If not, publish one against that exact tag using its version
entry from the tagged `CHANGELOG.md`. Do not create or move a tag to publish
notes, upload package assets, or trigger PyPI publication.
