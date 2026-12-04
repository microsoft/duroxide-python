# Release Policy

Microsoft's internal release pipeline publishes `duroxide` to PyPI. Publishing
credentials and package builds for PyPI remain outside this repository.

## Contributor Workflow

Contributors can prepare a release through a pull request:

1. Update the version in `pyproject.toml` and `Cargo.toml`.
2. Update `CHANGELOG.md` and relevant documentation.
3. Open a pull request for review and confirm `Build & Smoke` passes.

After the release change is merged, the matching release tag is created from
the release pull request's exact merge commit with explicit approval. A
Microsoft maintainer then uses that tag with the internal release pipeline to
build and publish the package to PyPI.

## CPython support

The minimum CPython version in `pyproject.toml` must match the PyO3 ABI
minimum in `Cargo.toml`. While the SDK is at 0.x, changing that minimum
requires at least a minor release. The current flow does not support
maintenance releases from older lines; those require a separately approved plan.

## GitHub Release Notes

Every new SDK version tag requires a notes-only GitHub Release. Existing tags
and releases remain unchanged. The release maintainer publishes the tagged
changelog and upgrade notes before or after PyPI publication, as requested by
the developer. Publishing notes requires explicit authorization separate from
tag approval. Do not upload package assets or trigger PyPI publication.

## Publishing Boundary

- Publish to PyPI only through Microsoft's internal release pipeline.
- Do not request or store Microsoft publishing credentials in this repository.

For release questions, open a GitHub issue without including credentials or
internal pipeline configuration.
