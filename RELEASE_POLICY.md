# Release Policy

Microsoft's internal release pipeline publishes `duroxide` to PyPI. Publishing
credentials and package builds for PyPI remain outside this repository.

## Contributor Workflow

Contributors can prepare a release through a pull request:

1. Update the version in `pyproject.toml` and `Cargo.toml`.
2. Update `CHANGELOG.md` and relevant documentation.
3. Confirm the pull request's `Build & Smoke` workflow passes.
4. Open a pull request for review.

After the release change is merged, the matching release tag is created from
the release pull request's exact merge commit with explicit approval. A
Microsoft maintainer then uses that tag with the internal release pipeline to
build and publish the package to PyPI.

## CPython support

Review the minimum supported CPython version when an interpreter reaches
[upstream end of life](https://devguide.python.org/versions/). Dropping
support is a release decision, not an automatic change on the EOL date.
While the SDK is at 0.x, changing the minimum requires at least the next
minor release. Prepare patches for an older line from its release tag and
preserve that line's minimum.

## GitHub Release Notes

Every release tag must have a notes-only GitHub Release. The developer chooses
whether maintainers publish the notes before or after PyPI publication.
Use the matching version's entry in `CHANGELOG.md` at that tag as the release
notes. Tags are immutable: select the existing tag on GitHub; do not create,
move, or replace a tag to add notes.

A GitHub Release documents the version. Do not attach package artifacts or
use the GitHub Release to trigger PyPI publishing.

## Publishing Boundary

- Publish to PyPI only through Microsoft's internal release pipeline.
- Do not request or store Microsoft publishing credentials in this repository.

For release questions, open a GitHub issue without including credentials or
internal pipeline configuration.
