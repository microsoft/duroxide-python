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
minor release. No further 0.3.x releases are planned from the current release
pipeline. For fixes, move to CPython 3.11 or newer and duroxide 0.4.x.

## GitHub Release Notes

Every new release tag must have a published, notes-only GitHub Release.
`v0.3.0` already has one; do not backfill older tags or change historical
releases or assets. The maintainer operating the release publishes the tagged
version's changelog and upgrade notes. Tag approval alone does not authorize
public notes. The developer's explicit request to publish the notes is
sufficient; follow their choice of before or after PyPI, and ask if timing is
unspecified.

Verify that the remote tag points to the approved merge commit and use
`--verify-tag`; never create, move, or replace a tag while publishing notes.
Mark only the highest stable release Latest, and mark prereleases accordingly.
For early notes, include “PyPI publication pending” and update that line when
publication completes or is abandoned. For after-PyPI notes, first verify the
expected files are on PyPI. Check the published notes, tag, status and empty
asset list. A GitHub Release must not trigger PyPI publication.

## Publishing Boundary

- Publish to PyPI only through Microsoft's internal release pipeline.
- Do not request or store Microsoft publishing credentials in this repository.

For release questions, open a GitHub issue without including credentials or
internal pipeline configuration.
