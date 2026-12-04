"""Check the wheels and sdist built by the GitHub workflow before smoke testing."""

import re
import sys
import tarfile
import tomllib
from email.parser import BytesParser
from pathlib import Path
from zipfile import BadZipFile, ZipFile


def check_floor(metadata: bytes, path: Path) -> None:
    headers = BytesParser().parsebytes(metadata, headersonly=True)
    floors = headers.get_all("Requires-Python", [])
    if floors != [">=3.11"]:
        raise ValueError(f"{path.name}: expected one Requires-Python: >=3.11, got {floors!r}")


def validate(directory: Path, version: str) -> None:
    stem = f"duroxide-{version}"
    wheels = sorted(directory.glob("*.whl"))
    if len(wheels) != 5:  # Two macOS, two Linux, one Windows.
        raise ValueError(f"{directory}: expected five wheels, found {[p.name for p in wheels]}")
    for path in wheels:
        if not re.fullmatch(rf"{re.escape(stem)}-cp311-abi3-[a-z0-9_]+(?:\.[a-z0-9_]+)*\.whl", path.name):
            raise ValueError(f"{path.name}: expected {stem}-cp311-abi3-<platform>.whl")
        try:
            with ZipFile(path) as wheel:
                entries = [p for p in wheel.namelist() if re.fullmatch(r"[^/]+\.dist-info/METADATA", p)]
                if entries != [f"{stem}.dist-info/METADATA"]:
                    raise ValueError(f"{path.name}: expected one top-level {stem}.dist-info/METADATA, got {entries!r}")
                check_floor(wheel.read(entries[0]), path)
        except BadZipFile as exc:
            raise ValueError(f"{path.name}: {exc}") from exc

    path = directory / f"{stem}.tar.gz"
    sdists = list(directory.glob("*.tar.gz"))
    if sdists != [path]:
        raise ValueError(f"{directory}: expected only {path.name}, found {[p.name for p in sdists]}")
    try:
        with tarfile.open(path, "r:gz") as sdist:
            entries = [m for m in sdist if m.name == f"{stem}/PKG-INFO"]
            if len(entries) != 1 or not entries[0].isfile():
                raise ValueError(f"{path.name}: expected one regular {stem}/PKG-INFO")
            check_floor(sdist.extractfile(entries[0]).read(), path)
    except (tarfile.TarError, EOFError) as exc:
        raise ValueError(f"{path.name}: {exc}") from exc


if __name__ == "__main__":
    with Path(__file__).resolve().parents[1].joinpath("pyproject.toml").open("rb") as manifest:
        version = tomllib.load(manifest)["project"]["version"]
    try:
        validate(Path(sys.argv[1]), version)
    except ValueError as exc:
        sys.exit(str(exc))
