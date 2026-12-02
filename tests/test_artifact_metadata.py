import io
import re
import tarfile
from zipfile import ZipFile

import pytest

from ci.validate_artifacts import validate


VERSION = "0.4.0"
STEM = f"duroxide-{VERSION}"
METADATA = f"{STEM}.dist-info/METADATA"
FLOOR = b"Requires-Python: >=3.11\n"
OLD = b"Requires-Python: >=3.9\n"


def write_wheel(path, headers=FLOOR, entries=(METADATA,)):
    with ZipFile(path, "w") as archive:
        for name in entries:
            archive.writestr(name, headers)


def write_sdist(path, headers):
    with tarfile.open(path, "w:gz") as archive:
        member = tarfile.TarInfo(f"{STEM}/PKG-INFO")
        member.size = len(headers)
        archive.addfile(member, io.BytesIO(headers))


@pytest.fixture
def inventory(tmp_path):
    for platform in ("macosx_11_0_arm64", "macosx_11_0_x86_64", "manylinux_2_28_aarch64",
                     "manylinux_2_28_x86_64", "win_amd64"):
        write_wheel(tmp_path / f"{STEM}-cp311-abi3-{platform}.whl")
    write_sdist(tmp_path / f"{STEM}.tar.gz", FLOOR)
    return tmp_path


def test_valid_inventory(inventory):
    validate(inventory, VERSION)


@pytest.mark.parametrize("headers", [OLD, b"", FLOOR + OLD, OLD + FLOOR])
def test_second_wheel_floor(inventory, headers):
    path = sorted(inventory.glob("*.whl"))[1]
    write_wheel(path, headers)
    with pytest.raises(ValueError, match=re.escape(path.name) + ".*Requires-Python"):
        validate(inventory, VERSION)


@pytest.mark.parametrize("entries", [(), ("nested/" + METADATA,), (METADATA, "other.dist-info/METADATA")])
def test_wheel_metadata_count(inventory, entries):
    path = sorted(inventory.glob("*.whl"))[1]
    write_wheel(path, entries=entries)
    with pytest.raises(ValueError, match=re.escape(path.name) + ".*one top-level"):
        validate(inventory, VERSION)


@pytest.mark.parametrize("name", [f"{STEM}-cp39-abi3-win_amd64.whl", "cp311-abi3-win_amd64.whl",
                                  f"{STEM}-cp311-abi3-.whl"])
def test_wheel_filename(inventory, name):
    next(inventory.glob("*.whl")).rename(inventory / name)
    with pytest.raises(ValueError, match=re.escape(name)):
        validate(inventory, VERSION)


def test_sdist_floor(inventory):
    path, = inventory.glob("*.tar.gz")
    write_sdist(path, OLD)
    with pytest.raises(ValueError, match=re.escape(path.name) + ".*Requires-Python"):
        validate(inventory, VERSION)
