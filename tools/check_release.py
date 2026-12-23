"""Offline collection boundary and wheel integrity checks; never connects an account."""

import argparse
import base64
import csv
from configparser import ConfigParser
import hashlib
import io
import json
import re
import tomllib
from pathlib import Path
from zipfile import ZipFile

from finalize_wheel import DIST_INFO, KIT, SOURCE_FILE_COUNT, VERSION, archive_name, component_source, verify_corresponding_source

ROOT = Path(__file__).resolve().parents[1]
COMPONENT = ROOT / "adapters/ctrader"
ENTRY_POINT_GROUP = "tradelearn.store_adapters"
ENTRY_POINTS = {
    "ctrader": "tl_store.ctrader:build_adapter",
    "mt5": "tl_store.mt5:build_adapter",
}
DESCRIPTOR_GROUP = "tradelearn.adapter_descriptors"
DESCRIPTOR_POINTS = {
    "ctrader": "tl_store.ctrader.descriptor:DESCRIPTOR",
    "mt5": "tl_store.mt5.descriptor:DESCRIPTOR",
}
ALL_GROUPS = {ENTRY_POINT_GROUP: ENTRY_POINTS, DESCRIPTOR_GROUP: DESCRIPTOR_POINTS}
FORBIDDEN = (".local-backups/", "/Users/", "交易系统/", "monitor_core")


def check_source():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    if project.get("entry-points") != ALL_GROUPS:
        raise ValueError("Store adapter discovery manifest differs")
    if len(component_source(ROOT)) != SOURCE_FILE_COUNT:
        raise ValueError("recipient component source closure differs")
    count = 0
    for path in COMPONENT.rglob("*"):
        if path.is_symlink():
            raise ValueError(f"symlink in public source: {path.relative_to(ROOT)}")
        if not path.is_file() or any(
            p in ("target", "__pycache__", ".pytest_cache") for p in path.parts
        ):
            continue
        if path.suffix in (".py", ".rs", ".md", ".toml", ".yml"):
            text = path.read_text(encoding="utf-8")
            if any(value in text for value in FORBIDDEN):
                raise ValueError(f"internal reference in {path.relative_to(ROOT)}")
        count += 1
    inventory = json.loads((COMPONENT / "LICENSES/inventory.json").read_text(encoding="utf-8"))
    for crate in inventory["packages"]:
        assert crate["license_files"], f"missing license text: {crate['package']}"
        for item in crate["license_files"]:
            data = (COMPONENT / "LICENSES" / item["file"]).read_bytes()
            assert hashlib.sha256(data).hexdigest() == item["sha256"], item["file"]
    return count, len(inventory["packages"])


def check_native_privacy(body):
    """Reject private build roots; diagnostics disclose only class and fingerprint."""
    markers = (b"/Users/", bytes([92]) + b"Users" + bytes([92]), b".local-backups")
    for marker in markers:
        offset = body.find(marker)
        if offset < 0:
            continue
        context = body[offset:offset + 512].split(b"\0", 1)[0]
        category = ("cargo-registry" if b".cargo" in context or b"registry" in context
                    else "rust-toolchain" if b".rustup" in context else "private-build-root")
        raise ValueError("native private build path category=" + category
                         + "; fingerprint=" + hashlib.sha256(context).hexdigest())


def check_entry_points(body):
    parser = ConfigParser(interpolation=None)
    parser.read_string(body)
    if sorted(parser.sections()) != sorted(ALL_GROUPS) or any(
        dict(parser[group]) != points for group, points in ALL_GROUPS.items()
    ):
        raise ValueError("wheel Store adapter discovery differs")


def check_wheel(path):
    with ZipFile(path) as archive:
        names = archive.namelist()
        assert len(names) == len(set(names)), "duplicate member"
        assert all(not n.startswith("/") and ".." not in Path(n).parts for n in names)
        record = next(n for n in names if n.endswith(".dist-info/RECORD"))
        rows = list(csv.reader(io.StringIO(archive.read(record).decode())))
        assert {row[0] for row in rows} == set(names), "RECORD member coverage"
        for name, digest, size in rows:
            if name == record:
                assert digest == size == ""
                continue
            data = archive.read(name)
            actual = (
                "sha256="
                + base64.urlsafe_b64encode(hashlib.sha256(data).digest())
                .rstrip(b"=")
                .decode()
            )
            assert digest == actual and int(size) == len(data), name
        assert any(
            n.startswith("tl_store/ctrader/_native") and n.endswith((".so", ".pyd"))
            for n in names
        )
        metadata = archive.read(
            next(n for n in names if n.endswith(".dist-info/METADATA"))
        ).decode()
        assert [line for line in metadata.splitlines() if line.startswith("Version: ")] == [f"Version: {VERSION}"]
        assert "Name: tl-store" in metadata
        check_entry_points(archive.read(DIST_INFO + "/entry_points.txt").decode())
        assert "Provides-Extra: mt5" in metadata
        assert any(
            re.fullmatch(r"""Requires-Dist: websockets[^;]*;\s*extra\s*==\s*(['"])mt5\1""", line)
            for line in metadata.splitlines()
        )
        assert "License-Expression: LGPL-3.0-only" in metadata
        assert "nautilus" in metadata and "2.0.0rc7" in metadata
        verify_corresponding_source(
            {n: archive.read(n) for n in names if n.startswith(KIT)}, ROOT
        )
        assert not any("test_monitor_roundtrip" in n for n in names)
        for name in names:
            # Source tools contain explicit forbidden-pattern guards. They are
            # matched byte-for-byte against the qualified component above.
            if not name.startswith(KIT) and name.endswith(
                (".py", ".md", ".json", ".toml", ".txt", ".yml")
            ):
                assert not any(v in archive.read(name).decode() for v in FORBIDDEN), (
                    name
                )
        for name in names:
            if name.endswith((".so", ".pyd")):
                body = archive.read(name)
                check_native_privacy(body)
        assert any(
            n.endswith("/licenses/adapters/ctrader/COPYING.LESSER") for n in names
        )
        assert not any(n.startswith("lq_adapter_ctrader/") for n in names)
        for source in (COMPONENT / "python/tl_store").rglob("*.py"):
            member = archive_name(source, COMPONENT / "python")
            assert archive.read(member) == source.read_bytes(), member
        for source in (COMPONENT / "LICENSES").iterdir():
            matches = [
                n
                for n in names
                if n.endswith("/licenses/adapters/ctrader/LICENSES/" + source.name)
            ]
            assert len(matches) == 1, source.name
            assert archive.read(matches[0]) == source.read_bytes(), source.name
    return len(names)


def check_build_run(run, sha, *, macos=True):
    """Release may consume only the exact private-main CI artifact: a successful run, or (``macos=False``) a finished
    run whose macOS targets are still outstanding. Every wheel that exists was uploaded only after its own target's
    build and tests passed, and the release step demands every non-macOS target."""
    if run.get("status") != "completed" or run.get("head_sha") != sha or (macos and run.get("conclusion") != "success"):
        raise ValueError("successful exact-SHA CI run required")
    if (
        run.get("path") != ".github/workflows/ci.yml"
        or run.get("head_branch") != "main"
    ):
        raise ValueError("qualified main CI workflow required")
    if run.get("event") not in ("push", "workflow_dispatch"):
        raise ValueError("release cannot consume pull-request artifacts")
    for field in ("repository", "head_repository"):
        if run.get(field, {}).get("full_name") != "MuuYesen/tl-store":
            raise ValueError("qualified repository differs")
    return {"run": run["id"], "sha": sha, "qualified": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--wheel", nargs="*", type=Path, default=[])
    parser.add_argument("--qualified-run", type=Path)
    parser.add_argument("--sha")
    parser.add_argument("--without-macos", action="store_true")
    args = parser.parse_args()
    if args.qualified_run:
        print(
            json.dumps(
                check_build_run(json.loads(args.qualified_run.read_text(encoding="utf-8")), args.sha, macos=not args.without_macos)
            )
        )
    files, crates = check_source()
    wheels = {p.name: check_wheel(p) for p in args.wheel}
    print(
        json.dumps(
            {"source_files": files, "locked_crates": crates, "wheel_members": wheels},
            sort_keys=True,
        )
    )
