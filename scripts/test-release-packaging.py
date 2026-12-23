#!/usr/bin/env python3
"""Verify the contents and digests of release archives, or exercise that verifier with fixtures."""

import argparse
import hashlib
import io
import json
from pathlib import Path
import re
import tarfile
import tempfile
import zipfile


TARGETS = ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu",
           "aarch64-apple-darwin", "x86_64-pc-windows-msvc")


def names(path):
    if path.name.endswith(".zip"):
        with zipfile.ZipFile(path) as archive:
            return set(archive.namelist())
    with tarfile.open(path) as archive:
        return set(archive.getnames())

def read(path, name):
    if path.name.endswith(".zip"):
        with zipfile.ZipFile(path) as archive:
            return archive.read(name)
    with tarfile.open(path) as archive:
        with archive.extractfile(name) as file:
            return file.read()


def verify(dist, version, targets):
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9.-]+)?", version):
        raise ValueError(f"invalid release version {version}")
    for target in targets:
        roles = ("cli",) if "windows" in target else ("cli", "node", "server")
        for role in roles:
            suffix = "zip" if "windows" in target else "tar.gz"
            archive = dist / f"ants-{role}-{version}-{target}.{suffix}"
            root = archive.name.removesuffix(f".{suffix}")
            binaries = {"cli": ["ants"], "node": ["ants-node", "ants"],
                        "server": ["ants-server", "ants-node", "ants"]}[role]
            if "windows" in target:
                binaries = [name + ".exe" for name in binaries]
            elif role != "cli":
                binaries += ["nats-server", "LICENSE-nats-server"]
            expected = {f"{root}/{name}" for name in [*binaries, "LICENSE", "README.md"]}
            actual = {name.rstrip("/") for name in names(archive) if name.rstrip("/") != root}
            if role != "cli":
                if not any(name.startswith(f"{root}/api/") for name in actual):
                    raise ValueError(f"{archive}: missing API contract")
                for name in ["openapi.json", "vectors"]:
                    if not any(item == f"{root}/api/{name}" or item.startswith(f"{root}/api/{name}/") for item in actual):
                        raise ValueError(f"{archive}: missing api/{name}")
                if not json.loads(read(archive, f"{root}/api/openapi.json")).get("openapi"):
                    raise ValueError(f"{archive}: invalid API document")
            if not expected <= actual:
                raise ValueError(f"{archive}: missing {sorted(expected - actual)}")
            if role == "cli" and any("nats-server" in name or "/api/" in name or name.endswith(("ants-node", "ants-server")) for name in actual):
                raise ValueError(f"{archive}: a CLI archive contains operator or bus files")
            if role == "node" and any(name.endswith("/ants-server") for name in actual):
                raise ValueError(f"{archive}: a node archive contains the service")
    if "x86_64-unknown-linux-gnu" in targets:
        if not (dist / "openapi.json").is_file() or not (dist / "api-vectors.tar.gz").is_file():
            raise ValueError("missing standalone API artifacts")
        if "vectors" not in names(dist / "api-vectors.tar.gz"):
            raise ValueError("missing vectors in api-vectors.tar.gz")
        if not json.loads((dist / "openapi.json").read_bytes()).get("openapi"):
            raise ValueError("invalid standalone API document")
    if targets == TARGETS:
        sums = dist / "SHA256SUMS"
        if not sums.is_file():
            raise ValueError("missing SHA256SUMS")
        entries = {}
        for line in sums.read_text().splitlines():
            digest, name = line.split(maxsplit=1)
            name = name.removeprefix("*")
            if name in entries or not re.fullmatch("[0-9a-f]{64}", digest):
                raise ValueError(f"invalid or duplicate checksum: {line}")
            entries[name] = digest
        artifacts = {path.name for path in dist.iterdir() if path.is_file() and path != sums}
        if set(entries) != artifacts:
            raise ValueError(f"checksum artifacts differ: {set(entries) ^ artifacts}")
        for name, digest in entries.items():
            if hashlib.sha256((dist / name).read_bytes()).hexdigest() != digest:
                raise ValueError(f"checksum mismatch: {name}")


def fixture(dist):
    version = "v9.8.7"
    for target in TARGETS:
        for role in (("cli",) if "windows" in target else ("cli", "node", "server")):
            suffix = "zip" if "windows" in target else "tar.gz"
            root = f"ants-{role}-{version}-{target}"
            binaries = {"cli": ["ants"], "node": ["ants-node", "ants"],
                        "server": ["ants-server", "ants-node", "ants"]}[role]
            if "windows" in target:
                binaries = [name + ".exe" for name in binaries]
            elif role != "cli":
                binaries += ["nats-server", "LICENSE-nats-server"]
            files = [*binaries, "LICENSE", "README.md"]
            if role != "cli":
                files += ["api/openapi.json", "api/vectors/signing.json"]
            if suffix == "zip":
                with zipfile.ZipFile(dist / f"{root}.{suffix}", "w") as archive:
                    for name in files:
                        archive.writestr(f"{root}/{name}", '{"openapi":"3.1"}' if name == "api/openapi.json" else name)
            else:
                with tarfile.open(dist / f"{root}.{suffix}", "w:gz") as archive:
                    for name in files:
                        info = tarfile.TarInfo(f"{root}/{name}")
                        data = b'{"openapi":"3.1"}' if name == "api/openapi.json" else name.encode()
                        info.size = len(data)
                        archive.addfile(info, io.BytesIO(data))
    (dist / "openapi.json").write_text('{"openapi":"3.1"}')
    with tarfile.open(dist / "api-vectors.tar.gz", "w:gz") as archive:
        info = tarfile.TarInfo("vectors/signing.json")
        data = b"{}"
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
        info = tarfile.TarInfo("vectors")
        info.type = tarfile.DIRTYPE
        archive.addfile(info)
    (dist / "SHA256SUMS").write_text("".join(
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n"
        for path in sorted(dist.iterdir()) if path.name != "SHA256SUMS"))
    verify(dist, version, TARGETS)
    sums = dist / "SHA256SUMS"
    original = sums.read_bytes()
    sums.unlink()
    try:
        verify(dist, version, TARGETS)
    except ValueError as error:
        assert "missing SHA256SUMS" in str(error), error
    else:
        raise AssertionError("a release without SHA256SUMS passed")
    sums.write_bytes(original)
    archive = dist / f"ants-cli-{version}-{TARGETS[0]}.tar.gz"
    archive.write_bytes(b"invalid")
    try:
        verify(dist, version, TARGETS)
    except tarfile.ReadError:
        pass
    else:
        raise AssertionError("an invalid archive passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dist", type=Path)
    parser.add_argument("--version")
    parser.add_argument("--target", choices=TARGETS)
    parser.add_argument("--all", action="store_true")
    args = parser.parse_args()
    if args.dist:
        if not args.version or bool(args.target) == args.all:
            parser.error("--dist needs --version and exactly one of --target or --all")
        verify(args.dist, args.version, (args.target,) if args.target else TARGETS)
    else:
        with tempfile.TemporaryDirectory() as path:
            fixture(Path(path))
