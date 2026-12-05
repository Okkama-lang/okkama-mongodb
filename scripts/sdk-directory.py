"""Fills a Cargo directory source with exactly the packages of a Cargo.lock.

    python3 -I scripts/sdk-directory.py CARGO_LOCK PACKED_DIR OUT_DIR

Every crates.io package of the lock that has a checksum is downloaded from
static.crates.io and checked against that checksum. A crates.io package
without a checksum must be a locally packed .crate in PACKED_DIR (the SDK
candidate, Okkama-lang/okkama#1238): it is taken from there, and its
.cargo-checksum.json says `"package": null`, as Cargo expects for a lock
entry without a checksum. Path packages are skipped. Each crate is unpacked
into OUT_DIR/NAME-VERSION with the per-file checksums Cargo verifies.
"""

import concurrent.futures
import hashlib
import json
import os
import sys
import tarfile
import urllib.request

CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"


def lock_packages(path):
    packages, current = [], None
    with open(path, encoding="utf-8") as lock:
        for line in lock:
            line = line.strip()
            if line == "[[package]]":
                current = {}
                packages.append(current)
            elif line.startswith("["):
                current = None
            elif current is not None and " = " in line and not line.startswith("dependencies"):
                key, value = line.split(" = ", 1)
                if value.startswith('"'):
                    current[key] = json.loads(value)
    return packages


def unpack(crate_bytes, name, version, package_checksum, out):
    target = os.path.join(out, f"{name}-{version}")
    if os.path.exists(target):
        raise SystemExit(f"{target} exists; use an empty OUT_DIR")
    prefix = f"{name}-{version}/"
    files = {}
    tmp = target + ".crate"
    with open(tmp, "wb") as handle:
        handle.write(crate_bytes)
    with tarfile.open(tmp, "r:gz") as archive:
        for member in archive.getmembers():
            if not member.name.startswith(prefix) or ".." in member.name.split("/"):
                raise SystemExit(f"{name} {version}: unexpected path {member.name}")
            if member.isdir():
                continue
            if not member.isfile():
                raise SystemExit(f"{name} {version}: not a regular file: {member.name}")
            relative = member.name[len(prefix):]
            data = archive.extractfile(member).read()
            destination = os.path.join(target, relative)
            os.makedirs(os.path.dirname(destination), exist_ok=True)
            with open(destination, "wb") as handle:
                handle.write(data)
            if member.mode & 0o111:
                os.chmod(destination, 0o755)
            files[relative] = hashlib.sha256(data).hexdigest()
    os.remove(tmp)
    with open(os.path.join(target, ".cargo-checksum.json"), "w", encoding="utf-8") as handle:
        json.dump({"files": files, "package": package_checksum}, handle, sort_keys=True)


def download(name, version, checksum):
    url = f"https://static.crates.io/crates/{name}/{name}-{version}.crate"
    request = urllib.request.Request(url, headers={"User-Agent": "okkama-mongodb-ci"})
    with urllib.request.urlopen(request, timeout=60) as response:
        data = response.read()
    actual = hashlib.sha256(data).hexdigest()
    if actual != checksum:
        raise SystemExit(f"{name} {version}: sha256 {actual}, the lock says {checksum}")
    return data


def main():
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    lock, packed, out = sys.argv[1:]
    os.makedirs(out, exist_ok=True)
    unused = {f for f in os.listdir(packed) if f.endswith(".crate")}
    remote, local = [], 0
    for package in lock_packages(lock):
        name, version = package["name"], package["version"]
        source = package.get("source")
        if source is None:
            continue
        if source != CRATES_IO:
            raise SystemExit(f"{name} {version}: source {source} is not crates.io")
        checksum = package.get("checksum")
        if checksum is not None:
            remote.append((name, version, checksum))
            continue
        path = os.path.join(packed, f"{name}-{version}.crate")
        unused.discard(f"{name}-{version}.crate")
        if not os.path.isfile(path):
            raise SystemExit(f"{name} {version} has no checksum in the lock and no packed {path}")
        with open(path, "rb") as handle:
            data = handle.read()
        print(f"{name} {version}: packed locally, sha256 {hashlib.sha256(data).hexdigest()}")
        unpack(data, name, version, None, out)
        local += 1
    if unused:
        raise SystemExit(f"packed but not in the lock: {sorted(unused)}")
    if local == 0:
        raise SystemExit("the lock has no package without a checksum: nothing came from the packed SDK")
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        crates = pool.map(lambda entry: download(*entry), remote)
        for (name, version, checksum), data in zip(remote, crates):
            unpack(data, name, version, checksum, out)
    print(f"{len(remote)} crates from crates.io (checksums from the lock), {local} packed locally, in {out}")


main()
