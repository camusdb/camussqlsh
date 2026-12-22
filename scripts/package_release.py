#!/usr/bin/env python3
"""Packs the Native AOT binaries of camus-cli into the files of a GitHub release.

The release workflow (.github/workflows/release.yml) downloads the binary of each platform from the
Native AOT jobs, and then runs this script. The script writes these files into --out:

- camus-cli-<version>-<rid>.tar.gz for Linux and macOS, and camus-cli-<version>-<rid>.zip for Windows.
  Each archive has one folder with the binary (camus-cli, or camus-cli.exe on Windows), LICENSE and
  README.md.
- SHA256SUMS: the SHA-256 checksum of each archive, in the format of sha256sum.

The script also writes the release notes into --notes.

    python3 scripts/package_release.py --version 0.19.2 --tag v0.19.2 --repo camusdb/camussqlsh \\
        --binaries artifacts --out dist --notes release-notes.md

--source is the checkout of the tag, for LICENSE and README.md. Without it, the files come from the
repository of this script.

--binaries is the folder that actions/download-artifact fills: one folder for each artifact, with the
name camus-cli-<rid>, that holds the binary as dotnet publish names it (CamusDb.SqlSh or
CamusDb.SqlSh.exe).
"""

import argparse
import hashlib
import io
import sys
import tarfile
import time
import zipfile
from pathlib import Path

# The order of the platforms in the release notes.
PLATFORMS = [
    ("linux-x64", "Linux x64"),
    ("linux-arm64", "Linux ARM64"),
    ("osx-arm64", "macOS on Apple silicon"),
    ("osx-x64", "macOS on Intel"),
    ("win-x64", "Windows x64"),
    ("win-arm64", "Windows ARM64"),
]

ROOT = Path(__file__).resolve().parent.parent

# Files from the checkout of the tag that go into each archive, next to the binary.
EXTRA_FILES = ["LICENSE", "README.md"]

# GitHub shows each line break of a release body, so each paragraph and each list item is one line.
NOTES = """\
camus-cli {version} as one native binary for each platform. The binaries do not need .NET.

| Platform | File |
| --- | --- |
{rows}

To install on Linux or macOS, download the archive for your platform and put `camus-cli` in a folder on your `PATH`. This example is for macOS on Apple silicon:

```shell
curl -fsSL https://github.com/{repo}/releases/download/{tag}/camus-cli-{version}-osx-arm64.tar.gz | tar -xz
sudo mkdir -p /usr/local/bin
sudo mv camus-cli-{version}-osx-arm64/camus-cli /usr/local/bin/
camus-cli -v
```

To install on Windows, extract the zip file and put `camus-cli.exe` in a folder on your `PATH`.

- The Linux binaries need glibc 2.35 or later, for example Ubuntu 22.04 or Debian 12. They do not run on Alpine Linux, because Alpine uses musl and not glibc.
- The macOS binaries need macOS 14 or later.
- The x64 binaries need a processor with the x86-64-v2 instruction set (SSE4.2 and POPCNT). Processors made before about 2009 do not have it.
- The macOS binaries have no Apple Developer ID signature. If a web browser downloads the archive, macOS blocks the binary. Download the archive with `curl` as in the example. Or, after you extract the archive, run `xattr -d com.apple.quarantine camus-cli`.
- `SHA256SUMS` has the SHA-256 checksum of each archive.

The shell is also a .NET tool on NuGet. With the .NET 10 or 11 SDK, install it with `dotnet tool install --global CamusDB.SqlSh`.
"""


def is_windows(rid):
    return rid.startswith("win-")


def archive_name(version, rid):
    return f"camus-cli-{version}-{rid}" + (".zip" if is_windows(rid) else ".tar.gz")


def find_binary(binaries, rid):
    exe = ".exe" if is_windows(rid) else ""
    path = binaries / f"camus-cli-{rid}" / f"CamusDb.SqlSh{exe}"
    if not path.is_file():
        sys.exit(f"error: no binary for {rid}: {path} does not exist")
    return path


def archive_members(binary, rid, source):
    """Returns (name in the archive folder, bytes, Unix mode) for each file of the archive."""
    exe = ".exe" if is_windows(rid) else ""
    members = [(f"camus-cli{exe}", binary.read_bytes(), 0o755)]
    for name in EXTRA_FILES:
        members.append((name, (source / name).read_bytes(), 0o644))
    return members


def write_tar_gz(path, folder, members, mtime):
    with tarfile.open(path, "w:gz", format=tarfile.PAX_FORMAT) as tar:
        info = tarfile.TarInfo(folder)
        info.type = tarfile.DIRTYPE
        info.mode = 0o755
        info.mtime = mtime
        tar.addfile(info)
        for name, data, mode in members:
            # The artifact download loses the Unix file mode, so the mode is set here.
            info = tarfile.TarInfo(f"{folder}/{name}")
            info.size = len(data)
            info.mode = mode
            info.mtime = mtime
            tar.addfile(info, io.BytesIO(data))


def write_zip(path, folder, members, mtime):
    date_time = time.gmtime(mtime)[:6]
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, data, mode in members:
            info = zipfile.ZipInfo(f"{folder}/{name}", date_time)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (0o100000 | mode) << 16
            archive.writestr(info, data)


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description="Pack the camus-cli binaries into release archives.")
    parser.add_argument("--version", required=True, help="the version without the v, for example 0.19.2")
    parser.add_argument("--tag", required=True, help="the tag of the release, for example v0.19.2")
    parser.add_argument("--repo", required=True, help="owner/name of the GitHub repository")
    parser.add_argument("--source", type=Path, default=ROOT,
                        help="the checkout of the tag, for LICENSE and README.md")
    parser.add_argument("--binaries", required=True, type=Path, help="the folder with the artifacts")
    parser.add_argument("--out", required=True, type=Path, help="the folder for the release files")
    parser.add_argument("--notes", required=True, type=Path, help="the file for the release notes")
    args = parser.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    mtime = int(time.time())
    names = []
    rows = []

    for rid, title in PLATFORMS:
        binary = find_binary(args.binaries, rid)
        name = archive_name(args.version, rid)
        folder = f"camus-cli-{args.version}-{rid}"
        members = archive_members(binary, rid, args.source)
        if is_windows(rid):
            write_zip(args.out / name, folder, members, mtime)
        else:
            write_tar_gz(args.out / name, folder, members, mtime)
        names.append(name)
        rows.append(f"| {title} | `{name}` |")
        print(f"{name}  {(args.out / name).stat().st_size:,} bytes")

    sums = "".join(f"{sha256(args.out / name)}  {name}\n" for name in names)
    (args.out / "SHA256SUMS").write_text(sums, encoding="utf-8", newline="\n")

    notes = NOTES.format(version=args.version, tag=args.tag, repo=args.repo, rows="\n".join(rows))
    args.notes.write_text(notes, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
