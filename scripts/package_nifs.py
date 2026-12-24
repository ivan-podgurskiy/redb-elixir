"""Package the two production cdylibs with stable tar headers for RustlerPrecompiled."""
import argparse
import gzip
import hashlib
import io
import struct
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VERSION = "0.1.0"
TARGETS = ("aarch64-apple-darwin", "x86_64-unknown-linux-gnu")
DIRECTORY = Path("native/precompiled_nifs")
MANIFEST = Path("checksum-Elixir.Redb.Native.exs")


def basename(target):
    return f"libredb_nif-v{VERSION}-nif-2.15-{target}.so"


def validate(data, target):
    # Mach-O 64 ARM64 MH_DYLIB, or little-endian ELF64 ET_DYN EM_X86_64.
    if target == TARGETS[0]:
        valid = (data[:8] == bytes.fromhex("cffaedfe0c000001") and data[12:16] == struct.pack("<I", 6))
    else:
        valid = data[:6] == b"\x7fELF\x02\x01" and data[16:20] == struct.pack("<HH", 3, 62)
    if not valid or b"nif_init" not in data:
        raise ValueError(f"wrong library format for {target}")


def checksum_map(archives):
    entries = [f'  "{name}" => "sha256:{hashlib.sha256(data).hexdigest()}",\n'
               for name, data in sorted(archives.items())]
    return ("%{\n" + "".join(entries) + "}\n").encode()


def pack(data, target):
    validate(data, target)
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as archive:
        member = tarfile.TarInfo(basename(target))
        member.size = len(data)
        member.mode = 0o755
        archive.addfile(member, io.BytesIO(data))
    return gzip.compress(buf.getvalue(), mtime=0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("macos_arm64", type=Path)
    parser.add_argument("linux_amd64", type=Path)
    args = parser.parse_args()
    archives = {basename(t) + ".tar.gz": pack(p.read_bytes(), t)
                for t, p in zip(TARGETS, (args.macos_arm64, args.linux_amd64))}
    (ROOT / DIRECTORY).mkdir(exist_ok=True)
    for filename, payload in archives.items():
        (ROOT / DIRECTORY / filename).write_bytes(payload)
    (ROOT / MANIFEST).write_bytes(checksum_map(archives))
    print((ROOT / MANIFEST).read_text(), end="")
