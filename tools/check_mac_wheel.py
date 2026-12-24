"""Compare a macOS universal2 wheel of tif1-native with a published one, on any system.

    python tools/check_mac_wheel.py NEW.whl PUBLISHED.whl

Prints, for each architecture, the minimum macOS version, the linked libraries, the number of
imported symbols and the state of the code signature, then the symbols only one of the two wheels
imports. The exit code is 1 when an architecture is missing, when the arm64 half has no signature or
a wrong page hash (macOS on Apple chips refuses to load it), or when the minimum version is higher
than in the published wheel. It reads the files only: whether the wheel works needs a Mac.

Needs `lief` (`uv pip install lief`), which is not a dependency of tif1. Used for the wheel that
`native/README.md` describes ("Wheels").
"""

import hashlib
import struct
import sys
import zipfile
from pathlib import Path
from typing import Any

FAT_MAGIC = 0xCAFEBABE
CODE_DIRECTORY_MAGIC = 0xFADE0C02
LC_CODE_SIGNATURE = 0x1D
ARCHITECTURES = {0x01000007: "x86_64", 0x0100000C: "arm64"}
HASHES = {1: hashlib.sha1, 2: hashlib.sha256}


def signature_state(image: bytes) -> tuple[bool, str]:
    """Check the page hashes of a thin 64-bit Mach-O image: ``(valid, description)``."""
    commands = struct.unpack("<I", image[16:20])[0]
    offset, start = 32, None
    for _ in range(commands):
        command, size = struct.unpack("<II", image[offset : offset + 8])
        if command == LC_CODE_SIGNATURE:
            start = struct.unpack("<I", image[offset + 8 : offset + 12])[0]
        offset += size
    if start is None:
        return False, "none"
    blob = image[start:]
    pages = wrong = 0
    complete = False
    for i in range(struct.unpack(">I", blob[8:12])[0]):
        directory = blob[struct.unpack(">I", blob[16 + 8 * i : 20 + 8 * i])[0] :]
        if struct.unpack(">I", directory[:4])[0] != CODE_DIRECTORY_MAGIC:
            continue
        hashes, _, _, count, limit = struct.unpack(">5I", directory[16:36])
        length, kind, _, page_bits = directory[36:40]
        complete = limit == start
        for k in range(count):
            page = image[k << page_bits : min((k + 1) << page_bits, limit)]
            expected = directory[hashes + k * length : hashes + (k + 1) * length]
            wrong += HASHES[kind](page).digest()[:length] != expected
        pages += count
    valid = pages > 0 and wrong == 0 and complete
    return valid, f"{pages} pages, {wrong} wrong, {'whole' if complete else 'part of the'} file"


def read_wheel(path: Path) -> dict[str, dict[str, Any]]:
    """Return the facts of each architecture of the wheel's extension module."""
    import lief

    with zipfile.ZipFile(path) as wheel:
        library = wheel.read(next(n for n in wheel.namelist() if n.endswith(".so")))
    magic, count = struct.unpack(">II", library[:8])
    if magic != FAT_MAGIC:
        raise SystemExit(f"{path.name}: not a universal2 library")
    facts = {}
    for i in range(count):
        cpu, _, start, size, _ = struct.unpack(">5I", library[8 + 20 * i : 28 + 20 * i])
        image = library[start : start + size]
        binary = lief.MachO.parse(list(image)).at(0)
        version = binary.build_version.minos if binary.has_build_version else None
        facts[ARCHITECTURES.get(cpu, hex(cpu))] = {
            "minos": tuple(version or binary.version_min.version),
            "libraries": [str(library.name) for library in binary.libraries],
            "imports": {str(symbol.name) for symbol in binary.imported_symbols},
            "signature": signature_state(image),
        }
    return facts


def main() -> int:
    """Print the comparison and return the exit code."""
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    new, published = (read_wheel(Path(argument)) for argument in sys.argv[1:])
    problems = [f"{name} is missing" for name in published if name not in new]
    for name, facts in new.items():
        valid, state = facts["signature"]
        print(f"{name}: macOS {facts['minos']}, {len(facts['imports'])} imports, signature {state}")
        print(f"  libraries: {', '.join(facts['libraries'])}")
        if name == "arm64" and not valid:
            problems.append("the arm64 signature is not valid")
        if name in published:
            old = published[name]
            print(f"  imported only by the new wheel: {sorted(facts['imports'] - old['imports'])}")
            print(f"  only by the published wheel: {sorted(old['imports'] - facts['imports'])}")
            if facts["minos"] > old["minos"]:
                problems.append(f"{name} needs macOS {facts['minos']}, was {old['minos']}")
    print("\n".join(problems) or "no problem found")
    return bool(problems)


if __name__ == "__main__":
    sys.exit(main())
