import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# (file, regex whose group 1 is the version); each file keeps its own version line.
TARGETS = [
    (ROOT / "VERSION", r"^(\d+\.\d+\.\d+)$"),
    (ROOT / "packages/npm/package.json", r'^  "version": "(\d+\.\d+\.\d+)",$'),
    (ROOT / "packages/python/pyproject.toml", r'^version = "(\d+\.\d+\.\d+)"$'),
]


def bump(version: str, level: str) -> str:
    major, minor, patch = (int(p) for p in version.split("."))
    if level == "major":
        return f"{major + 1}.0.0"
    if level == "minor":
        return f"{major}.{minor + 1}.0"
    return f"{major}.{minor}.{patch + 1}"


def main() -> None:
    if len(sys.argv) != 2 or sys.argv[1] not in ("patch", "minor", "major"):
        sys.exit("usage: bump_version.py patch|minor|major")
    level = sys.argv[1]
    for path, pattern in TARGETS:
        text = path.read_text()
        matches = list(re.finditer(pattern, text, re.MULTILINE))
        if len(matches) != 1:
            sys.exit(f"{path}: expected one version line, found {len(matches)}")
        m = matches[0]
        new = bump(m.group(1), level)
        path.write_text(text[: m.start(1)] + new + text[m.end(1) :])
        print(f"{path.relative_to(ROOT)}: {m.group(1)} -> {new}")


if __name__ == "__main__":
    main()
