#!/usr/bin/env python3
"""Release tag grammar and published references.

Usage: release_version.py TAG
Prints "VERSION IMAGE_TAG" for a v-prefixed SemVer release tag, or exits 2.
"""

import re
import sys

NUMBER = r"(?:0|[1-9][0-9]*)"
PRERELEASE = rf"(?:{NUMBER}|[0-9A-Za-z-]*[A-Za-z-][0-9A-Za-z-]*)"
TAG = re.compile(
    rf"v{NUMBER}\.{NUMBER}\.{NUMBER}"
    rf"(?:-{PRERELEASE}(?:\.{PRERELEASE})*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
)


def references(tag: str) -> tuple[str, str]:
    """Return (chart_version, image_tag) for a release tag."""
    if TAG.fullmatch(tag) is None:
        raise ValueError("release tag must be v-prefixed SemVer, for example v0.1.0")
    version = tag.removeprefix("v")
    return version, version.partition("+")[0]


if __name__ == "__main__":
    try:
        if len(sys.argv) != 2:
            raise ValueError("usage: release_version.py TAG")
        print(*references(sys.argv[1]))
    except ValueError as error:
        print(error, file=sys.stderr)
        sys.exit(2)
