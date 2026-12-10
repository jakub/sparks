#!/usr/bin/env python3
"""Resolve a release event to one immutable tag commit, emitting GitHub job outputs."""

import re
import subprocess
import sys

from release_version import references


def resolve(event: str, ref: str, requested_tag: str) -> tuple[str, str, str, str]:
    if event == "workflow_dispatch":
        tag = requested_tag
    elif event == "push" and ref.startswith("refs/tags/"):
        tag = ref.removeprefix("refs/tags/")
    else:
        raise ValueError("release requires a tag push or workflow_dispatch")

    version, image_tag = references(tag)
    subprocess.run(
        ["git", "fetch", "--no-tags", "--depth=1", "origin", f"refs/tags/{tag}"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
        text=True,
    ).strip()
    if re.fullmatch(r"[0-9a-f]{40}", commit) is None:
        raise ValueError("release tag did not resolve to a commit SHA")
    return tag, commit, version, image_tag


if __name__ == "__main__":
    try:
        if len(sys.argv) != 4:
            raise ValueError("usage: resolve-source.py EVENT REF REQUESTED_TAG")
        tag, commit, version, image_tag = resolve(*sys.argv[1:])
    except (ValueError, subprocess.CalledProcessError) as error:
        print(f"Release source resolution failed: {error}", file=sys.stderr)
        sys.exit(1)
    print(f"tag={tag}\nsha={commit}\nversion={version}\nimage_tag={image_tag}")
