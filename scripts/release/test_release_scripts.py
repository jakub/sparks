#!/usr/bin/env python3
"""Unit tests for Sparks release scripts and Helm chart packaging."""

import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from release_version import references

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = Path(__file__).resolve().parent


class ReleaseVersionTests(unittest.TestCase):
    def test_valid_semver_tags(self):
        self.assertEqual(references("v0.1.0"), ("0.1.0", "0.1.0"))
        self.assertEqual(references("v1.2.3-rc.1"), ("1.2.3-rc.1", "1.2.3-rc.1"))
        self.assertEqual(references("v1.2.3-rc.1+build.7"), ("1.2.3-rc.1+build.7", "1.2.3-rc.1"))

    def test_rejects_invalid_tags(self):
        for bad in ("0.1.0", "v1.0", "v01.0.0", "latest", "v1.0.0 ", "refs/tags/v1.0.0"):
            with self.assertRaises(ValueError, msg=bad):
                references(bad)


class ChartPackagingTests(unittest.TestCase):
    @unittest.skipUnless(shutil.which("helm"), "helm CLI required")
    def test_package_chart_stamps_exact_tags_and_validates(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "out"
            subprocess.run(
                [
                    "bash",
                    str(SCRIPTS / "package-chart.sh"),
                    "v0.2.0-rc.1+build.4",
                    "0.2.0-rc.1",
                    str(REPO_ROOT / "chart" / "sparks"),
                    str(dest),
                ],
                check=True,
            )
            tgz = dest / "sparks-0.2.0-rc.1+build.4.tgz"
            self.assertTrue(tgz.is_file(), f"missing {tgz}")

            # Lint packaged chart with required runtime secrets provided
            subprocess.run(
                [
                    "helm",
                    "lint",
                    str(tgz),
                    "--strict",
                    "--set",
                    "database.existingSecret=sparks-db-app",
                    "--set",
                    "auth.existingSecret=sparks-auth",
                ],
                check=True,
            )

            rendered = subprocess.check_output(
                [
                    "helm",
                    "template",
                    "sparks",
                    str(tgz),
                    "--set",
                    "database.existingSecret=sparks-db-app",
                    "--set",
                    "auth.existingSecret=sparks-auth",
                    "--set",
                    "httpRoute.enabled=true",
                    "--set",
                    "httpRoute.parentRef.name=traefik",
                    "--set",
                    "httpRoute.hostnames[0]=sparks.example.com",
                    "--set",
                    "grpcRoute.enabled=true",
                    "--set",
                    "grpcRoute.parentRef.name=traefik",
                    "--set",
                    "grpcRoute.hostnames[0]=sparks-grpc.example.com",
                ],
                text=True,
            )
            self.assertIn("ghcr.io/jakub/sparks-core:0.2.0-rc.1", rendered)
            self.assertIn("ghcr.io/jakub/sparks-asr:0.2.0-rc.1", rendered)
            self.assertIn("https://sparks.example.com", rendered)
            self.assertIn("kind: HTTPRoute", rendered)
            self.assertIn("kind: GRPCRoute", rendered)

            # Source chart must remain untouched with empty tags
            src_values = (REPO_ROOT / "chart" / "sparks" / "values.yaml").read_text()
            self.assertEqual(src_values.count('    tag: ""\n'), 2)


if __name__ == "__main__":
    unittest.main()
