#!/usr/bin/env python3
"""Unit tests for Sparks release scripts and Helm chart packaging."""

import hashlib
import os
import shutil
import stat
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
                    "core.annotations.reloader\\.stakater\\.com/auto=true",
                    "--set",
                    "asr.annotations.reloader\\.stakater\\.com/auto=true",
                    "--set",
                    "config.retainBlobDays=45",
                    "--set",
                    "grpcService.type=LoadBalancer",
                    "--set",
                    "grpcService.externalTrafficPolicy=Local",
                    "--set",
                    "grpcTls.mode=certManager",
                    "--set",
                    "grpcTls.certManager.issuerRef.name=letsencrypt-prod",
                    "--set",
                    "grpcTls.certManager.dnsNames[0]=sparks-grpc.example.com",
                    "--set",
                    "httpRoute.enabled=true",
                    "--set",
                    "httpRoute.parentRef.name=traefik",
                    "--set",
                    "httpRoute.hostnames[0]=sparks.example.com",
                ],
                text=True,
            )
            self.assertIn("ghcr.io/jakub/sparks-core:0.2.0-rc.1", rendered)
            self.assertIn("ghcr.io/jakub/sparks-asr:0.2.0-rc.1", rendered)
            self.assertIn("https://sparks.example.com", rendered)
            self.assertIn("kind: HTTPRoute", rendered)
            self.assertIn("kind: Certificate", rendered)
            self.assertIn("sparks-grpc-tls", rendered)
            self.assertIn("SPARKS_GRPC_TLS_CERT", rendered)
            self.assertIn("SPARKS_RETAIN_BLOB_DAYS", rendered)
            self.assertIn('"45"', rendered)
            self.assertIn("SPARKS_ALLOW_UNAUTHENTICATED_NODES", rendered)
            self.assertIn("externalTrafficPolicy: Local", rendered)
            self.assertIn("reloader.stakater.com/auto", rendered)
            self.assertNotIn("appProtocol: kubernetes.io/h2c", rendered)
            # Both sparks-core StatefulSet and sparks-asr Deployment must disable K8s service links
            self.assertEqual(
                rendered.count("enableServiceLinks: false"),
                2,
                "expected enableServiceLinks: false on both core StatefulSet and asr Deployment",
            )

            # Plaintext h2c + GRPCRoute path still renders cleanly when grpcTls.mode=none
            rendered_h2c = subprocess.check_output(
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
                    "grpcRoute.enabled=true",
                    "--set",
                    "grpcRoute.parentRef.name=traefik",
                    "--set",
                    "grpcRoute.hostnames[0]=sparks-grpc.example.com",
                ],
                text=True,
            )
            self.assertIn("kind: GRPCRoute", rendered_h2c)
            self.assertIn("appProtocol: kubernetes.io/h2c", rendered_h2c)
            self.assertNotIn("kind: Certificate", rendered_h2c)

            # Fail-closed guardrails: missing node token without opt-in must fail template render
            res = subprocess.run(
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
                    "auth.nodeTokenKey=",
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(res.returncode, 0, "missing node auth should fail closed")
            self.assertIn("allowUnauthenticatedNodes", res.stderr)

            # Invalid grpcTls config must fail template render
            bad_tls = subprocess.run(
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
                    "grpcTls.mode=certManager",
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(bad_tls.returncode, 0, "incomplete certManager TLS should fail")
            self.assertIn("issuerRef.name", bad_tls.stderr)

            # Source chart must remain untouched with empty tags
            src_values = (REPO_ROOT / "chart" / "sparks" / "values.yaml").read_text()
            self.assertEqual(src_values.count('    tag: ""\n'), 2)


class AsrEntrypointTests(unittest.TestCase):
    def _run_entrypoint(self, extra_env):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            model_bytes = b"dummy-whisper-model"
            model_file = tmp_path / "dummy.bin"
            model_file.write_bytes(model_bytes)
            model_sha = hashlib.sha256(model_bytes).hexdigest()

            stub = tmp_path / "whisper-server"
            stub.write_text("#!/usr/bin/env bash\nprintf '%s\\n' \"$@\"\n")
            stub.chmod(stub.stat().st_mode | stat.S_IXUSR)

            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SPARKS_ASR_MODEL_DIR": str(tmp_path),
                "SPARKS_ASR_MODEL": model_file.name,
                "SPARKS_ASR_MODEL_SHA256": model_sha,
                "SPARKS_VAD_ENABLED": "false",
                "SPARKS_ASR_WHISPER_BIN": str(stub),
            }
            env.update(extra_env)
            return subprocess.run(
                ["bash", str(REPO_ROOT / "docker" / "asr-entrypoint.sh")],
                env=env,
                capture_output=True,
                text=True,
            )

    def test_ignores_kubernetes_service_link_port_and_uses_default(self):
        res = self._run_entrypoint({"SPARKS_ASR_PORT": "tcp://10.43.12.34:8081"})
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("Ignoring Kubernetes service-link SPARKS_ASR_PORT", res.stderr)
        args = res.stdout.splitlines()
        self.assertEqual(args[args.index("--port") + 1], "8081")

    def test_listen_port_overrides_service_link_port(self):
        res = self._run_entrypoint(
            {
                "SPARKS_ASR_PORT": "tcp://10.43.12.34:8081",
                "SPARKS_ASR_LISTEN_PORT": "9090",
            }
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        args = res.stdout.splitlines()
        self.assertEqual(args[args.index("--port") + 1], "9090")

    def test_numeric_legacy_sparks_asr_port_still_works(self):
        res = self._run_entrypoint({"SPARKS_ASR_PORT": "8085"})
        self.assertEqual(res.returncode, 0, res.stderr)
        args = res.stdout.splitlines()
        self.assertEqual(args[args.index("--port") + 1], "8085")

    def test_invalid_ports_fail_fast(self):
        for env in (
            {"SPARKS_ASR_LISTEN_PORT": "notaport"},
            {"SPARKS_ASR_LISTEN_PORT": "0"},
            {"SPARKS_ASR_LISTEN_PORT": "65536"},
            {"SPARKS_ASR_PORT": "http-alt"},
        ):
            res = self._run_entrypoint(env)
            self.assertNotEqual(res.returncode, 0, f"expected failure for {env}")
            self.assertIn("Invalid ASR listen port", res.stderr)


if __name__ == "__main__":
    unittest.main()
