"""Run the actual CodeBuild command block with local stand-ins. No AWS or Docker required."""

import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
from textwrap import dedent
import unittest

ROOT = Path(__file__).resolve().parents[1]
RUN = "acdb1234acdb1234"
JARS = ["pageview-generator-stream.jar", "pageview-raw-stream.jar",
        "pageview-postcode-agg-stream.jar", "pageview-monitoring-lambda.jar"]


class WorkerTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.files = self.work / "store"
        self.run = self.files / "runs" / RUN
        self.run.mkdir(parents=True)
        bundle = self.run / "bundle.tgz"
        with tarfile.open(bundle, mode="w:gz") as archive:
            files = {"infra/demo/main.tf": b"# Demo",
                     "scripts/demo/verify-run.sh": b'#!/bin/bash\necho verify >> "$TRACE"\n',
                     "SHA256SUMS": "".join(f"{hashlib.sha256(j.encode()).hexdigest()}  {j}\n" for j in JARS).encode()}
            for key, body in files.items():
                entry = tarfile.TarInfo(key)
                entry.size, entry.mode = len(body), 0o755
                archive.addfile(entry, io.BytesIO(body))
        digest = hashlib.sha256(bundle.read_bytes()).hexdigest()
        self.inputs = dict(run_id=RUN, release_digest=digest, expected_account_id="111122223333",
                           artifact_bucket="test", region="eu-west-1")
        self.release = self.files / "release" / digest
        self.release.mkdir(parents=True)
        self.executable("aws", r'''
            if [[ "$1 $2" == "sts assume-role" ]]; then
              [[ "$*" == *"Key=RunId,Value=$RUN_ID"* ]]
              printf 'id\tsecret\ttoken\n'
              exit 0
            fi
            if [[ "$1 $2" == "s3api get-object" ]]; then
              [[ "$5" == "--expected-bucket-owner" && "$6" == "$EXPECTED_ACCOUNT_ID" ]]
              cp "$STORE/$8" "${!#}"
              echo test-version
              exit 0
            fi
            [[ "$1 $2 $3" == "s3 cp --only-show-errors" && "$AWS_SESSION_TOKEN" == token ]]
            if [[ "$4" == "-" ]]; then cat > "$STORE/${5#s3://test/}"
            else cp "$STORE/${4#s3://test/}" "$5"; fi
        ''')
        self.executable("terraform", r'''
            test "$PWD" = "$CODEBUILD_SRC_DIR/release/infra/demo"
            [[ -f main.tf ]]
            echo "$1" >> "$TRACE"
            case "$1" in
              init) [[ "$*" == *"key=demo/$RUN_ID/terraform.tfstate"* && "$*" == *"use_lockfile=true"* ]] ;;
              destroy|apply) [[ "$*" == *"-var-file=$CODEBUILD_SRC_DIR/run.tfvars.json"* ]] ;;
              state) printf %s "$LEFT" ;;
              output) echo https://abc123.execute-api.eu-west-1.amazonaws.com/ ;;
              *) exit 1 ;;
            esac
        ''')

    def executable(self, name, script):
        path = self.work / name
        path.write_text("#!/usr/bin/env bash\nset -euo pipefail\n" + dedent(script))
        path.chmod(0o700)

    def worker(self, action, left=""):
        # Keep one literal build block so the test also exercises working directory changes.
        text = (ROOT / "buildspec.yml").read_text()
        block = dedent(text.split("  build:\n    commands:\n      - |\n", 1)[1])
        self.assertTrue(block.startswith("set -euo pipefail"))
        (self.run / "run.tfvars.json").write_text(json.dumps(self.inputs))
        trace = self.work / "trace"
        env = {"RUN_ID": RUN, "EXPECTED_ACCOUNT_ID": "111122223333", "ARTIFACT_BUCKET": "test",
               "STATE_BUCKET": "state", "RUN_ROLE": "test-role", "ACTION": action,
               "CODEBUILD_SRC_DIR": str(self.work), "TRACE": str(trace), "STORE": str(self.files),
               "PATH": f"{self.work}:{os.environ['PATH']}", "LEFT": left}
        proc = subprocess.run(["bash", "-c", block], env=env, cwd=self.work, capture_output=True, text=True)
        return proc, trace.read_text().splitlines() if trace.exists() else []

    def test_apply_verifies_and_returns_dashboard(self):
        for jar in JARS:
            (self.release / jar).write_text(jar)
        proc, trace = self.worker("apply")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(trace, ["init", "apply", "output", "verify"])
        pins = json.loads((self.work / "run.tfvars.json").read_text())["artifact_versions"]
        self.assertEqual(pins, dict.fromkeys(JARS, "test-version"))
        self.assertIn("dashboard_url", json.loads((self.run / "dashboard.json").read_text()))

    def test_destroy_needs_no_application_artifacts(self):
        self.release.rmdir()
        proc, trace = self.worker("destroy")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(trace, ["init", "destroy", "state"])

    def test_destroy_rejects_residual_state(self):
        proc, trace = self.worker("destroy", "aws_lambda_function.monitor")
        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(trace[-1], "state")

    def test_apply_rejects_changed_or_missing_jars(self):
        for jar in JARS:
            (self.release / jar).write_text("changed")
        proc, trace = self.worker("apply")
        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(trace, [])

    def test_wrong_account_is_rejected_before_terraform(self):
        self.inputs["expected_account_id"] = "999999999999"
        proc, trace = self.worker("destroy")
        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(trace, [])

    def test_failure_and_guard_paths(self):
        states = json.loads((ROOT / "statemachine.asl.json").read_text())["States"]
        for name in ("Apply", "Ready"):
            self.assertEqual(states[name]["Catch"][0]["Next"], "ClaimCleanup")
            self.assertEqual(states[name]["Catch"][0]["ResultPath"], "$.rollout_error")
        for name in ("CheckCleanup", "LiveWindow"):
            self.assertEqual(states[name]["Next"], "ClaimCleanup")
        self.assertEqual(states["Destroy"]["Next"], "VerifyInventory")
        self.assertEqual(states["VerifyInventory"]["Catch"][0]["Next"], "CleanupFailed")
        self.assertEqual(states["ReleaseFailedRun"]["Next"], "RolloutFailed")
        self.assertEqual(states["RolloutFailed"]["Type"], "Fail")
        for state in states.values():
            for edge in [state, *state.get("Choices", []), *state.get("Catch", [])]:
                for key in ("Default", "Next"):
                    if key in edge:
                        self.assertIn(edge[key], states)
