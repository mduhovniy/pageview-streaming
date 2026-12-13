"""Exercise the shipped readiness script without a browser, AWS, Docker or live credentials."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import tempfile
from textwrap import dedent
import unittest

SCRIPT = Path(__file__).resolve().parents[3] / "scripts/demo/verify-run.sh"


class ReadinessTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        self.snapshot = {
            "status": "idle", "schema": 1, "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "jobs": [{"job": j, "state": "RUNNING"} for j in ("raw", "aggregation", "generator")],
            "probe": {"minute": (now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:00Z"),
                      "raw": 5, "live": 4},
            "counters": {"duplicates": 1, "late": 1, "invalid": 0, "lag": 10, "lag_unit": "ms"}}
        self.points = [{"Timestamp": (now - timedelta(seconds=n)).isoformat(), "Maximum": value}
                       for n, value in ((60, 12), (120, 6))]
        self.stub("aws", r'''
            case "$1 $2" in
              "kinesis describe-stream-summary")
                echo '{"StreamDescriptionSummary":{"StreamStatus":"ACTIVE","OpenShardCount":1,"StreamModeDetails":{"StreamMode":"PROVISIONED"}}}' ;;
              "cloudwatch get-metric-statistics")
                echo "$*" >> "$TRACE"
                echo "$POINTS" ;;
              *) exit 2 ;;
            esac
        ''')
        self.stub("curl", r'''
            if [[ "$1" == -fsS ]]; then echo "$BODY"; exit 0; fi
            case "$*" in
              *"/metrics"|*"POST "*) echo 404 ;;
              *"?minute=1") echo 400 ;;
              *) echo 200 ;;
            esac
        ''')

    def stub(self, name, script):
        path = self.work / name
        path.write_text("#!/usr/bin/env bash\nset -euo pipefail\n" + dedent(script))
        path.chmod(0o700)

    def check(self, success):
        trace = self.work / "trace"
        env = dict(RUN_ID="abc12345abc12345", AWS_REGION="eu-west-1", VERIFY_TIMEOUT_SECONDS="0",
                   PATH=f"{self.work}:{os.environ['PATH']}", TRACE=str(trace), BODY=json.dumps(self.snapshot),
                   POINTS=json.dumps({"Datapoints": self.points}))
        result = subprocess.run(["bash", str(SCRIPT), "https://id.execute-api.eu-west-1.amazonaws.com/"],
                                env=env, text=True, capture_output=True, timeout=10)
        self.assertEqual(result.returncode == 0, success, result.stderr + result.stdout)
        if success:
            for app in ["gen", "raw", "agg"]:
                self.assertIn(f"pv-{env['RUN_ID']}-{app}", trace.read_text())

    def test_accepts_proven_startup_without_an_ordinary_minute(self):
        self.check(True)

    def test_an_unrelated_minute_cannot_pass_the_gate(self):
        del self.snapshot["probe"]
        self.snapshot.update(status="ok", latest_minute={"raw": 20, "live": 20})
        self.check(False)

    def test_requires_advancing_checkpoint_ids(self):
        self.points[0]["Maximum"] = self.points[1]["Maximum"]
        self.check(False)

    def test_rejects_public_identifiers(self):
        self.snapshot["event_id"] = "leaked"
        self.check(False)

    def test_rejects_old_snapshot(self):
        self.snapshot["generated_at"] = "2020-01-01T00:00:00Z"
        self.check(False)

    def test_requires_real_measurements(self):
        self.snapshot["counters"]["duplicates"] = None
        self.check(False)
