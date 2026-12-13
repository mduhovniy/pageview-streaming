"""Run controller for the Ireland demo.

Called by the Step Functions state machine only. Re-validates every input inside AWS, serializes runs with one
S3 lease (conditional writes), records each run's inputs privately and arms the independent cleanup schedule
before any billable resource exists.

Actions:
  admit    validate the request, take the lease (or return the active run), write runs/<id>/run.tfvars.json
  arm      create the one-time backup cleanup schedule at the failsafe deadline
  ready    record ready_at, compute destroy_at and bring the backup schedule forward
  cleanup  check that an early-cleanup request names the active run
  release  write the receipt and release the lease (only the lease of this run)
"""

import json
import os
import re
import hashlib

import checks
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

LEASE_KEY = "lease/active.json"
ROLLOUT_MINUTES = 40
MAX_LIVE_MINUTES = 60
GUARD_SLACK_MINUTES = 5
MAX_PENDING_DELAYED = 20_000
RUN_ID = re.compile(r"^[a-z0-9]{8,16}$")
DIGEST = re.compile(r"^[0-9a-f]{64}$")


class Rejected(Exception):
    """A request that must not create anything."""


def _now():
    return datetime.now(timezone.utc).replace(microsecond=0)


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def _whole(raw, name, low, high):
    s = str(raw).strip()
    if not re.fullmatch(r"[0-9]{1,4}", s):
        raise Rejected(f"{name} must be a whole number")
    v = int(s)
    if not low <= v <= high:
        raise Rejected(f"{name} must be from {low} to {high}")
    return v


def _percent(raw, name):
    s = str(raw).strip()
    if not re.fullmatch(r"[0-9]{1,3}(\.[0-9]{1,3})?", s):
        raise Rejected(f"{name} must be a percentage with at most three decimals")
    try:
        v = Decimal(s)
    except InvalidOperation as e:
        raise Rejected(f"{name} is not a number") from e
    if not Decimal(0) <= v <= Decimal(100):
        raise Rejected(f"{name} must be from 0 to 100")
    return float(v)


def _bool(raw, name):
    s = str(raw).strip().lower()
    if s not in ("true", "false"):
        raise Rejected(f"{name} must be true or false")
    return s == "true"


def validate(request):
    """Normalizes workflow inputs. Unknown keys are rejected so nothing extra can reach Terraform."""
    allowed = {"teardown", "tps", "late_percent", "late_delay_minutes", "duplicate_percent", "grace_seconds",
               "destroy_after_minutes", "release_digest"}
    extra = set(request) - allowed
    if extra:
        raise Rejected("unexpected inputs: " + ", ".join(sorted(extra)))
    teardown = _bool(request.get("teardown", "false"), "teardown")
    tps = _whole(request.get("tps", "1"), "tps", 1, 50)
    late = _percent(request.get("late_percent", "0.1"), "late_percent")
    delay = _whole(request.get("late_delay_minutes", "2"), "late_delay_minutes", 1, 30)
    dup = _percent(request.get("duplicate_percent", "0.1"), "duplicate_percent")
    grace = _whole(request.get("grace_seconds", "5"), "grace_seconds", 0, 3600)
    # With teardown the live window is ignored entirely, as documented.
    minutes = 0 if teardown else _whole(request.get("destroy_after_minutes", "30"), "destroy_after_minutes", 1,
                                        MAX_LIVE_MINUTES)
    digest = str(request.get("release_digest", ""))
    if not DIGEST.fullmatch(digest):
        raise Rejected("release_digest must be a SHA-256 hex digest")
    # Same bound as the generator job: delayed visits held in state at once, duplicates included.
    pending = tps * (late / 100.0) * (1 + dup / 100.0) * delay * 60
    if pending > MAX_PENDING_DELAYED:
        raise Rejected(f"about {int(pending)} delayed visits would be pending; the limit is {MAX_PENDING_DELAYED}")
    return {"teardown": teardown, "tps": tps, "late_percent": late, "late_delay_minutes": delay,
            "duplicate_percent": dup, "grace_seconds": grace, "destroy_after_minutes": minutes,
            "release_digest": digest}


class Controller:
    def __init__(self, s3, scheduler, env, clock=_now, *, client):
        self.s3 = s3
        self.scheduler = scheduler
        self.bucket = env["ARTIFACT_BUCKET"]
        self.account = env["EXPECTED_ACCOUNT_ID"]
        self.region = env["DEMO_REGION"]
        self.group = env["SCHEDULE_GROUP"]
        self.guard_role = env["GUARD_ROLE_ARN"]
        self.machine = env["STATE_MACHINE_ARN"]
        self.client = client
        self.env = env
        self.clock = clock
        if self.region != "eu-west-1":
            raise Rejected("the controller only runs demos in eu-west-1")

    # ------------------------------------------------------------ S3 helpers
    def _get(self, key):
        try:
            r = self.s3.get_object(Bucket=self.bucket, Key=key)
        except self.s3.exceptions.NoSuchKey:
            return None, None
        return json.loads(r["Body"].read()), r["ETag"]

    def _put(self, key, body, if_none_match=False, if_match=None):
        args = {"Bucket": self.bucket, "Key": key, "Body": json.dumps(body, sort_keys=True).encode(),
                "ContentType": "application/json", "ServerSideEncryption": "AES256"}
        if if_none_match:
            args["IfNoneMatch"] = "*"
        if if_match:
            args["IfMatch"] = if_match
        return self.s3.put_object(**args)

    # ------------------------------------------------------------ actions
    def admit(self, request, execution):
        inputs = validate(request)
        now = self.clock()
        lease, _ = self._get(LEASE_KEY)
        if lease is not None:
            # Expiry flags a stuck run. Time alone cannot establish that AWS resources disappeared.
            if parse_iso(lease["expires_at"]) <= now:
                raise Rejected("Previous run needs cleanup verification")
            return {"admitted": False, "run_id": lease["run_id"], "reason": "a run is already active"}
        if self.env.get("APPROVED_DIGEST") != inputs["release_digest"]:
            raise Rejected("Release has not been approved for this account")
        checks.admission(self.client, self.account, now, parse_iso(self.env["CREDITS_VALID_UNTIL"]))
        run_id = hashlib.sha256(execution.encode()).hexdigest()[:16]
        digest = inputs["release_digest"]
        obj = self.s3.get_object(Bucket=self.bucket, Key=f"release/{digest}/bundle.tgz")
        bundle = obj["Body"].read(4 * 1024 * 1024)
        if len(bundle) >= 4 * 1024 * 1024 or hashlib.sha256(bundle).hexdigest() != digest:
            raise Rejected("Release manifest digest mismatch")
        # Keep the exact Terraform configuration available even if the release is retired.
        self.s3.put_object(Bucket=self.bucket, Key=f"runs/{run_id}/bundle.tgz", Body=bundle,
                           IfNoneMatch="*", ServerSideEncryption="AES256")
        live = inputs["destroy_after_minutes"]
        failsafe = now + timedelta(minutes=ROLLOUT_MINUTES + live + GUARD_SLACK_MINUTES)
        new_lease = {"run_id": run_id, "execution": execution, "created_at": iso(now), "expires_at": iso(
            failsafe + timedelta(minutes=60))}
        try:
            self._put(LEASE_KEY, new_lease, if_none_match=True)
        except self.s3.exceptions.ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("PreconditionFailed", "ConditionalRequestConflict"):
                current, _ = self._get(LEASE_KEY)
                return {"admitted": False, "run_id": current["run_id"] if current else "",
                        "reason": "another request took the lease"}
            raise
        tfvars = {"run_id": run_id, "region": self.region, "expected_account_id": self.account,
                  "artifact_bucket": self.bucket,
                  "tps": inputs["tps"], "late_percent": inputs["late_percent"],
                  "late_delay_minutes": inputs["late_delay_minutes"],
                  "duplicate_percent": inputs["duplicate_percent"], "grace_seconds": inputs["grace_seconds"],
                  "destroy_after_minutes": max(live, 1), "teardown": inputs["teardown"],
                  "release_digest": inputs["release_digest"], "alarm_topic_arn": self.env["ALARM_TOPIC_ARN"]}
        try:
            self._put(f"runs/{run_id}/run.tfvars.json", tfvars, if_none_match=True)
        except Exception:
            self.release(run_id, "aborted")
            raise
        return {"admitted": True, "run_id": run_id, "teardown": inputs["teardown"], "live_minutes": live,
                "failsafe_at": iso(failsafe), "release_digest": inputs["release_digest"]}

    def _schedule_args(self, run_id, at):
        return {
            "Name": f"cleanup-{run_id}",
            "GroupName": self.group,
            "ScheduleExpression": f"at({at.strftime('%Y-%m-%dT%H:%M:%S')})",
            "ScheduleExpressionTimezone": "UTC",
            "FlexibleTimeWindow": {"Mode": "OFF"},
            "ActionAfterCompletion": "NONE",
            "Target": {
                "Arn": self.machine,
                "RoleArn": self.guard_role,
                "Input": json.dumps({"operation": "cleanup", "run_id": run_id}),
                "RetryPolicy": {"MaximumRetryAttempts": 3, "MaximumEventAgeInSeconds": 3600},
            },
        }

    def arm(self, run_id, failsafe_at):
        self._check_run(run_id)
        # If this fails the state machine aborts before any billable resource is created.
        self.scheduler.create_schedule(**self._schedule_args(run_id, parse_iso(failsafe_at)))
        return {"armed_at": failsafe_at}

    def ready(self, run_id, teardown, live_minutes):
        self._check_run(run_id)
        ready_at = self.clock()
        destroy_at = ready_at if teardown else ready_at + timedelta(minutes=int(live_minutes))
        guard_at = destroy_at + timedelta(minutes=GUARD_SLACK_MINUTES)
        try:
            self.scheduler.update_schedule(**self._schedule_args(run_id, guard_at))
        except Exception:
            # Rescheduling failed: clean up immediately instead of waiting.
            raise Rejected("Unable to update the cleanup schedule") from None
        record = {"run_id": run_id, "ready_at": iso(ready_at), "destroy_at": iso(destroy_at)}
        dashboard, _ = self._get(f"runs/{run_id}/dashboard.json")
        url = (dashboard or {}).get("dashboard_url", "")
        if not re.fullmatch(r"https://[a-z0-9]+\.execute-api\.eu-west-1\.amazonaws\.com/?", url):
            raise Rejected("Invalid or missing dashboard URL")
        record["dashboard_url"] = url
        self._put(f"runs/{run_id}/ready.json", record)
        return record

    def cleanup(self, run_id, execution):
        if not RUN_ID.fullmatch(str(run_id)):
            raise Rejected("run_id is malformed")
        lease, etag = self._get(LEASE_KEY)
        if not lease or lease["run_id"] != run_id:
            receipt, _ = self._get(f"runs/{run_id}/receipt.json")
            if receipt and receipt["outcome"] in ("destroyed", "rollout_failed"):
                return {"claimed": False, "run_id": run_id}
            raise Rejected("Run is not active")
        owner = lease.get("cleanup_execution")
        if owner and owner != execution:
            # Manual requests, the deadline and the independent guard converge here.
            status = self.client("stepfunctions").describe_execution(executionArn=owner)["status"]
            if status == "RUNNING":
                return {"claimed": False, "run_id": run_id}
        if execution.rsplit(":", 1)[-1] != lease["execution"] and not owner:
            ready, _ = self._get(f"runs/{run_id}/ready.json")
            if ready is None and self.clock() < parse_iso(lease["created_at"]) + timedelta(minutes=ROLLOUT_MINUTES):
                raise Rejected("Apply may still be running")
        lease["cleanup_execution"] = execution
        try:
            self._put(LEASE_KEY, lease, if_match=etag)
        except self.s3.exceptions.ClientError as exc:
            if exc.response["Error"]["Code"] in ("PreconditionFailed", "ConditionalRequestConflict"):
                return {"claimed": False, "run_id": run_id}
            raise
        return {"claimed": True, "run_id": run_id}

    def verify(self, run_id):
        self._check_run(run_id)
        checks.inventory(self.client, run_id, self.account)
        return {"verified": True}

    def release(self, run_id, outcome):
        lease, etag = self._get(LEASE_KEY)
        if not lease or lease["run_id"] != run_id:
            existing, _ = self._get(f"runs/{run_id}/receipt.json")
            if existing:
                return existing
            raise Rejected("Run is not active")
        receipt = {"run_id": run_id, "outcome": str(outcome)[:64], "finished_at": iso(self.clock())}
        self._put(f"runs/{run_id}/receipt.json", receipt)
        try:
            self.scheduler.delete_schedule(Name=f"cleanup-{run_id}", GroupName=self.group)
        except self.scheduler.exceptions.ResourceNotFoundException:
            pass
        self.s3.delete_object(Bucket=self.bucket, Key=LEASE_KEY, IfMatch=etag)
        return receipt

    def _check_run(self, run_id):
        lease, _ = self._get(LEASE_KEY)
        if lease is None or lease["run_id"] != run_id:
            raise Rejected("run is not the active run")


def handler(event, _context=None, controller=None):
    if controller is None:
        import boto3  # Lambda runtime dependency; not needed by the unit tests.

        controller = Controller(boto3.client("s3"), boto3.client("scheduler"), os.environ, client=boto3.client)
    c = controller
    action = event.get("action")
    if action == "admit":
        return c.admit(event.get("request") or {}, str(event.get("execution", ""))[:256])
    if action == "arm":
        return c.arm(event["run_id"], event["failsafe_at"])
    if action == "ready":
        return c.ready(event["run_id"], bool(event["teardown"]), int(event["live_minutes"]))
    if action == "cleanup":
        return c.cleanup(event["run_id"], event["execution"])
    if action == "verify":
        return c.verify(event["run_id"])
    if action == "release":
        return c.release(event["run_id"], event.get("outcome", "unknown"))
    raise Rejected("unknown action")
