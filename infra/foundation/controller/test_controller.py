import hashlib
import io
import json
import unittest
from datetime import datetime, timedelta, timezone

from unittest.mock import Mock

import checks
import controller as c


class ClientError(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class NoSuchKey(Exception):
    pass


class FakeS3:
    class exceptions:
        pass

    def __init__(self):
        self.objects = {}
        self.etag = 0
        FakeS3.exceptions.NoSuchKey = NoSuchKey
        FakeS3.exceptions.ClientError = ClientError

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise NoSuchKey()
        body, etag = self.objects[Key]
        return {"Body": io.BytesIO(body), "ETag": etag}

    def put_object(self, Bucket, Key, Body, IfNoneMatch=None, IfMatch=None, **_):
        if IfNoneMatch == "*" and Key in self.objects:
            raise ClientError("PreconditionFailed")
        if IfMatch is not None and (Key not in self.objects or self.objects[Key][1] != IfMatch):
            raise ClientError("PreconditionFailed")
        self.etag += 1
        self.objects[Key] = (Body, f'"{self.etag}"')
        return {}

    def delete_object(self, Bucket, Key, IfMatch=None):
        if IfMatch is not None and self.objects.get(Key, (None, None))[1] != IfMatch:
            raise ClientError("PreconditionFailed")
        self.objects.pop(Key, None)


class NotFound(Exception):
    pass


class FakeScheduler:
    class exceptions:
        ResourceNotFoundException = NotFound

    def __init__(self, fail_update=False):
        self.schedules = {}
        self.fail_update = fail_update

    def create_schedule(self, **kw):
        if kw["Name"] in self.schedules:
            raise ValueError("exists")
        self.schedules[kw["Name"]] = kw

    def update_schedule(self, **kw):
        if self.fail_update:
            raise RuntimeError("throttled")
        self.schedules[kw["Name"]] = kw

    def delete_schedule(self, Name, GroupName):
        if Name not in self.schedules:
            raise NotFound()
        del self.schedules[Name]


BUNDLE = b"reviewed bundle"
DIGEST = hashlib.sha256(BUNDLE).hexdigest()
ENV = {"APPROVED_DIGEST": DIGEST, "CREDITS_VALID_UNTIL": "2027-01-01T00:00:00Z",
       "ALARM_TOPIC_ARN": "arn:aws:sns:eu-west-1:111122223333:pageview-demo-alarms","ARTIFACT_BUCKET": "pv-foundation-artifacts", "EXPECTED_ACCOUNT_ID": "111122223333",
       "DEMO_REGION": "eu-west-1", "SCHEDULE_GROUP": "pageview-demo",
       "GUARD_ROLE_ARN": "arn:aws:iam::111122223333:role/pageview-demo-guard",
       "STATE_MACHINE_ARN": "arn:aws:states:eu-west-1:111122223333:stateMachine:pageview-demo-run"}
T0 = datetime(2026, 12, 12, 14, 0, 0, tzinfo=timezone.utc)


class Clock:
    def __init__(self, t):
        self.t = t

    def __call__(self):
        return self.t


class ValidateTest(unittest.TestCase):
    def test_defaults(self):
        v = c.validate({"release_digest": DIGEST})
        self.assertEqual(v["tps"], 1)
        self.assertEqual(v["late_percent"], 0.1)
        self.assertEqual(v["destroy_after_minutes"], 30)
        self.assertFalse(v["teardown"])

    def test_window_bounds(self):
        for bad in ("0", "61", "1.5", "-1", "30m", ""):
            with self.subTest(bad=bad), self.assertRaises(c.Rejected):
                c.validate({"release_digest": DIGEST, "destroy_after_minutes": bad})
        self.assertEqual(c.validate({"release_digest": DIGEST, "destroy_after_minutes": "60"})["destroy_after_minutes"], 60)

    def test_teardown_ignores_the_window(self):
        v = c.validate({"release_digest": DIGEST, "teardown": "true", "destroy_after_minutes": "999"})
        self.assertEqual(v["destroy_after_minutes"], 0)

    def test_numbers_are_finite_and_bounded(self):
        for key, bad in (("tps", "0"), ("tps", "51"), ("tps", "1e3"), ("late_percent", "nan"),
                         ("late_percent", "100.5"), ("late_percent", "0.0001"), ("duplicate_percent", "inf"),
                         ("late_delay_minutes", "0"), ("grace_seconds", "3601"), ("teardown", "yes")):
            with self.subTest(key=key, bad=bad), self.assertRaises(c.Rejected):
                c.validate({"release_digest": DIGEST, key: bad})

    def test_unknown_inputs_and_bad_digest_are_rejected(self):
        with self.assertRaises(c.Rejected):
            c.validate({"release_digest": DIGEST, "buildspec": "rm -rf"})
        with self.assertRaises(c.Rejected):
            c.validate({"release_digest": "abc"})

    def test_pending_delayed_visits_are_bounded(self):
        with self.assertRaises(c.Rejected):
            c.validate({"release_digest": DIGEST, "tps": "50", "late_percent": "100", "late_delay_minutes": "30"})
        c.validate({"release_digest": DIGEST, "tps": "50", "late_percent": "100", "late_delay_minutes": "6"})


class ControllerTest(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        self.sched = FakeScheduler()
        self.clock = Clock(T0)
        self.s3.put_object(Bucket=ENV["ARTIFACT_BUCKET"], Key=f"release/{DIGEST}/bundle.tgz", Body=BUNDLE)
        self.aws = Mock()
        self.aws.get_account_plan_state.return_value = {
            "accountId": ENV["EXPECTED_ACCOUNT_ID"], "accountPlanType": "PAID", "accountPlanStatus": "ACTIVE",
            "accountPlanRemainingCredits": {"unit": "USD", "amount": 100}}
        self.aws.describe_budget.return_value = {"Budget": {
            "BudgetName": checks.BUDGET, "BudgetType": "COST", "TimeUnit": "CUSTOM",
            "BudgetLimit": {"Unit": "USD", "Amount": "90"},
            "TimePeriod": {"Start": T0 - timedelta(days=1), "End": T0 + timedelta(days=5)},
            "LastUpdatedTime": T0 - timedelta(days=2),
            "CostTypes": {"IncludeCredit": False, "IncludeRefund": False},
            "CalculatedSpend": {"ActualSpend": {"Amount": "3.1", "Unit": "USD"}}}}
        self.aws.describe_notifications_for_budget.return_value = {"Notifications": [
            {"NotificationType": "ACTUAL", "ThresholdType": "ABSOLUTE_VALUE",
             "ComparisonOperator": "GREATER_THAN", "Threshold": 90}]}
        self.client = lambda *args, **kw: self.aws
        self.ctl = c.Controller(self.s3, self.sched, ENV, self.clock, client=self.client)

    def mark_ready(self, run):
        self.ctl._put(f"runs/{run}/dashboard.json",
                      {"dashboard_url": "https://abc123.execute-api.eu-west-1.amazonaws.com/"})

    def test_full_cycle(self):
        a = self.ctl.admit({"release_digest": DIGEST, "destroy_after_minutes": "30"}, "exec-1")
        self.assertTrue(a["admitted"])
        run = a["run_id"]
        self.assertRegex(run, c.RUN_ID)
        self.assertEqual(a["failsafe_at"], "2026-12-12T15:15:00Z")  # 40 rollout + 30 live + 5 slack
        tfvars = json.loads(self.s3.objects[f"runs/{run}/run.tfvars.json"][0])
        self.assertEqual(tfvars["region"], "eu-west-1")
        self.assertEqual(tfvars["release_digest"], DIGEST)

        self.ctl.arm(run, a["failsafe_at"])
        s = self.sched.schedules[f"cleanup-{run}"]
        self.assertEqual(s["ScheduleExpression"], "at(2026-12-12T15:15:00)")
        self.assertIn(run, s["Target"]["Input"])

        self.clock.t = T0 + timedelta(minutes=10)
        self.mark_ready(run)
        self.assertEqual(s["Target"]["Arn"], ENV["STATE_MACHINE_ARN"])
        self.assertEqual(json.loads(s["Target"]["Input"]), {"operation": "cleanup", "run_id": run})
        self.assertEqual(self.s3.objects[f"runs/{run}/bundle.tgz"][0], BUNDLE)
        r = self.ctl.ready(run, False, 30)
        self.assertEqual(r["destroy_at"], "2026-12-12T14:40:00Z")
        self.assertEqual(self.sched.schedules[f"cleanup-{run}"]["ScheduleExpression"], "at(2026-12-12T14:45:00)")

        receipt = self.ctl.release(run, "destroyed")
        self.assertEqual(receipt["outcome"], "destroyed")
        self.assertNotIn(c.LEASE_KEY, self.s3.objects)
        self.assertNotIn(f"cleanup-{run}", self.sched.schedules)

    def test_teardown_cleans_up_at_readiness(self):
        a = self.ctl.admit({"release_digest": DIGEST, "teardown": "true"}, "exec-1")
        self.assertEqual(a["failsafe_at"], "2026-12-12T14:45:00Z")
        self.ctl.arm(a["run_id"], a["failsafe_at"])
        self.clock.t = T0 + timedelta(minutes=10)
        self.mark_ready(a["run_id"])
        self.assertEqual(self.ctl.ready(a["run_id"], True, 0)["destroy_at"], "2026-12-12T14:10:00Z")

    def test_one_active_run_per_account(self):
        first = self.ctl.admit({"release_digest": DIGEST}, "exec-1")
        second = self.ctl.admit({"release_digest": DIGEST}, "exec-2")
        self.assertFalse(second["admitted"])
        self.assertEqual(second["run_id"], first["run_id"])

    def test_expired_lease_requires_verified_cleanup(self):
        first = self.ctl.admit({"release_digest": DIGEST, "destroy_after_minutes": "1"}, "exec-1")
        self.clock.t = T0 + timedelta(hours=3)
        with self.assertRaises(c.Rejected):
            self.ctl.admit({"release_digest": DIGEST}, "exec-2")
        self.assertEqual(self.ctl._get(c.LEASE_KEY)[0]["run_id"], first["run_id"])

    def test_admission_blocks_free_plan_unknown_budget_and_low_credits(self):
        plan = self.aws.get_account_plan_state.return_value
        budget = self.aws.describe_budget.return_value["Budget"]
        for target, key, value in [
            (plan, "accountPlanType", "FREE"), (plan, "accountId", "111111111111"),
            (plan, "accountPlanRemainingCredits", {"unit": "USD", "amount": 1}),
            (plan, "accountPlanExpirationDate", T0 + timedelta(hours=2)),
            (budget, "CostTypes", {"IncludeCredit": True}), (budget, "CalculatedSpend", {}),
            (budget, "CalculatedSpend", {"ActualSpend": {"Amount": "86", "Unit": "USD"}}),
            (self.aws.describe_notifications_for_budget.return_value, "Notifications", [])]:
            original = target.copy()
            with self.subTest(key=key), self.assertRaises(checks.Blocked):
                target[key] = value
                self.ctl.admit({"release_digest": DIGEST}, "blocked")
            target.clear()
            target.update(original)
            self.assertNotIn(c.LEASE_KEY, self.s3.objects)

    def test_unapproved_or_corrupt_release_is_rejected(self):
        with self.assertRaises(c.Rejected):
            self.ctl.admit({"release_digest": "b" * 64}, "unknown")
        self.s3.objects[f"release/{DIGEST}/bundle.tgz"] = (b"changed", "etag")
        with self.assertRaises(c.Rejected):
            self.ctl.admit({"release_digest": DIGEST}, "corrupt")
        self.assertNotIn(c.LEASE_KEY, self.s3.objects)

    def test_cleanup_has_one_owner_even_when_budget_check_fails(self):
        run = self.ctl.admit({"release_digest": DIGEST}, "start")["run_id"]
        self.aws.get_account_plan_state.side_effect = PermissionError()
        with self.assertRaises(c.Rejected):
            self.ctl.cleanup(run, "manual")
        self.mark_ready(run)
        self.ctl.ready(run, False, 10)
        self.assertTrue(self.ctl.cleanup(run, "manual")["claimed"])
        self.aws.describe_execution.return_value = {"status": "RUNNING"}
        self.assertFalse(self.ctl.cleanup(run, "guard")["claimed"])
        self.aws.describe_execution.return_value = {"status": "FAILED"}
        self.assertTrue(self.ctl.cleanup(run, "guard")["claimed"])
        self.ctl.release(run, "destroyed")
        self.assertFalse(self.ctl.cleanup(run, "start")["claimed"])

    def test_inventory_fails_closed(self):
        run = self.ctl.admit({"release_digest": DIGEST}, "start")["run_id"]
        self.aws.get_paginator.return_value.paginate.return_value = [{}]
        self.aws.describe_log_groups.return_value = {}
        error = ClientError("NotFound")
        error.response["ResponseMetadata"] = {"HTTPStatusCode": 404}
        self.aws.head_bucket.side_effect = error
        self.assertTrue(self.ctl.verify(run)["verified"])
        for item in [{"ApplicationSummaries": [{"ApplicationName": f"pv-{run}-gen"}]},
                     {"SnapshotInfoList": [{"SourceApplicationName": f"pv-{run}-raw"}]},
                     {"ResourceTagMappingList": [{}]}, {"Functions": [{"FunctionName": f"pv-{run}-monitor"}]}]:
            self.aws.get_paginator.return_value.paginate.return_value = [{}, item]
            with self.assertRaises(checks.Blocked):
                self.ctl.verify(run)
        self.aws.head_bucket.side_effect = PermissionError()
        with self.assertRaises(PermissionError):
            self.ctl.verify(run)
        self.assertIn(c.LEASE_KEY, self.s3.objects)

    def test_failed_reschedule_cleans_up_now(self):
        ctl = c.Controller(self.s3, FakeScheduler(fail_update=True), ENV, self.clock, client=self.client)
        a = ctl.admit({"release_digest": DIGEST}, "exec-1")
        ctl.arm(a["run_id"], a["failsafe_at"])
        self.clock.t = T0 + timedelta(minutes=12)
        with self.assertRaises(c.Rejected):
            ctl.ready(a["run_id"], False, 30)

    def test_actions_need_the_active_run(self):
        self.ctl.admit({"release_digest": DIGEST}, "exec-1")
        with self.assertRaises(c.Rejected):
            self.ctl.ready("deadbeef00", False, 30)
        with self.assertRaises(c.Rejected):
            self.ctl.cleanup("deadbeef00", "manual")
        with self.assertRaises(c.Rejected):
            self.ctl.cleanup("../../x", "manual")

    def test_release_of_another_run_keeps_the_lease(self):
        a = self.ctl.admit({"release_digest": DIGEST}, "exec-1")
        with self.assertRaises(c.Rejected):
            self.ctl.release("deadbeef00", "stale")
        self.assertIn(c.LEASE_KEY, self.s3.objects)
        self.assertEqual(json.loads(self.s3.objects[c.LEASE_KEY][0])["run_id"], a["run_id"])

    def test_only_ireland(self):
        with self.assertRaises(c.Rejected):
            c.Controller(self.s3, self.sched, dict(ENV, DEMO_REGION="eu-west-2"), self.clock, client=self.client)

    def test_handler_rejects_unknown_actions(self):
        with self.assertRaises(c.Rejected):
            c.handler({"action": "apply"}, controller=self.ctl)


if __name__ == "__main__":
    unittest.main()
