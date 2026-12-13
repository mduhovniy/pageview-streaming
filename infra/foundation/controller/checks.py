"""Fail-closed checks for new runs and independent verification after Terraform destroy."""

from datetime import timedelta
from decimal import Decimal

BUDGET = "pageview-trial-90"
# The 2-hour estimate is about $2. Leave room for retries and delayed billing.
RESERVE = Decimal("5")
MIN_CREDITS = Decimal("10")


class Blocked(RuntimeError):
    """Operator action required. Never include account data in the reason."""


def check_spending(plan, budget, notifications, account, now, verified_until):
    if (plan.get("accountId") != account or plan.get("accountPlanType") != "PAID"
            or plan.get("accountPlanStatus") != "ACTIVE"):
        raise Blocked("Managed Flink requires the approved, active Paid account")
    credit = plan.get("accountPlanRemainingCredits", {})
    if credit.get("unit") != "USD" or Decimal(str(credit.get("amount", 0))) < MIN_CREDITS:
        raise Blocked("Insufficient or unavailable credits")
    if min(verified_until, plan.get("accountPlanExpirationDate") or verified_until) <= now + timedelta(hours=3):
        raise Blocked("Verify credit eligibility and expiry before starting another run")
    limit = budget.get("BudgetLimit", {})
    costs = budget.get("CostTypes", {})
    dates = budget.get("TimePeriod", {})
    if (budget.get("BudgetName") != BUDGET or budget.get("BudgetType") != "COST"
            or budget.get("TimeUnit") != "CUSTOM" or limit.get("Unit") != "USD"
            or Decimal(limit.get("Amount", "0")) != 90 or costs.get("IncludeCredit") is not False
            or costs.get("IncludeRefund") is not False or budget.get("CostFilters")
            or budget.get("FilterExpression") or budget.get("BillingViewArn")
            or not dates["Start"] <= now < dates["End"] - timedelta(hours=3)):
        raise Blocked("Expected the active account-wide $90 pre-credit budget")
    spend = budget.get("CalculatedSpend", {}).get("ActualSpend", {})
    # LastUpdatedTime dates budget configuration edits, not the spend sample. Billing can lag.
    if (spend.get("Unit") != "USD" or Decimal(spend.get("Amount", "90")) + RESERVE >= 90):
        raise Blocked("Spending unavailable or too close to the budget")
    if not any(n.get("NotificationType") == "ACTUAL" and n.get("ThresholdType") == "ABSOLUTE_VALUE"
               and n.get("ComparisonOperator") == "GREATER_THAN" and n.get("Threshold") == 90
               for n in notifications):
        raise Blocked("Budget alert missing")


def admission(client, account, now, verified_until):
    # These two billing APIs use the US East endpoint. The demo stays in Ireland.
    plan = client("freetier", region_name="us-east-1").get_account_plan_state()
    budgets = client("budgets", region_name="us-east-1")
    args = {"AccountId": account, "BudgetName": BUDGET}
    budget = budgets.describe_budget(**args)["Budget"]
    alerts = budgets.describe_notifications_for_budget(**args)["Notifications"]
    check_spending(plan, budget, alerts, account, now, verified_until)


def inventory(client, run_id, account):
    """Verify by AWS service as well as by tag. Treat a permission or pagination failure as unknown."""
    prefix = f"pv-{run_id}-"
    found = set()

    def scan(service, api, field, name, **kwargs):
        pages = client(service).get_paginator(api).paginate(**kwargs)
        if any((item if not name else (item.get(name) or "")).startswith(prefix)
               for page in pages for item in page.get(field, [])):
            found.add(service)

    scan("kinesisanalyticsv2", "list_applications", "ApplicationSummaries", "ApplicationName")
    scan("kinesisanalyticsv2", "list_snapshots", "SnapshotInfoList", "SourceApplicationName")
    scan("kinesis", "list_streams", "StreamNames", None)
    scan("lambda", "list_functions", "Functions", "FunctionName")
    scan("iam", "list_roles", "Roles", "RoleName")
    scan("apigatewayv2", "get_apis", "Items", "Name")
    scan("scheduler", "list_schedules", "Schedules", "Name", NamePrefix=prefix)
    scan("cloudwatch", "describe_alarms", "MetricAlarms", "AlarmName", AlarmNamePrefix=prefix)
    for group in (f"/pageview/pv-{run_id}/", f"/aws/lambda/{prefix}"):
        if client("logs").describe_log_groups(logGroupNamePrefix=group, limit=1).get("logGroups"):
            found.add("logs")
    bucket = f"{prefix}{account}-eu-west-1"
    try:
        client("s3").head_bucket(Bucket=bucket, ExpectedBucketOwner=account)
    except Exception as e:
        if getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode") != 404:
            raise
    else:
        found.add("s3")
    tags = [{"Key": "Project", "Values": ["pageview-streaming"]}, {"Key": "RunId", "Values": [run_id]}]
    pages = client("resourcegroupstaggingapi").get_paginator("get_resources").paginate(TagFilters=tags)
    if any(page.get("ResourceTagMappingList") for page in pages):
        found.add("tagged resources")
    if found:
        raise Blocked("Remaining services: " + ", ".join(sorted(found)))
