import json, sys
from delivery_metrics import AGG, OP, by_job, delivery_rate, missed_cutoff

OUT = sys.argv[1]
DS = {"type": "prometheus", "uid": "prometheus"}
RAW = 'job_name="pageview_raw_stream"'

def ts(title, targets, x, y, w=12, h=8, unit="short", desc=""):
    return {"type": "timeseries", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "fieldConfig": {"defaults": {"unit": unit, "custom": {"lineWidth": 2, "fillOpacity": 8}}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
            "targets": [{"datasource": DS, "expr": e, "legendFormat": l, "refId": chr(65 + i)} for i, (e, l) in enumerate(targets)]}

def stat(title, expr, x, y, w=4, h=4, unit="short", desc="", thresholds=None, decimals=None, color_mode="value"):
    steps = thresholds or [{"color": "text", "value": None}]
    d = {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps}}
    if decimals is not None:
        d["decimals"] = decimals
    return {"type": "stat", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "fieldConfig": {"defaults": d, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": color_mode, "graphMode": "none", "textMode": "value", "justifyMode": "center"},
            "targets": [{"datasource": DS, "expr": expr, "refId": "A", "instant": True}]}

def row(title, y):
    return {"type": "row", "title": title, "collapsed": False, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}

def dash(uid, title, panels, desc):
    for i, p in enumerate(panels):
        p["id"] = i + 1
    return {"uid": uid, "title": title, "description": desc, "tags": ["pageview-streaming"], "timezone": "utc",
            "refresh": "5s", "schemaVersion": 41, "editable": False, "graphTooltip": 1,
            "time": {"from": "now-30m", "to": "now"}, "panels": panels, "templating": {"list": []}}

warn = lambda v: [{"color": "green", "value": None}, {"color": "orange", "value": v}]
bad = lambda v: [{"color": "green", "value": None}, {"color": "red", "value": v}]

gen = [
    row("Intended", 0),
    stat("Requested rate", "generator_requested_rate", 0, 1, unit="reqps", decimals=2),
    stat("Unique visits created", "generator_visits_unique_total", 4, 1),
    stat("Duplicates injected", "generator_duplicates_injected_total", 8, 1, desc="Intentional resends: same event_id, identical bytes."),
    stat("Delays injected", "generator_delays_injected_total", 12, 1, desc="Visits sent later than their event time on purpose."),
    stat("Paused", "generator_paused", 16, 1, thresholds=warn(1)),
    stat("Bounded run completed", "generator_completed", 20, 1, desc="1 after a bounded run finished. A finished generator is healthy."),
    row("Observed", 5),
    stat("Sends acknowledged", "generator_sends_acked_total", 0, 6, desc="Business records acknowledged by Kafka, duplicates included."),
    stat("Send failures", "generator_send_failures_total", 4, 6, thresholds=bad(1)),
    stat("Progress records", "generator_progress_acked_total", 8, 6),
    stat("Pending sends", "generator_pending_sends", 12, 6, desc="Scheduled (delayed) or in-flight business sends."),
    stat("Last broker ack", "time() - generator_last_ack_broker_timestamp_seconds", 16, 6, unit="s", decimals=1,
         desc="Seconds since Kafka last acknowledged any record (heartbeat included)."),
    stat("Ack latency p99", 'generator_ack_latency_seconds{quantile="0.99"}', 20, 6, unit="s", decimals=3),
    ts("Send rate", [("rate(generator_sends_acked_total[1m])", "acknowledged/s"),
                     ("rate(generator_duplicates_injected_total[1m])", "duplicates injected/s"),
                     ("rate(generator_delays_injected_total[1m])", "delays injected/s"),
                     ("rate(generator_send_failures_total[1m])", "failures/s")], 0, 10, unit="reqps"),
    ts("Acknowledgement latency", [('generator_ack_latency_seconds{quantile="0.5"}', "p50"),
                                   ('generator_ack_latency_seconds{quantile="0.99"}', "p99")], 12, 10, unit="s"),
]

pipe = [
    row("Jobs", 0),
    stat("Raw job uptime", f'flink_jobmanager_job_uptime{{{RAW}}} / 1000 or on() vector(0)', 0, 1, unit="s",
         thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}], color_mode="background"),
    stat("Postcode job uptime", f'flink_jobmanager_job_uptime{{{AGG}}} / 1000 or on() vector(0)', 4, 1, unit="s",
         thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}], color_mode="background"),
    stat("Raw restarts", f'flink_jobmanager_job_numRestarts{{{RAW}}}', 8, 1, thresholds=warn(1)),
    stat("Postcode restarts", f'flink_jobmanager_job_numRestarts{{{AGG}}}', 12, 1, thresholds=warn(1)),
    stat("Failed checkpoints", 'sum(flink_jobmanager_job_numberOfFailedCheckpoints)', 16, 1, thresholds=bad(1)),
    stat("Consumer lag (max)", f'max({OP}KafkaSourceReader_KafkaConsumer_records_lag_max)', 20, 1, thresholds=warn(100)),
    row("Postcode aggregation (agg-v1)", 5),
    stat("Last published minute", f'{OP}last_published_minute_seconds{{{AGG}}} * 1000', 0, 6, w=6, unit="dateTimeAsIsoNoDateIfToday"),
    stat("Publication delay after cutoff", f'{OP}last_publication_delay_ms{{{AGG}}}', 6, 6, unit="ms",
         desc="Wall-clock time between minuteEnd + grace and the S3 write. Includes consumer lag and clock progress."),
    stat("Rows in last minute", f'{OP}last_minute_rows{{{AGG}}}', 10, 6),
    stat("Pending minute overdue", f'{OP}pending_minute_overdue_ms{{{AGG}}}', 14, 6, w=5, unit="ms", thresholds=warn(30000)),
    stat("Publish conflicts", f'{OP}minute_publish_conflicts{{{AGG}}}', 19, 6, w=5, thresholds=bad(1)),
    stat("Accepted visits", f'{OP}accepted_visits{{{AGG}}}', 0, 10),
    stat("Duplicates (agg)", f'{OP}duplicates{{{AGG}}}', 4, 10),
    stat("Late visits", missed_cutoff(), 8, 10, desc="Kafka appended these visits at or after minute end plus grace."),
    stat("Invalid records", f'{OP}invalid_records{{{AGG}}}', 12, 10, thresholds=warn(1)),
    stat("Business deliveries (agg)", f'{OP}business_deliveries{{{AGG}}}', 16, 10),
    stat("Minutes published", f'{OP}minutes_published{{{AGG}}}', 20, 10),
    ts("Aggregation outcomes per minute", [
        (f'increase({OP}accepted_visits{{{AGG}}}[1m])', "accepted"),
        (f'increase({OP}duplicates{{{AGG}}}[1m])', "duplicate"),
        (missed_cutoff("1m"), "late"),
        (by_job("late_after_close_before_cutoff", "1m"), "on time, already closed"),
        (f'increase({OP}invalid_records{{{AGG}}}[1m])', "invalid")], 0, 14),
    ts("Late and duplicate rate (5 min)", [
        (delivery_rate(missed_cutoff("5m"), "5m"), "late rate"),
        (delivery_rate(by_job("duplicates", "5m"), "5m"), "duplicate rate")],
       12, 14, unit="percentunit",
       desc="Late means Kafka appended the visit at or after its cutoff. On-time replays appear separately in Aggregation outcomes. A small number of deliveries can yield a high percentage when traffic stops."),
    row("Raw archive (raw-v1)", 22),
    stat("Raw snapshot age", f'time() - {OP}raw_last_publish_timestamp_seconds{{{RAW}}}', 0, 23, w=5, unit="s", decimals=0,
         desc="Seconds since the current hour object was last replaced. Only grows while new data waits."),
    stat("Unpublished raw data age", f'{OP}raw_unpublished_age_ms{{{RAW}}}', 5, 23, w=5, unit="ms", thresholds=warn(45000)),
    stat("Records archived", f'{OP}raw_records_appended{{{RAW}}}', 10, 23, w=4),
    stat("Duplicates (raw)", f'{OP}duplicates{{{RAW}}}', 14, 23, w=3),
    stat("Snapshot writes", f'{OP}raw_snapshot_writes{{{RAW}}}', 17, 23, w=3),
    stat("Multiline skipped", f'{OP}raw_multiline_rejected{{{RAW}}}', 20, 23, w=4, thresholds=warn(1)),
    ts("Raw archive activity per minute", [
        (f'increase({OP}raw_records_appended{{{RAW}}}[1m])', "archived"),
        (f'increase({OP}duplicates{{{RAW}}}[1m])', "duplicate"),
        (f'increase({OP}raw_snapshot_writes{{{RAW}}}[1m])', "snapshot writes")], 0, 27),
    ts("Checkpoint duration", [('flink_jobmanager_job_lastCheckpointDuration', "{{job_name}}")], 12, 27, unit="ms"),
    ts("Event-time watermark lag", [(f'{OP}watermarkLag{{operator_name=~".*Kafka.*"}}', "{{job_name}}")], 0, 35, unit="ms",
       desc="Wall clock minus broker-time watermark at the source. Progress records keep it low while traffic pauses."),
    ts("Consumer lag", [(f'{OP}KafkaSourceReader_KafkaConsumer_records_lag_max', "{{job_name}}")], 12, 35),
]

json.dump(dash("pv-generator", "Generator", gen, "What the generator intended and what Kafka acknowledged."),
          open(f"{OUT}/generator.json", "w"), indent=2)
json.dump(dash("pv-pipeline", "Pipeline", pipe, "Progress, freshness and outcomes of both Flink jobs."),
          open(f"{OUT}/pipeline.json", "w"), indent=2)
print("ok")
