import json, sys
from delivery_metrics import AGG, GEN, OP, RAW, by_job, consumer_lag, delivery_rate, missed_cutoff, postcode_views

OUT = sys.argv[1]
DS = {"type": "prometheus", "uid": "prometheus"}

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

def leader_gauge(title, x, y, w=8, h=9, desc=""):
    """Circular gauge: the leading postcode's total, with the arc showing its share of all published views."""
    return {"type": "gauge", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "fieldConfig": {"defaults": {"unit": "short", "decimals": 0, "min": 0,
                                         "displayName": "${__field.labels.postcode}",
                                         "color": {"mode": "thresholds"},
                                         "thresholds": {"mode": "absolute", "steps": [{"color": "blue", "value": None}]}},
                            "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "showThresholdMarkers": False, "showThresholdLabels": False, "minVizHeight": 75,
                        "minVizWidth": 75, "sizing": "auto"},
            "targets": [
                {"datasource": DS, "expr": f"topk(1, {postcode_views()})", "legendFormat": "{{postcode}}",
                 "refId": "A", "instant": True},
                {"datasource": DS, "expr": f"sum({postcode_views()})", "legendFormat": "all postcodes",
                 "refId": "B", "instant": True}],
            "transformations": [{"id": "configFromData", "options": {
                "configRefId": "B", "applyTo": {"id": "byFrameRefID", "options": "A"},
                "mappings": [{"fieldName": "all postcodes", "handlerKey": "max"}]}}]}

def top_bars(title, x, y, w=16, h=9, desc=""):
    """Horizontal bars of the ten largest postcode totals, sorted descending."""
    return {"type": "barchart", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "fieldConfig": {"defaults": {"unit": "short", "decimals": 0, "color": {"mode": "palette-classic"},
                                         "custom": {"fillOpacity": 80, "lineWidth": 0}},
                            "overrides": []},
            "options": {"orientation": "horizontal", "xField": "Field", "showValue": "always",
                        "groupWidth": 0.8, "barWidth": 0.9,
                        "legend": {"showLegend": False, "displayMode": "list", "placement": "bottom"},
                        "tooltip": {"mode": "single"}, "xTickLabelRotation": 0},
            # One instant series per postcode becomes one row per postcode, then sorted by its sum.
            "targets": [{"datasource": DS, "expr": f"topk(10, {postcode_views()})", "legendFormat": "{{postcode}}",
                         "refId": "A", "instant": True}],
            "transformations": [
                {"id": "reduce", "options": {"mode": "seriesToRows", "reducers": ["lastNotNull"], "includeTimeField": False}},
                {"id": "organize", "options": {"renameByName": {"Last *": "pageviews"}}},
                {"id": "sortBy", "options": {"sort": [{"field": "pageviews", "desc": True}]}}]}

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
    row("Requested", 0),
    stat("Generator job uptime", f'flink_jobmanager_job_uptime{{{GEN}}} / 1000 or on() vector(0)', 0, 1, unit="s",
         thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}], color_mode="background"),
    stat("Requested visits per second", f'{OP}generator_requested_tps{{{GEN}}}', 4, 1),
    stat("Late percent", f'{OP}generator_late_percent_milli{{{GEN}}} / 1000', 8, 1, unit="percent", decimals=3),
    stat("Late delay", f'{OP}generator_late_delay_minutes{{{GEN}}}', 12, 1, unit="m"),
    stat("Duplicate percent", f'{OP}generator_duplicate_percent_milli{{{GEN}}} / 1000', 16, 1, unit="percent", decimals=3),
    stat("Generator restarts", f'flink_jobmanager_job_numRestarts{{{GEN}}}', 20, 1, thresholds=warn(1)),
    row("Produced", 5),
    stat("Visits created", f'{OP}generator_visits{{{GEN}}}', 0, 6),
    stat("Duplicates injected", f'{OP}generator_duplicates_injected{{{GEN}}}', 4, 6,
         desc="Intentional resends: same event_id, identical bytes, same timestamp."),
    stat("Delays scheduled", f'{OP}generator_delays_scheduled{{{GEN}}}', 8, 6,
         desc="Visits held in checkpointed state for the configured whole minutes."),
    stat("Delayed visits pending", f'{OP}generator_pending_delayed{{{GEN}}}', 12, 6),
    stat("Progress records", f'{OP}generator_progress_records{{{GEN}}}', 16, 6),
    stat("Sink errors", f'sum({OP}numRecordsSendErrors{{{GEN}}}) or sum({OP}numRecordsOutErrors{{{GEN}}}) or on() vector(0)',
         20, 6, thresholds=bad(1)),
    ts("Produced per second", [
        (f'rate({OP}generator_business_records{{{GEN}}}[1m])', "business records/s"),
        (f'rate({OP}generator_duplicates_injected{{{GEN}}}[1m])', "duplicates/s"),
        (f'rate({OP}generator_delayed_released{{{GEN}}}[1m])', "delayed released/s"),
        (f'rate({OP}generator_progress_records{{{GEN}}}[1m])', "progress/s")], 0, 10, unit="reqps"),
    ts("Checkpoint duration", [(f'flink_jobmanager_job_lastCheckpointDuration{{{GEN}}}', "generator")], 12, 10, unit="ms"),
]

pipe = [
    row("Postcodes in the selected time range", 0),
    leader_gauge("Leader postcode", 0, 1,
                 desc="Postcode with the most published live pageviews in the dashboard time range. The number is its "
                      "total. The arc shows its share of all postcodes."),
    top_bars("Top 10 postcodes", 8, 1,
             desc="Published live pageviews per postcode, summed over the dashboard time range. Counted once when a "
                  "minute object is first written, so replays are not double counted. Late visits are excluded."),
    row("Jobs", 10),
    stat("Generator uptime", f'flink_jobmanager_job_uptime{{{GEN}}} / 1000 or on() vector(0)', 0, 11, w=3, unit="s",
         thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}], color_mode="background"),
    stat("Raw job uptime", f'flink_jobmanager_job_uptime{{{RAW}}} / 1000 or on() vector(0)', 3, 11, w=3, unit="s",
         thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}], color_mode="background"),
    stat("Postcode job uptime", f'flink_jobmanager_job_uptime{{{AGG}}} / 1000 or on() vector(0)', 6, 11, w=3, unit="s",
         thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}], color_mode="background"),
    stat("Raw restarts", f'flink_jobmanager_job_numRestarts{{{RAW}}}', 9, 11, w=3, thresholds=warn(1)),
    stat("Postcode restarts", f'flink_jobmanager_job_numRestarts{{{AGG}}}', 12, 11, thresholds=warn(1)),
    stat("Failed checkpoints", 'sum(flink_jobmanager_job_numberOfFailedCheckpoints)', 16, 11, thresholds=bad(1)),
    stat("Consumer lag (max)", f'max({consumer_lag()})', 20, 11, thresholds=warn(100),
         desc="Records behind on Kafka, or milliseconds behind the shard tip on Kinesis."),
    row("Postcode aggregation (agg-v1)", 15),
    stat("Last published minute", f'{OP}last_published_minute_seconds{{{AGG}}} * 1000', 0, 16, w=6, unit="dateTimeAsIsoNoDateIfToday"),
    stat("Publication delay after cutoff", f'{OP}last_publication_delay_ms{{{AGG}}}', 6, 16, unit="ms",
         desc="Wall-clock time between minuteEnd + grace and the S3 write. Includes consumer lag and clock progress."),
    stat("Rows in last minute", f'{OP}last_minute_rows{{{AGG}}}', 10, 16),
    stat("Pending minute overdue", f'{OP}pending_minute_overdue_ms{{{AGG}}}', 14, 16, w=5, unit="ms", thresholds=warn(30000)),
    stat("Publish conflicts", f'{OP}minute_publish_conflicts{{{AGG}}}', 19, 16, w=5, thresholds=bad(1)),
    stat("Accepted visits", f'{OP}accepted_visits{{{AGG}}}', 0, 20),
    stat("Duplicates (agg)", f'{OP}duplicates{{{AGG}}}', 4, 20),
    stat("Late visits", missed_cutoff(), 8, 20, desc="These visits arrived at or after minute end plus grace."),
    stat("Invalid records", f'{OP}invalid_records{{{AGG}}}', 12, 20, thresholds=warn(1)),
    stat("Business deliveries (agg)", f'{OP}business_deliveries{{{AGG}}}', 16, 20),
    stat("Minutes published", f'{OP}minutes_published{{{AGG}}}', 20, 20),
    ts("Aggregation outcomes per minute", [
        (f'increase({OP}accepted_visits{{{AGG}}}[1m])', "accepted"),
        (f'increase({OP}duplicates{{{AGG}}}[1m])', "duplicate"),
        (missed_cutoff("1m"), "late"),
        (by_job("late_after_close_before_cutoff", "1m"), "on time, already closed"),
        (f'increase({OP}invalid_records{{{AGG}}}[1m])', "invalid")], 0, 24),
    ts("Late and duplicate rate (5 min)", [
        (delivery_rate(missed_cutoff("5m"), "5m"), "late rate"),
        (delivery_rate(by_job("duplicates", "5m"), "5m"), "duplicate rate")],
       12, 24, unit="percentunit",
       desc="Late means the visit arrived at or after its cutoff. On-time replays appear separately in Aggregation outcomes. A small number of deliveries can yield a high percentage when traffic stops."),
    row("Raw archive (raw-v1)", 32),
    stat("Raw snapshot age", f'time() - {OP}raw_last_publish_timestamp_seconds{{{RAW}}}', 0, 33, w=5, unit="s", decimals=0,
         desc="Seconds since the current hour object was last replaced. Only grows while new data waits."),
    stat("Unpublished raw data age", f'{OP}raw_unpublished_age_ms{{{RAW}}}', 5, 33, w=5, unit="ms", thresholds=warn(45000)),
    stat("Records archived", f'{OP}raw_records_appended{{{RAW}}}', 10, 33, w=4),
    stat("Duplicates (raw)", f'{OP}duplicates{{{RAW}}}', 14, 33, w=3),
    stat("Snapshot writes", f'{OP}raw_snapshot_writes{{{RAW}}}', 17, 33, w=3),
    stat("Multiline skipped", f'{OP}raw_multiline_rejected{{{RAW}}}', 20, 33, w=4, thresholds=warn(1)),
    ts("Raw archive activity per minute", [
        (f'increase({OP}raw_records_appended{{{RAW}}}[1m])', "archived"),
        (f'increase({OP}duplicates{{{RAW}}}[1m])', "duplicate"),
        (f'increase({OP}raw_snapshot_writes{{{RAW}}}[1m])', "snapshot writes")], 0, 37),
    ts("Checkpoint duration", [('flink_jobmanager_job_lastCheckpointDuration', "{{job_name}}")], 12, 37, unit="ms"),
    ts("Event-time watermark lag", [(f'{OP}watermarkLag{{operator_name=~".*(kafka|kinesis).*"}}', "{{job_name}}")], 0, 45, unit="ms",
       desc="Wall clock minus the arrival-time watermark at the source. Progress records keep it low while traffic pauses."),
    ts("Consumer lag", [(consumer_lag(), "{{job_name}}")], 12, 45),
]

json.dump(dash("pv-generator", "Generator", gen, "What the generator job was asked to produce and what it produced."),
          open(f"{OUT}/generator.json", "w"), indent=2)
json.dump(dash("pv-pipeline", "Pipeline", pipe, "Leading postcodes, progress, freshness and outcomes of the Flink jobs."),
          open(f"{OUT}/pipeline.json", "w"), indent=2)
print("ok")
