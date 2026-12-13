"""PromQL shared by the pipeline dashboard and its alert rules."""

AGG = 'job_name="pageview_postcode_agg_stream"'
OP = "flink_taskmanager_job_task_operator_"


def by_job(metric, window=None):
    # Numerator and denominator come from different operators. Keep their common job label.
    counter = f'{OP}{metric}{{{AGG}}}'
    value = f'increase({counter}[{window}])' if window else counter
    return f'sum by (job_name) ({value})'


def missed_cutoff(window=None):
    # A replay can reach a closed window even though Kafka originally appended the visit on time.
    late = by_job("late_visits", window)
    closed = by_job("late_after_close_before_cutoff", window)
    return f'clamp_min({late} - {closed}, 0)'


def delivery_rate(numerator, window):
    return f'{numerator} / clamp_min({by_job("business_deliveries", window)}, 1)'
