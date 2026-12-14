"""PromQL shared by the pipeline dashboard and its alert rules."""

AGG = 'job_name="pageview_postcode_agg_stream"'
RAW = 'job_name="pageview_raw_stream"'
GEN = 'job_name="pageview_generator_stream"'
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


def consumer_lag(by="job_name"):
    """Records behind on Kafka, or milliseconds behind the shard tip on Kinesis. Only one exists per backend."""
    return (f'max by ({by}) ({OP}KafkaSourceReader_KafkaConsumer_records_lag_max)'
            f' or max by ({by}) ({OP}millisBehindLatest)')


def postcode_views(window="$__range"):
    """Published live pageviews per catalogue district over the window. Labels are bounded by the catalogue."""
    return f'round(sum by (postcode) (increase({OP}postcode_pageviews{{{AGG}}}[{window}])))'
