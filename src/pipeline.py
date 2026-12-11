from src.batch import batch_counts
from src.compare import compare, to_dict
from src.events import parse_lines
from src.streaming import WindowCounter, run_stream


def make_counter(config, state_mode=None):
    if state_mode is None:
        state_mode = config.get("state_mode", "buckets")
    return WindowCounter(
        window_seconds=config["window_seconds"],
        allowed_lateness=config["allowed_lateness"],
        step_seconds=config["step_seconds"],
        state_mode=state_mode,
        max_state_entries=config.get("max_state_entries"),
    )


def run_all(lines, config):
    """Batch и streaming на одних и тех же строках, плюс сравнение.

    Без файлов и сети: на вход строки, на выход словари.
    """
    events, errors = parse_lines(lines)

    batch_policy = batch_counts(
        events,
        config["window_seconds"],
        config["allowed_lateness"],
        config["step_seconds"],
        apply_policy=True,
    )
    batch_all = batch_counts(
        events,
        config["window_seconds"],
        config["allowed_lateness"],
        config["step_seconds"],
        apply_policy=False,
    )

    counter = make_counter(config)
    stream = to_dict(run_stream(events, counter))

    stream_metrics = dict(counter.metrics)
    stream_metrics["invalid"] = len(errors)
    stream_metrics["state_entries_after_flush"] = counter.entries
    stream_metrics["seen_ids_after_flush"] = len(counter.seen)

    return {
        "events": len(events),
        "errors": errors,
        "batch_policy": batch_policy,
        "batch_all": batch_all,
        "stream": stream,
        "stream_metrics": stream_metrics,
        "stream_vs_batch_policy": compare(batch_policy, stream),
        "stream_vs_batch_all": compare(batch_all, stream),
    }
