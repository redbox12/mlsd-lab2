import argparse
import hashlib
import math
import os
import platform
import statistics
import time

from src import VERSION
from src.batch import batch_counts
from src.compare import compare, to_dict
from src.events import parse_lines
from src.generate import generate_lines
from src.pipeline import make_counter
from src.storage import load_json, write_json

MODES = ["list", "buckets"]


def percentile(values, p):
    # Метод ближайшего ранга. values не меняется.
    if len(values) == 0:
        return 0.0
    ordered = sorted(values)
    rank = math.ceil(p / 100 * len(ordered))
    if rank < 1:
        rank = 1
    return ordered[rank - 1]


def code_hash(folder="src"):
    # Хеш исходников. Переводы строк приводим к LF, чтобы хеш не зависел от ОС.
    digest = hashlib.sha256()
    names = os.listdir(folder)
    names.sort()
    for name in names:
        if name.endswith(".py"):
            with open(os.path.join(folder, name), "rb") as file:
                digest.update(name.encode("utf-8"))
                digest.update(file.read().replace(b"\r\n", b"\n"))
    return digest.hexdigest()[:12]


def data_hash(lines):
    digest = hashlib.sha256()
    for line in lines:
        digest.update(line.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()[:12]


def measure_stream(events, counter, clock=time.perf_counter_ns):
    """Прогон потока с замером времени на каждое событие.

    clock передаётся снаружи, в тестах его подменяют фейковыми часами.
    """
    results = []
    latencies = []
    for event in events:
        start = clock()
        part = counter.process(event)
        latencies.append(clock() - start)
        for row in part:
            results.append(row)
    start = clock()
    tail = counter.flush()
    flush_ns = clock() - start
    for row in tail:
        results.append(row)
    return results, latencies, flush_ns


def summarize(latencies_ns, flush_ns, n_events):
    total_ns = sum(latencies_ns) + flush_ns
    if total_ns == 0:
        throughput = 0.0
    else:
        throughput = n_events / (total_ns / 1e9)
    return {
        "p50_us": percentile(latencies_ns, 50) / 1000,
        "p95_us": percentile(latencies_ns, 95) / 1000,
        "p99_us": percentile(latencies_ns, 99) / 1000,
        "p999_us": percentile(latencies_ns, 99.9) / 1000,
        "max_us": max(latencies_ns) / 1000 if len(latencies_ns) > 0 else 0.0,
        "total_sec": total_ns / 1e9,
        "throughput_eps": throughput,
    }


def median_of(runs, name):
    values = []
    for run in runs:
        values.append(run[name])
    return round(statistics.median(values), 3)


def run_scenario(name, params, bench, config):
    lines = generate_lines(
        params["n_events"],
        bench["n_items"],
        bench["start"],
        bench["span_minutes"],
        params["late_share"],
        params["dup_share"],
        params["invalid_share"],
        params["align_to_step"],
        bench["seed"],
        config["step_seconds"],
    )
    events, errors = parse_lines(lines)

    start = time.perf_counter()
    expected = batch_counts(
        events,
        config["window_seconds"],
        config["allowed_lateness"],
        config["step_seconds"],
        True,
    )
    batch_sec = time.perf_counter() - start
    without_policy = batch_counts(
        events,
        config["window_seconds"],
        config["allowed_lateness"],
        config["step_seconds"],
        False,
    )

    report = {
        "data_version": data_hash(lines),
        "lines": len(lines),
        "valid_events": len(events),
        "invalid_events": len(errors),
        "batch_sec": round(batch_sec, 3),
        "windows": len(expected),
        "modes": {},
    }

    for mode in MODES:
        print("  " + name + " / " + mode)
        for _ in range(bench["warmup_runs"]):
            measure_stream(events, make_counter(config, mode))

        runs = []
        counter = None
        results = None
        for _ in range(bench["repeats"]):
            counter = make_counter(config, mode)
            results, latencies, flush_ns = measure_stream(events, counter)
            runs.append(summarize(latencies, flush_ns, len(events)))

        stream = to_dict(results)
        check = compare(expected, stream)
        lost = compare(without_policy, stream)
        report["modes"][mode] = {
            "latency_us": {
                "p50": median_of(runs, "p50_us"),
                "p95": median_of(runs, "p95_us"),
                "p99": median_of(runs, "p99_us"),
                "p999": median_of(runs, "p999_us"),
                "max": median_of(runs, "max_us"),
            },
            "throughput_eps": round(median_of(runs, "throughput_eps")),
            "stream_total_sec": median_of(runs, "total_sec"),
            "runs": runs,
            "peak_state_entries": counter.metrics["peak_state_entries"],
            "late_dropped": counter.metrics["late_dropped"],
            "duplicates": counter.metrics["duplicates"],
            "state_entries_after_flush": counter.entries,
            "differences_vs_batch": check["differences"],
            "differences_vs_batch_without_policy": lost["differences"],
        }
    return report


def decide(scenarios, rule):
    base = rule["baseline"]
    cand = rule["candidate"]
    checks = []
    ok = True
    for name in scenarios:
        modes = scenarios[name]["modes"]
        diff = modes[cand]["differences_vs_batch"]
        if diff > rule["max_differences_vs_batch"]:
            ok = False
        p99_gain = (
            1 - modes[cand]["latency_us"]["p99"] / modes[base]["latency_us"]["p99"]
        )
        tp_drop = 1 - modes[cand]["throughput_eps"] / modes[base]["throughput_eps"]
        if name == "normal" or name == "overload":
            if p99_gain < rule["min_p99_improvement"]:
                ok = False
            if tp_drop > rule["max_throughput_drop"]:
                ok = False
        checks.append(
            {
                "scenario": name,
                "p99_improvement": round(p99_gain, 4),
                "throughput_drop": round(tp_drop, 4),
                "differences_vs_batch": diff,
            }
        )
    if ok:
        return "accept", checks
    return "reject", checks


def main():
    parser = argparse.ArgumentParser(description="Замеры batch и streaming")
    parser.add_argument("--bench-config", default="configs/benchmark.json")
    parser.add_argument("--config", default="configs/config.json")
    parser.add_argument("--output", default="reports/metrics.json")
    parser.add_argument(
        "--only", default=None, help="один сценарий для быстрой проверки"
    )
    args = parser.parse_args()

    bench = load_json(args.bench_config)
    config = load_json(args.config)

    scenarios = {}
    for name in bench["scenarios"]:
        if args.only is not None and name != args.only:
            continue
        print("Сценарий: " + name)
        scenarios[name] = run_scenario(name, bench["scenarios"][name], bench, config)

    rule = bench["decision_rule"]
    decision = "investigate"
    checks = []
    if "normal" in scenarios and "overload" in scenarios:
        decision, checks = decide(scenarios, rule)

    cand = rule["candidate"]
    main_slice = scenarios[list(scenarios.keys())[0]]
    if "normal" in scenarios:
        main_slice = scenarios["normal"]
    cand_latency = main_slice["modes"][cand]["latency_us"]

    guardrails = []
    for name in scenarios:
        guardrails.append(
            {
                "name": "differences_vs_batch_" + name,
                "value": scenarios[name]["modes"][cand]["differences_vs_batch"],
                "threshold": rule["max_differences_vs_batch"],
                "unit": "окон",
            }
        )

    metrics = {
        "experiment_id": bench["experiment_id"],
        "code_version": VERSION + "+" + code_hash(),
        "data_version": "generate.py seed=" + str(bench["seed"]),
        "seed": bench["seed"],
        "config": config,
        "benchmark_config": bench,
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "processor": platform.processor(),
            "cpu_count": os.cpu_count(),
        },
        "primary_metric": {
            "name": "stream_latency_p99_per_event_" + cand,
            "value": round(cand_latency["p99"] / 1000, 4),
            "unit": "ms",
        },
        "guardrails": guardrails,
        "latency_ms": {
            "p50": round(cand_latency["p50"] / 1000, 4),
            "p95": round(cand_latency["p95"] / 1000, 4),
            "p99": round(cand_latency["p99"] / 1000, 4),
        },
        "decision": decision,
        "decision_checks": checks,
        "units": {
            "latency_us": "микросекунды на одно событие",
            "throughput_eps": "событий в секунду",
            "batch_sec": "секунды",
            "peak_state_entries": "записей в state",
        },
        "scenarios": scenarios,
    }
    write_json(args.output, metrics)
    print("Решение: " + decision)


if __name__ == "__main__":
    main()
