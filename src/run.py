import argparse
import json
import os
import sys

from src.pipeline import run_all
from src.storage import counts_to_rows, load_json, read_lines, write_json, write_jsonl


def build_parser():
    parser = argparse.ArgumentParser(description="Batch и streaming подсчёт просмотров")
    parser.add_argument("--input", default="data/sample_events.jsonl")
    parser.add_argument("--config", default="configs/config.json")
    parser.add_argument("--output-dir", default="reports/sample")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)

    try:
        config = load_json(args.config)
        lines = read_lines(args.input)
    except (OSError, ValueError) as error:
        print("Ошибка чтения входа или конфигурации: " + str(error), file=sys.stderr)
        return 2

    result = run_all(lines, config)

    summary = {
        "input": args.input,
        "config": config,
        "valid_events": result["events"],
        "invalid_events": len(result["errors"]),
        "stream_metrics": result["stream_metrics"],
        "stream_vs_batch_policy": result["stream_vs_batch_policy"],
        "stream_vs_batch_all": result["stream_vs_batch_all"],
    }

    out = args.output_dir
    try:
        write_jsonl(
            os.path.join(out, "batch_counts.jsonl"),
            counts_to_rows(result["batch_policy"]),
        )
        write_jsonl(
            os.path.join(out, "batch_all_counts.jsonl"),
            counts_to_rows(result["batch_all"]),
        )
        write_jsonl(
            os.path.join(out, "stream_counts.jsonl"), counts_to_rows(result["stream"])
        )
        write_jsonl(os.path.join(out, "invalid.jsonl"), result["errors"])
        write_json(os.path.join(out, "summary.json"), summary)
    except OSError as error:
        print("Ошибка записи результата: " + str(error), file=sys.stderr)
        return 1

    short = {
        "valid_events": summary["valid_events"],
        "invalid_events": summary["invalid_events"],
        "late_dropped": result["stream_metrics"]["late_dropped"],
        "duplicates": result["stream_metrics"]["duplicates"],
        "windows": len(result["stream"]),
        "stream_equals_batch": result["stream_vs_batch_policy"]["equal"],
        "differences_vs_batch_without_policy": result["stream_vs_batch_all"][
            "differences"
        ],
    }
    print(json.dumps(short, ensure_ascii=False, indent=2))

    # Расхождение с эталоном это ошибка, а не тихий успех.
    if not result["stream_vs_batch_policy"]["equal"]:
        print("Streaming не совпал с batch", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
