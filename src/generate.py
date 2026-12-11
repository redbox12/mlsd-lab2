import argparse
import json
import random

from src.timeutil import format_time_ms, parse_time_ms

EVENT_TYPES = ["view", "click", "purchase"]
TYPE_WEIGHTS = [80, 15, 5]


def make_cum_weights(n_items):
    # Популярность товаров убывает как 1/ранг: есть горячие товары.
    cum = []
    total = 0.0
    for rank in range(n_items):
        total = total + 1.0 / (rank + 1)
        cum.append(total)
    return cum


def broken_line(rng, record):
    kind = rng.randint(0, 2)
    if kind == 0:
        return json.dumps(record)[:-5]
    if kind == 1:
        copy = dict(record)
        del copy["event_time"]
        return json.dumps(copy)
    copy = dict(record)
    copy["event_time"] = "вчера"
    return json.dumps(copy, ensure_ascii=False)


def generate_lines(
    n_events,
    n_items,
    start,
    span_minutes,
    late_share,
    dup_share,
    invalid_share,
    align_to_step,
    seed,
    step_seconds=60,
):
    """Строки JSONL в порядке прихода. Одинаковые параметры дают одинаковый результат.

    late_share: доля событий с задержкой 90..300 с (больше allowed_lateness).
    dup_share: доля событий, которые приходят повторно.
    invalid_share: доля испорченных строк.
    align_to_step: время событий ровно на границах окон (граничный сценарий).
    """
    rng = random.Random(seed)
    start_ms = parse_time_ms(start)
    span_ms = span_minutes * 60 * 1000
    step_ms = step_seconds * 1000
    items = []
    for rank in range(n_items):
        items.append("item-" + str(rank))
    cum = make_cum_weights(n_items)

    rows = []
    seq = 0
    for index in range(n_events):
        event_time = start_ms + rng.randrange(span_ms)
        if align_to_step:
            event_time = (event_time // step_ms) * step_ms
        record = {
            "event_id": "ev-" + str(index).zfill(8),
            "item_id": rng.choices(items, cum_weights=cum, k=1)[0],
            "event_type": rng.choices(EVENT_TYPES, weights=TYPE_WEIGHTS, k=1)[0],
            "event_time": format_time_ms(event_time),
        }

        # Обычная задержка доставки маленькая, редкие события сильно опаздывают.
        if rng.random() < late_share:
            delay = rng.randint(90000, 300000)
        else:
            delay = min(int(rng.expovariate(1 / 5000)), 50000)
        arrival = event_time + delay

        line = json.dumps(record)
        if rng.random() < invalid_share:
            line = broken_line(rng, record)
        rows.append((arrival, seq, line))
        seq = seq + 1

        if rng.random() < dup_share:
            rows.append((arrival + rng.randint(0, 30000), seq, line))
            seq = seq + 1

    rows.sort()
    lines = []
    for row in rows:
        lines.append(row[2])
    return lines


def main():
    parser = argparse.ArgumentParser(description="Генератор событий")
    parser.add_argument("--output", required=True)
    parser.add_argument("--n-events", type=int, default=1000)
    parser.add_argument("--n-items", type=int, default=50)
    parser.add_argument("--start", default="2026-01-01T00:00:00Z")
    parser.add_argument("--span-minutes", type=int, default=60)
    parser.add_argument("--late-share", type=float, default=0.02)
    parser.add_argument("--dup-share", type=float, default=0.03)
    parser.add_argument("--invalid-share", type=float, default=0.01)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    lines = generate_lines(
        args.n_events,
        args.n_items,
        args.start,
        args.span_minutes,
        args.late_share,
        args.dup_share,
        args.invalid_share,
        False,
        args.seed,
    )
    with open(args.output, "w", encoding="utf-8", newline="\n") as file:
        for line in lines:
            file.write(line + "\n")
    print("Записано строк: " + str(len(lines)))


if __name__ == "__main__":
    main()
