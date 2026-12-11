import pandas as pd

from src.timeutil import ceil_to_step


def events_to_frame(events):
    # Порядок строк в таблице равен порядку прихода событий.
    columns = ["event_id", "item_id", "event_type", "event_time"]
    if len(events) == 0:
        return pd.DataFrame(columns=columns)
    return pd.DataFrame(events, columns=columns)


def batch_counts(
    events, window_seconds=600, allowed_lateness=60, step_seconds=60, apply_policy=True
):
    """Эталонный пакетный подсчёт на pandas.

    apply_policy=True: те же правила, что в потоке (поздние события отбрасываются).
    apply_policy=False: все уникальные просмотры, без учёта опозданий.
    Возвращает словарь (item_id, window_end_ms): views, только views > 0.
    """
    window = window_seconds * 1000
    lateness = allowed_lateness * 1000
    step = step_seconds * 1000

    frame = events_to_frame(events)
    if len(frame) == 0:
        return {}
    frame["event_time"] = frame["event_time"].astype("int64")

    if apply_policy:
        # Watermark перед событием: максимум предыдущих времён - lateness.
        previous_max = frame["event_time"].cummax().shift(1)
        watermark = previous_max - lateness
        late = frame["event_time"] < watermark
        frame = frame[~late]

    views = frame[frame["event_type"] == "view"]
    views = views.drop_duplicates(subset="event_id", keep="first")
    if len(views) == 0:
        return {}

    # Событие попадает в окна с концом T, где t <= T < t + window.
    first_end = ceil_to_step(views["event_time"], step)
    parts = []
    steps_in_window = window // step
    for k in range(steps_in_window):
        part = pd.DataFrame(
            {"item_id": views["item_id"], "window_end": first_end + k * step}
        )
        parts.append(part)
    expanded = pd.concat(parts, ignore_index=True)
    grouped = expanded.groupby(["item_id", "window_end"]).size()

    result = {}
    for key, value in grouped.items():
        result[(str(key[0]), int(key[1]))] = int(value)
    return result
