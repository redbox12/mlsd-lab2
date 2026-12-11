from src.timeutil import parse_time_ms

# Все тесты считают время от этой отметки.
BASE = parse_time_ms("2026-01-01T12:00:00Z")


def at(minutes, seconds=0):
    return BASE + minutes * 60000 + seconds * 1000


def view(event_id, item_id, minutes, seconds=0, event_type="view"):
    return {
        "event_id": event_id,
        "item_id": item_id,
        "event_type": event_type,
        "event_time": at(minutes, seconds),
    }
