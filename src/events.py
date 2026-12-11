import json

from src.timeutil import parse_time_ms

REQUIRED_FIELDS = ["event_id", "item_id", "event_type", "event_time"]


class InvalidEvent(Exception):
    """Запись нельзя использовать. reason объясняет почему."""

    def __init__(self, reason):
        Exception.__init__(self, reason)
        self.reason = reason


def parse_event(record):
    """Проверяет запись и возвращает событие с временем в миллисекундах."""
    if not isinstance(record, dict):
        raise InvalidEvent("not_object")

    for name in REQUIRED_FIELDS:
        if name not in record or record[name] is None:
            raise InvalidEvent(name + "_missing")

    event_id = record["event_id"]
    if not isinstance(event_id, str) or event_id.strip() == "":
        raise InvalidEvent("event_id_invalid")

    # item_id может быть строкой или целым числом, храним как строку.
    item_id = record["item_id"]
    if isinstance(item_id, bool):
        raise InvalidEvent("item_id_invalid")
    if isinstance(item_id, int):
        item_id = str(item_id)
    if not isinstance(item_id, str) or item_id.strip() == "":
        raise InvalidEvent("item_id_invalid")

    event_type = record["event_type"]
    if not isinstance(event_type, str) or event_type.strip() == "":
        raise InvalidEvent("event_type_invalid")

    event_time = parse_time_ms(record["event_time"])
    if event_time is None:
        raise InvalidEvent("event_time_invalid")

    return {
        "event_id": event_id,
        "item_id": item_id,
        "event_type": event_type,
        "event_time": event_time,
    }


def parse_lines(lines):
    """Разбирает строки JSONL.

    Возвращает список корректных событий в порядке прихода и список ошибок.
    Плохие строки не выбрасываются молча, а попадают в errors.
    """
    events = []
    errors = []
    number = 0
    for line in lines:
        number = number + 1
        text = line.strip()
        if text == "":
            continue
        try:
            record = json.loads(text)
        except json.JSONDecodeError:
            errors.append({"line": number, "raw": text, "reason": "invalid_json"})
            continue
        try:
            events.append(parse_event(record))
        except InvalidEvent as error:
            errors.append({"line": number, "raw": text, "reason": error.reason})
    return events, errors
