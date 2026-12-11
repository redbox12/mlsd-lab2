from datetime import datetime, timedelta, timezone

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MS = timedelta(milliseconds=1)


def parse_time_ms(value):
    # Строка ISO 8601 с часовым поясом в миллисекунды от 1970 года.
    # При ошибке возвращает None.
    if not isinstance(value, str):
        return None
    text = value.strip()
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        return None
    if moment.tzinfo is None or moment.utcoffset() is None:
        return None
    return (moment - EPOCH) // MS


def format_time_ms(value):
    moment = EPOCH + timedelta(milliseconds=value)
    text = moment.strftime("%Y-%m-%dT%H:%M:%S")
    if value % 1000 != 0:
        text = text + "." + str(value % 1000).zfill(3)
    return text + "Z"


def ceil_to_step(value, step):
    # Ближайшая отметка сетки step, которая не меньше value.
    return -((-value) // step) * step
