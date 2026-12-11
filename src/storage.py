import json
import os

from src.timeutil import format_time_ms


class OutputError(Exception):
    """Не удалось записать результат."""


def read_lines(path):
    with open(path, "r", encoding="utf-8") as file:
        return file.readlines()


def load_json(path):
    with open(path, "r", encoding="utf-8") as file:
        return json.load(file)


def write_atomic(path, text):
    # Сначала временный файл, потом подмена. Недописанных файлов не остаётся.
    folder = os.path.dirname(path)
    if folder != "":
        os.makedirs(folder, exist_ok=True)
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8", newline="\n") as file:
        file.write(text)
    os.replace(tmp_path, path)


def write_json(path, data):
    write_atomic(path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def counts_to_rows(table):
    # Словарь (item_id, window_end): views в отсортированные строки.
    keys = list(table.keys())
    keys.sort()
    rows = []
    for key in keys:
        rows.append(
            {
                "item_id": key[0],
                "window_end": format_time_ms(key[1]),
                "views": table[key],
            }
        )
    return rows


def write_jsonl(path, rows):
    parts = []
    for row in rows:
        parts.append(json.dumps(row, ensure_ascii=False) + "\n")
    write_atomic(path, "".join(parts))


def save_checkpoint(path, data):
    write_json(path, data)


def load_checkpoint(path):
    return load_json(path)
