import json
import os

import pytest

from src.batch import batch_counts
from src.compare import to_dict
from src.events import parse_lines
from src.pipeline import run_all
from src.run import main
from src.sink import DictSink, SinkError, SinkUnavailable, deliver
from src.storage import load_checkpoint, save_checkpoint
from src.streaming import WindowCounter, run_stream
from tests.helpers import at, view

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLE = os.path.join(ROOT, "data", "sample_events.jsonl")
CONFIG = os.path.join(ROOT, "configs", "config.json")


class FailingSink:
    """Фейковое внешнее хранилище: первые fail_times вызовов падают."""

    def __init__(self, fail_times):
        self.fail_times = fail_times
        self.calls = 0
        self.inner = DictSink()

    def write(self, results):
        self.calls = self.calls + 1
        if self.calls <= self.fail_times:
            raise SinkError("timeout")
        self.inner.write(results)


class PartialSink:
    """Первый вызов записывает половину и падает, как оборванная операция."""

    def __init__(self):
        self.calls = 0
        self.inner = DictSink()

    def write(self, results):
        self.calls = self.calls + 1
        if self.calls == 1:
            half = len(results) // 2
            self.inner.write(results[:half])
            raise SinkError("connection reset")
        self.inner.write(results)


# Пустой, повреждённый или несовместимый вход


def test_empty_input():
    result = run_all(
        [], {"window_seconds": 600, "allowed_lateness": 60, "step_seconds": 60}
    )
    assert result["stream"] == {}
    assert result["batch_policy"] == {}
    assert result["stream_vs_batch_policy"]["equal"]


def test_corrupted_lines_are_reported_not_dropped():
    lines = [
        '{"event_id": "e1", "item_id": 1, "event_type": "view", "event_time": "2026-01-01T12:00:00Z"}',
        '{"event_id": "e2", "item_id": 1',
        '{"event_id": "e3", "item_id": 1, "event_type": "view"}',
        '{"event_id": "e4", "item_id": 1, "event_type": "view", "event_time": "вчера"}',
        '{"event_id": "e5", "item_id": 1, "event_type": "view", "event_time": "2026-01-01T12:00:00"}',
        '{"event_id": "e6", "item_id": true, "event_type": "view", "event_time": "2026-01-01T12:00:00Z"}',
        "[1, 2]",
        '{"event_id": "e7", "item_id": 1, "event_type": "view", "event_time": "2026-01-01T12:01:00Z"}',
    ]
    events, errors = parse_lines(lines)
    assert len(events) == 2
    reasons = []
    for error in errors:
        reasons.append(error["reason"])
    assert reasons == [
        "invalid_json",
        "event_time_missing",
        "event_time_invalid",
        "event_time_invalid",
        "item_id_invalid",
        "not_object",
    ]


# Повтор одного события


def test_retry_of_same_event_counts_once():
    event = view("e1", "42", 1)
    events = [event, view("e2", "42", 1, 30), event]
    counter = WindowCounter()
    result = to_dict(run_stream(events, counter))
    assert result[("42", at(2))] == 2
    assert result == batch_counts(events)


# Исключение внешней зависимости


def test_sink_timeout_is_retried():
    sink = FailingSink(fail_times=2)
    metrics = {}
    attempts = deliver(sink, [("42", at(1), 1)], metrics, max_attempts=3)
    assert attempts == 3
    assert metrics["sink_errors"] == 2
    assert sink.inner.rows == {("42", at(1)): 1}


def test_sink_down_keeps_results_for_later():
    sink = FailingSink(fail_times=10)
    metrics = {}
    rows = [("42", at(1), 1)]
    with pytest.raises(SinkUnavailable) as info:
        deliver(sink, rows, metrics, max_attempts=3)
    assert info.value.results == rows
    assert metrics["sink_errors"] == 3
    assert metrics["sink_failed_batches"] == 1
    assert sink.inner.rows == {}


# Частично выполненная операция перед retry


def test_partial_write_then_retry_has_no_duplicates():
    sink = PartialSink()
    rows = [("a", at(1), 1), ("b", at(1), 2), ("c", at(1), 3), ("d", at(1), 4)]
    deliver(sink, rows, {}, max_attempts=3)
    assert sink.inner.rows == {
        ("a", at(1)): 1,
        ("b", at(1)): 2,
        ("c", at(1)): 3,
        ("d", at(1)): 4,
    }


def test_crash_and_restore_from_checkpoint(tmp_path):
    events = []
    for index in range(40):
        events.append(view("e" + str(index), "item" + str(index % 3), index // 2))
    expected = to_dict(run_stream(events, WindowCounter()))

    # Первая попытка: checkpoint после 15 событий, потом сбой на 30-м.
    sink = DictSink()
    counter = WindowCounter()
    path = str(tmp_path / "checkpoint.json")
    for index in range(30):
        if index == 15:
            save_checkpoint(path, counter.to_checkpoint())
        sink.write(counter.process(events[index]))

    # Retry: восстанавливаем state и повторяем события с 15-го.
    restored = WindowCounter.from_checkpoint(load_checkpoint(path))
    for index in range(15, 40):
        sink.write(restored.process(events[index]))
    sink.write(restored.flush())

    assert sink.rows == expected
    assert restored.state == {}


def test_checkpoint_with_wrong_version_is_rejected():
    data = WindowCounter().to_checkpoint()
    data["version"] = 999
    with pytest.raises(ValueError):
        WindowCounter.from_checkpoint(data)


# Запуск из командной строки


def test_cli_on_sample(tmp_path, capsys):
    out = str(tmp_path / "out")
    code = main(["--input", SAMPLE, "--config", CONFIG, "--output-dir", out])
    assert code == 0
    with open(os.path.join(out, "summary.json"), encoding="utf-8") as file:
        summary = json.load(file)
    assert summary["stream_vs_batch_policy"]["equal"]
    assert summary["invalid_events"] == 2
    assert summary["stream_metrics"]["late_dropped"] == 1
    assert summary["stream_metrics"]["duplicates"] == 2


def test_cli_write_error(tmp_path, capsys):
    blocker = tmp_path / "blocker"
    blocker.write_text("file")
    out = str(blocker / "out")
    code = main(["--input", SAMPLE, "--config", CONFIG, "--output-dir", out])
    assert code == 1
    assert "Ошибка записи результата" in capsys.readouterr().err


def test_cli_missing_input(tmp_path, capsys):
    code = main(["--input", str(tmp_path / "nope.jsonl"), "--config", CONFIG])
    assert code == 2
    assert "Ошибка чтения" in capsys.readouterr().err
