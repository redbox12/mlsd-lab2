import pytest

from src.batch import batch_counts
from src.benchmark import measure_stream, percentile, summarize
from src.compare import compare, to_dict
from src.pipeline import run_all
from src.storage import read_lines
from src.streaming import WindowCounter
from tests.helpers import at, view
from tests.test_failures import CONFIG, SAMPLE
from src.storage import load_json


def test_sample_matches_picture_from_task():
    # Один товар, момент 12:10: три уникальных просмотра в batch и в потоке.
    result = run_all(read_lines(SAMPLE), load_json(CONFIG))
    assert result["batch_policy"][("42", at(10))] == 3
    assert result["stream"][("42", at(10))] == 3
    assert result["stream_vs_batch_policy"]["equal"]
    # Без policy позднее событие e6 (12:10) тоже попадает в окно.
    assert result["batch_all"][("42", at(10))] == 4


def test_batch_without_policy_keeps_late_events():
    events = [view("e1", "42", 20), view("late", "42", 10)]
    with_policy = batch_counts(events, apply_policy=True)
    without_policy = batch_counts(events, apply_policy=False)
    assert ("42", at(10)) not in with_policy
    assert without_policy[("42", at(10))] == 1


def test_batch_empty():
    assert batch_counts([]) == {}


def test_compare_finds_differences():
    report = compare(
        {("a", 1): 1, ("b", 1): 2}, {("a", 1): 1, ("b", 1): 3, ("c", 1): 1}
    )
    assert report["matched"] == 1
    assert report["mismatched"] == 1
    assert report["only_actual"] == 1
    assert not report["equal"]


def test_window_emitted_twice_is_an_error():
    with pytest.raises(ValueError):
        to_dict([("a", 1, 1), ("a", 1, 1)])


class FakeClock:
    """Фейковые часы: каждый вызов на 1000 нс позже предыдущего."""

    def __init__(self):
        self.now = 0

    def __call__(self):
        self.now = self.now + 1000
        return self.now


def test_measure_stream_with_fake_clock():
    events = [view("e1", "42", 1), view("e2", "42", 2), view("e3", "42", 3)]
    results, latencies, flush_ns = measure_stream(events, WindowCounter(), FakeClock())
    assert latencies == [1000, 1000, 1000]
    assert flush_ns == 1000
    summary = summarize(latencies, flush_ns, 3)
    assert summary["p99_us"] == 1.0
    assert summary["throughput_eps"] == 750000.0


def test_percentile_nearest_rank():
    values = list(range(1, 101))
    assert percentile(values, 50) == 50
    assert percentile(values, 95) == 95
    assert percentile(values, 99) == 99
    assert percentile([], 99) == 0.0
