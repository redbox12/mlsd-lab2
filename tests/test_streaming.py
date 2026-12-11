import itertools

import pytest

from src.batch import batch_counts
from src.compare import to_dict
from src.streaming import StateBudgetExceeded, WindowCounter, run_stream
from tests.helpers import at, view

MODES = ["list", "buckets"]


def stream(events, mode="list", lateness=60):
    counter = WindowCounter(600, lateness, 60, mode)
    return to_dict(run_stream(events, counter)), counter


# Happy path


@pytest.mark.parametrize("mode", MODES)
def test_three_views_in_window(mode):
    events = [view("e1", "42", 1), view("e2", "42", 3), view("e3", "42", 5, 30)]
    result, counter = stream(events, mode)
    assert result[("42", at(10))] == 3
    assert result == batch_counts(events)


# Acceptance: порядок не влияет на результат


@pytest.mark.parametrize("mode", MODES)
def test_order_does_not_change_result(mode):
    # Разброс времени меньше allowed_lateness, поэтому опозданий нет.
    events = [
        view("e1", "42", 1, 0),
        view("e2", "42", 1, 20),
        view("e3", "7", 1, 40),
        view("e4", "42", 1, 50),
    ]
    expected, counter = stream(events, mode)
    for order in itertools.permutations(events):
        result, counter = stream(list(order), mode)
        assert result == expected


# Acceptance: повторы не удваивают счётчик


@pytest.mark.parametrize("mode", MODES)
def test_duplicates_do_not_double(mode):
    event = view("e1", "42", 1)
    result, counter = stream([event, event, event], mode)
    assert result[("42", at(5))] == 1
    assert counter.metrics["duplicates"] == 2
    assert counter.metrics["accepted_views"] == 1


# Acceptance: поздние события по policy


@pytest.mark.parametrize("mode", MODES)
def test_late_event_is_dropped_and_counted(mode):
    # После события 12:20 watermark = 12:19.
    events = [view("e1", "42", 20), view("late", "42", 18, 59)]
    result, counter = stream(events, mode)
    assert counter.metrics["late_dropped"] == 1
    assert ("42", at(19)) not in result


@pytest.mark.parametrize("mode", MODES)
def test_event_exactly_at_watermark_is_accepted(mode):
    # Boundary: время события равно watermark, это ещё не опоздание.
    events = [view("e1", "42", 20), view("edge", "7", 19)]
    result, counter = stream(events, mode)
    assert counter.metrics["late_dropped"] == 0
    assert result[("7", at(19))] == 1


def test_late_event_within_lateness_is_counted():
    events = [view("e1", "42", 20), view("e0", "42", 19, 30)]
    result, counter = stream(events)
    assert result[("42", at(20))] == 2


# Boundary: границы окна (T - 10 минут, T]


@pytest.mark.parametrize("mode", MODES)
def test_window_borders(mode):
    events = [view("e1", "42", 0)]
    result, counter = stream(events, mode)
    # Событие в 12:00 входит в окна с концом 12:00 ... 12:09.
    assert result[("42", at(0))] == 1
    assert result[("42", at(9))] == 1
    # В окно с концом 12:10 оно уже не входит: левая граница открыта.
    assert ("42", at(10)) not in result
    assert len(result) == 10


def test_event_between_steps():
    # 12:00:30 попадает в окна 12:01 ... 12:10.
    result, counter = stream([view("e1", "42", 0, 30)])
    assert ("42", at(0)) not in result
    assert result[("42", at(10))] == 1
    assert ("42", at(11)) not in result


# Результат выдаётся только после watermark


def test_result_waits_for_watermark():
    counter = WindowCounter(600, 60, 60)
    assert counter.process(view("e1", "42", 1)) == []
    # watermark = 12:01, окно 12:01 ещё не закрыто.
    assert counter.process(view("e2", "42", 2)) == []
    # watermark = 12:01:30 > 12:01, окно 12:01 готово.
    ready = counter.process(view("e3", "42", 2, 30))
    assert ready == [("42", at(1), 1)]


def test_other_event_types_are_ignored():
    events = [view("c1", "42", 1, event_type="click"), view("e1", "42", 1)]
    result, counter = stream(events)
    assert result[("42", at(1))] == 1
    assert counter.metrics["ignored_type"] == 1


# Acceptance: state очищается


@pytest.mark.parametrize("mode", MODES)
def test_state_is_evicted_when_watermark_moves(mode):
    counter = WindowCounter(600, 60, 60, mode)
    counter.process(view("e1", "old", 0))
    counter.process(view("e2", "old", 1))
    assert counter.entries == 2
    # Через час старые события никому не нужны.
    counter.process(view("e3", "new", 60))
    assert "old" not in counter.state
    assert "e1" not in counter.seen
    assert "e2" not in counter.seen
    assert counter.entries == 1


@pytest.mark.parametrize("mode", MODES)
def test_state_is_empty_after_flush(mode):
    events = [view("e1", "42", 1), view("e2", "7", 3), view("e3", "42", 30)]
    result, counter = stream(events, mode)
    assert counter.state == {}
    assert counter.seen == {}
    assert counter.entries == 0


# Failure path: превышение бюджета памяти


def test_state_budget_exceeded_keeps_state_unchanged():
    counter = WindowCounter(600, 60, 60, "list", max_state_entries=2)
    counter.process(view("e1", "a", 1))
    counter.process(view("e2", "b", 1))
    with pytest.raises(StateBudgetExceeded):
        counter.process(view("e3", "c", 1))
    assert counter.metrics["budget_exceeded"] == 1
    assert counter.entries == 2
    assert "c" not in counter.state
    assert "e3" not in counter.seen
    # Повтор уже принятого события не требует места и проходит.
    counter.process(view("e1", "a", 1))
    assert counter.metrics["duplicates"] == 1


def test_buckets_same_minute_does_not_use_budget():
    counter = WindowCounter(600, 60, 60, "buckets", max_state_entries=1)
    counter.process(view("e1", "a", 1, 10))
    counter.process(view("e2", "a", 1, 20))
    assert counter.entries == 1


def test_bad_config_is_rejected():
    with pytest.raises(ValueError):
        WindowCounter(600, 60, 70)
    with pytest.raises(ValueError):
        WindowCounter(600, 60, 60, "tree")
