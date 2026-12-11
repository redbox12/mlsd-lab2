from hypothesis import given, settings
from hypothesis import strategies as st

from src.batch import batch_counts
from src.compare import to_dict
from src.streaming import WindowCounter, run_stream
from tests.helpers import BASE

# Случайные события: товар, сдвиг времени в секундах, тип.
event_parts = st.tuples(
    st.sampled_from(["a", "b", "c"]),
    st.integers(min_value=0, max_value=1800),
    st.sampled_from(["view", "view", "view", "click"]),
)


def build_events(parts, duplicate_indexes):
    events = []
    for index in range(len(parts)):
        item_id, offset, event_type = parts[index]
        events.append(
            {
                "event_id": "e" + str(index),
                "item_id": item_id,
                "event_type": event_type,
                "event_time": BASE + offset * 1000,
            }
        )
    # Повтор это точная копия события.
    for index in duplicate_indexes:
        if index < len(events):
            events.append(dict(events[index]))
    return events


@settings(max_examples=200, deadline=None)
@given(
    parts=st.lists(event_parts, max_size=30),
    duplicates=st.lists(st.integers(min_value=0, max_value=29), max_size=5),
    mode=st.sampled_from(["list", "buckets"]),
    lateness=st.sampled_from([0, 60, 300]),
    data=st.data(),
)
def test_stream_equals_batch_for_any_order(parts, duplicates, mode, lateness, data):
    events = build_events(parts, duplicates)
    order = data.draw(st.permutations(events))
    counter = WindowCounter(600, lateness, 60, mode)
    stream = to_dict(run_stream(order, counter))
    assert stream == batch_counts(order, 600, lateness, 60, apply_policy=True)
    assert counter.entries == 0


@settings(max_examples=100, deadline=None)
@given(parts=st.lists(event_parts, max_size=30), data=st.data())
def test_large_lateness_makes_order_irrelevant(parts, data):
    # Если допуск больше всего разброса, опозданий нет и порядок не важен.
    events = build_events(parts, [])
    order = data.draw(st.permutations(events))
    stream = to_dict(run_stream(order, WindowCounter(600, 3600, 60)))
    assert stream == batch_counts(events, 600, 3600, 60, apply_policy=False)
