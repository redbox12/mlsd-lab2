from src.timeutil import ceil_to_step

CHECKPOINT_VERSION = 1


class StateBudgetExceeded(Exception):
    """State вырос бы больше разрешённого размера."""


class WindowCounter:
    """Потоковый счётчик просмотров товара за последние window_seconds.

    Окно для момента расчёта T: (T - window, T], левая граница не входит.
    Моменты расчёта T идут по сетке step_seconds.
    Watermark = максимальное время события - allowed_lateness.
    Событие со временем меньше watermark считается поздним и не учитывается.
    Результат для T выдаётся, когда watermark стал больше T.

    state_mode:
      list    - для товара хранится список времён событий;
      buckets - для товара хранится число событий в каждой минутной корзине.
    """

    def __init__(
        self,
        window_seconds=600,
        allowed_lateness=60,
        step_seconds=60,
        state_mode="buckets",
        max_state_entries=None,
    ):
        if window_seconds <= 0 or step_seconds <= 0 or allowed_lateness < 0:
            raise ValueError("параметры окна должны быть положительными")
        if window_seconds % step_seconds != 0:
            raise ValueError("window_seconds должен делиться на step_seconds")
        if state_mode != "list" and state_mode != "buckets":
            raise ValueError("state_mode: list или buckets")

        self.window = window_seconds * 1000
        self.lateness = allowed_lateness * 1000
        self.step = step_seconds * 1000
        self.state_mode = state_mode
        self.max_state_entries = max_state_entries

        # item_id: список времён (list) или словарь корзина: число (buckets)
        self.state = {}
        # event_id принятых просмотров: время события
        self.seen = {}
        self.max_event_time = None
        self.next_emit = None
        self.entries = 0
        self.metrics = {
            "processed": 0,
            "accepted_views": 0,
            "ignored_type": 0,
            "duplicates": 0,
            "late_dropped": 0,
            "emitted": 0,
            "evicted_entries": 0,
            "evicted_ids": 0,
            "budget_exceeded": 0,
            "peak_state_entries": 0,
        }

    def watermark(self):
        if self.max_event_time is None:
            return None
        return self.max_event_time - self.lateness

    def process(self, event):
        """Обрабатывает одно событие.

        Возвращает список готовых результатов (item_id, window_end_ms, views).
        """
        event_time = event["event_time"]
        watermark = self.watermark()

        # Позднее событие не учитываем, но считаем в метрике.
        if watermark is not None and event_time < watermark:
            self.metrics["processed"] = self.metrics["processed"] + 1
            self.metrics["late_dropped"] = self.metrics["late_dropped"] + 1
            return []

        is_view = event["event_type"] == "view"
        is_duplicate = False
        if is_view and event["event_id"] in self.seen:
            is_duplicate = True

        # Бюджет проверяем до изменения state, чтобы не испортить его.
        if is_view and not is_duplicate:
            if self.would_exceed_budget(event["item_id"], event_time):
                self.metrics["budget_exceeded"] = self.metrics["budget_exceeded"] + 1
                raise StateBudgetExceeded(
                    "state превысил бюджет " + str(self.max_state_entries)
                )

        self.metrics["processed"] = self.metrics["processed"] + 1

        if self.max_event_time is None:
            # Раньше этой отметки принятых событий быть не может.
            self.next_emit = ceil_to_step(event_time - self.lateness, self.step)
            self.max_event_time = event_time
        elif event_time > self.max_event_time:
            self.max_event_time = event_time

        if not is_view:
            self.metrics["ignored_type"] = self.metrics["ignored_type"] + 1
        elif is_duplicate:
            self.metrics["duplicates"] = self.metrics["duplicates"] + 1
        else:
            self.seen[event["event_id"]] = event_time
            self.add_to_state(event["item_id"], event_time)
            self.metrics["accepted_views"] = self.metrics["accepted_views"] + 1

        return self.emit_ready()

    def flush(self):
        """Конец потока: выдаёт все оставшиеся окна и очищает state."""
        results = []
        while len(self.state) > 0:
            self.emit_one(self.next_emit, results)
            self.next_emit = self.next_emit + self.step
        self.metrics["evicted_ids"] = self.metrics["evicted_ids"] + len(self.seen)
        self.seen = {}
        return results

    def bucket_of(self, event_time):
        # Первый момент расчёта T, в окно которого попадает событие.
        return ceil_to_step(event_time, self.step)

    def would_exceed_budget(self, item_id, event_time):
        if self.max_state_entries is None:
            return False
        # Быстрый путь: место точно есть.
        if self.entries + 1 <= self.max_state_entries:
            return False
        new_entry = True
        if self.state_mode == "buckets" and item_id in self.state:
            if self.bucket_of(event_time) in self.state[item_id]:
                new_entry = False
        if new_entry and self.entries + 1 > self.max_state_entries:
            return True
        return False

    def add_to_state(self, item_id, event_time):
        if self.state_mode == "list":
            if item_id not in self.state:
                self.state[item_id] = []
            self.state[item_id].append(event_time)
            self.entries = self.entries + 1
        else:
            if item_id not in self.state:
                self.state[item_id] = {}
            buckets = self.state[item_id]
            bucket = self.bucket_of(event_time)
            if bucket in buckets:
                buckets[bucket] = buckets[bucket] + 1
            else:
                buckets[bucket] = 1
                self.entries = self.entries + 1
        if self.entries > self.metrics["peak_state_entries"]:
            self.metrics["peak_state_entries"] = self.entries

    def emit_ready(self):
        # Выдаём все окна, которые watermark уже закрыл.
        results = []
        watermark = self.watermark()
        advanced = False
        while watermark > self.next_emit:
            advanced = True
            if len(self.state) == 0:
                # Пустой state: окна до watermark пустые, их пропускаем.
                self.next_emit = ceil_to_step(watermark, self.step)
                break
            self.emit_one(self.next_emit, results)
            self.next_emit = self.next_emit + self.step
        if advanced:
            self.evict_seen(watermark)
        return results

    def emit_one(self, window_end, results):
        items = list(self.state.keys())
        items.sort()
        for item_id in items:
            views = self.count(item_id, window_end)
            if views > 0:
                results.append((item_id, window_end, views))
                self.metrics["emitted"] = self.metrics["emitted"] + 1
        # Следующему окну нужны только события новее этой границы.
        self.evict(window_end + self.step - self.window)

    def count(self, item_id, window_end):
        window_start = window_end - self.window
        total = 0
        if self.state_mode == "list":
            for event_time in self.state[item_id]:
                if event_time > window_start and event_time <= window_end:
                    total = total + 1
        else:
            buckets = self.state[item_id]
            bucket = window_start + self.step
            while bucket <= window_end:
                if bucket in buckets:
                    total = total + buckets[bucket]
                bucket = bucket + self.step
        return total

    def evict(self, border):
        # Удаляем из state всё, что не старше border.
        empty_items = []
        for item_id in self.state:
            if self.state_mode == "list":
                kept = []
                for event_time in self.state[item_id]:
                    if event_time > border:
                        kept.append(event_time)
                removed = len(self.state[item_id]) - len(kept)
                self.state[item_id] = kept
            else:
                buckets = self.state[item_id]
                old = []
                for bucket in buckets:
                    if bucket <= border:
                        old.append(bucket)
                for bucket in old:
                    del buckets[bucket]
                removed = len(old)
            self.entries = self.entries - removed
            self.metrics["evicted_entries"] = self.metrics["evicted_entries"] + removed
            if len(self.state[item_id]) == 0:
                empty_items.append(item_id)
        for item_id in empty_items:
            del self.state[item_id]

    def evict_seen(self, watermark):
        # Повтор события старше watermark и так будет отброшен как поздний.
        old = []
        for event_id in self.seen:
            if self.seen[event_id] < watermark:
                old.append(event_id)
        for event_id in old:
            del self.seen[event_id]
        self.metrics["evicted_ids"] = self.metrics["evicted_ids"] + len(old)

    def to_checkpoint(self):
        """Состояние в виде словаря, который можно сохранить в JSON."""
        state = {}
        for item_id in self.state:
            if self.state_mode == "list":
                state[item_id] = list(self.state[item_id])
            else:
                buckets = {}
                for bucket in self.state[item_id]:
                    buckets[str(bucket)] = self.state[item_id][bucket]
                state[item_id] = buckets
        return {
            "version": CHECKPOINT_VERSION,
            "config": {
                "window_seconds": self.window // 1000,
                "allowed_lateness": self.lateness // 1000,
                "step_seconds": self.step // 1000,
                "state_mode": self.state_mode,
                "max_state_entries": self.max_state_entries,
            },
            "state": state,
            "seen": dict(self.seen),
            "max_event_time": self.max_event_time,
            "next_emit": self.next_emit,
            "entries": self.entries,
            "metrics": dict(self.metrics),
        }

    @staticmethod
    def from_checkpoint(data):
        if data.get("version") != CHECKPOINT_VERSION:
            raise ValueError("неизвестная версия checkpoint")
        config = data["config"]
        counter = WindowCounter(
            window_seconds=config["window_seconds"],
            allowed_lateness=config["allowed_lateness"],
            step_seconds=config["step_seconds"],
            state_mode=config["state_mode"],
            max_state_entries=config["max_state_entries"],
        )
        for item_id in data["state"]:
            value = data["state"][item_id]
            if counter.state_mode == "list":
                counter.state[item_id] = list(value)
            else:
                buckets = {}
                for bucket in value:
                    buckets[int(bucket)] = value[bucket]
                counter.state[item_id] = buckets
        counter.seen = dict(data["seen"])
        counter.max_event_time = data["max_event_time"]
        counter.next_emit = data["next_emit"]
        counter.entries = data["entries"]
        counter.metrics = dict(data["metrics"])
        return counter


def run_stream(events, counter):
    """Прогоняет события через счётчик. Возвращает все результаты."""
    results = []
    for event in events:
        part = counter.process(event)
        for row in part:
            results.append(row)
    for row in counter.flush():
        results.append(row)
    return results
