class SinkError(Exception):
    """Внешнее хранилище результатов не ответило или упало."""


class SinkUnavailable(Exception):
    """Все попытки записи не удались. results можно отправить позже."""

    def __init__(self, message, results):
        Exception.__init__(self, message)
        self.results = results


class DictSink:
    """Хранилище результатов в памяти.

    Запись по ключу (item_id, window_end): повторная запись того же окна
    перезаписывает значение, поэтому retry не создаёт дублей.
    """

    def __init__(self):
        self.rows = {}

    def write(self, results):
        for row in results:
            self.rows[(row[0], row[1])] = row[2]


def deliver(sink, results, metrics, max_attempts=3):
    """Пишет результаты в sink с повторами при SinkError."""
    attempt = 0
    while True:
        attempt = attempt + 1
        try:
            sink.write(results)
            return attempt
        except SinkError as error:
            metrics["sink_errors"] = metrics.get("sink_errors", 0) + 1
            if attempt >= max_attempts:
                metrics["sink_failed_batches"] = (
                    metrics.get("sink_failed_batches", 0) + 1
                )
                raise SinkUnavailable(
                    "sink недоступен после " + str(attempt) + " попыток: " + str(error),
                    results,
                ) from error
