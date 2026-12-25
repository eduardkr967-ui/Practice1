import random
import threading
import time
from dataclasses import dataclass
from psycopg import errors

import db_base as db


ISOLATION_LEVELS = {"READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"}

def check_isolation(spec: dict) -> str:
    isolation = spec["isolation"].upper()
    if isolation not in ISOLATION_LEVELS:
        raise ValueError(f"Неизвестный уровень изоляции: {isolation}")
    return isolation

class LongReader:
    """
    Открывает снимок и держит транзакцию открытой.
    """

    def __init__(self, spec: dict, rows: int, seed: int, hot_keys: list, stop: threading.Event, tracer):
        self.start_sec = spec["start_sec"]
        self.duration = spec["hold_sec"]
        self.isolation = spec["isolation"].upper()
        if self.isolation not in ISOLATION_LEVELS:
            raise ValueError(f"Неизвестный уровень изоляции: {self.isolation}")
        self.stop = stop
        self.tracer = tracer

    def run(self):
        with db.get_db() as conn:
            if self.stop.wait(self.start_sec):
                return
            self.tracer.event("holder_start")
            with self.tracer.transaction(conn):
                conn.execute(f"SET TRANSACTION ISOLATION LEVEL {self.isolation}")
                self.tracer.execute(conn, "SELECT * FROM accounts LIMIT 1").fetchone()
                self.tracer.event("holder_snapshot")
                self.stop.wait(self.duration)
            self.tracer.event("holder_end")


class Updater:
    """
    Одна пишущая сессия.
    """

    def __init__(self, spec: dict, rows: int, seed: int, hot_keys: list, stop: threading.Event, tracer):
        """
        spec: Данные о сценарии
        rows: Число строк в таблице
        seed: seed, используемый для случайности
        hot_keys: Набор горячих ключей
        """
        self.id = spec["id"]
        self.start_sec = spec["start_sec"]
        self.end_sec = spec["end_sec"]
        self.rate = spec["rate"]
        self.ops = spec["ops"]
        self.think_ms = spec["think_ms"]
        self.hot_share = spec["hot_share"]
        self.rollback_share = spec["rollback_share"]
        self.isolation = check_isolation(spec)

        self.rows = rows
        self.hot_keys = hot_keys
        self.stop = stop
        self.tracer = tracer

        # Свой генератор у каждой сессии, что бы порядок работы потоков не влиял на то, какие ключи выберет сессия.
        self.rng = random.Random(f"{seed}-s-{self.id}-i")

        # Результаты
        self.committed = 0
        self.rolled_back = 0
        self.failed = 0
        self.deadlocks = 0
        self.think_transaction = 0.0  # Для определения того сколько транзакция просто ждала
        self.update_ms: list[float] = []

    def next_transaction(self) -> tuple[set[int], bool]:
        """
        Определяет особенности следующей транзакции:
        Берется ли строка из hot_keys или нет,
        Решает, нужен ли строке откат (abort).
        """
        n = self.rng.randint(*self.ops)
        keys: set[int] = set()

        while len(keys) < n:
            if self.rng.random() < self.hot_share:
                keys.add(self.rng.choice(self.hot_keys))
            else:
                keys.add(self.rng.randint(1, self.rows))
        abort = self.rng.random() < self.rollback_share

        return keys, abort

    def execute(self, conn, keys: set[int], abort: bool):
        """
        Выполнение одной транзакции.
        """
        with self.tracer.transaction(conn, abort):
            conn.execute(f"SET TRANSACTION ISOLATION LEVEL {self.isolation}")

            for i, key in enumerate(keys):
                if i and self.think_ms[1] > 0:
                    pause = self.rng.uniform(*self.think_ms) / 1000
                    self.think_transaction += pause
                    self.stop.wait(pause)

                self.tracer.execute(
                    conn,
                    "UPDATE accounts SET balance = balance + 1 WHERE id = %s",
                    (key,),
                )

    def run(self):
        with db.get_db() as conn:
            t0 = time.perf_counter()
            if self.stop.wait(self.start_sec):
                return
            deadline = t0 + self.end_sec
            interval = 1.0 / self.rate
            next_start = time.perf_counter()

            while not self.stop.is_set() and time.perf_counter() < deadline:
                keys, abort = self.next_transaction()

                self.think_transaction = 0.0
                started = time.perf_counter()

                # Определяем исход транзакции
                try:
                    self.execute(conn, keys, abort)
                except errors.DeadlockDetected:
                    self.deadlocks += 1
                    self.failed += 1
                except errors.SerializationFailure:
                    self.failed += 1
                else:
                    if abort:
                        self.rolled_back += 1
                    else:
                        self.committed += 1

                self.update_ms.append((time.perf_counter() - started - self.think_transaction) * 1000)

                # Ждем интервал или идет сразу если опаздываем
                next_start += interval
                delay = next_start - time.perf_counter()
                if delay > 0:
                    self.stop.wait(delay)
                else:
                    next_start = time.perf_counter()


ARCHETYPES = {
    "holder": LongReader,
    "writer": Updater,
}
