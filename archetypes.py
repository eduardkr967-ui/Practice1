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

    def __init__(self, spec: dict, rows: int, seed: int, hot_keys: list, stop: threading.Event, tracer, history=None, gate=None):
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

    def __init__(self, spec: dict, rows: int, seed: int, hot_keys: list, stop: threading.Event, tracer, history, gate):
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
        self.history = history
        self.gate = gate

        # Свой генератор у каждой сессии, что бы порядок работы потоков не влиял на то, какие ключи выберет сессия.
        self.rng = random.Random(f"{seed}-s-{self.id}-i")

        # Результаты
        self.committed = 0
        self.rolled_back = 0
        self.failed = 0
        self.deadlocks = 0
        self.update_ms: list[float] = []

    def execute(self, conn, keys: set[int], abort: bool, step: int):
        """
        Выполнение одной транзакции.
        """
        self.gate.get(self.id, step).wait()

        with self.tracer.transaction(conn, abort):
            conn.execute(f"SET TRANSACTION ISOLATION LEVEL {self.isolation}")
            step += 1

            for i, key in enumerate(keys):
                self.gate.get(self.id, step).wait()
                self.tracer.execute(
                    conn,
                    "UPDATE accounts SET balance = balance + 1 WHERE id = %s",
                    (key,),
                )
                step += 1

            self.gate.get(self.id, step).wait()

    def run(self):
        """
        Исполняет, идя по истории.
        """
        with db.get_db() as conn:
            step = 0
            for tx in self.history:
                if self.stop.is_set():
                    return

                started = time.perf_counter()
                keys, abort = tx["keys"], tx["abort"]

                try:
                    self.execute(conn, keys, abort, step)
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

                self.update_ms.append((time.perf_counter() - started) * 1000)
                step += 2 + len(tx["keys"])


ARCHETYPES = {
    "holder": LongReader,
    "writer": Updater,
}
