"""
Отвечает за создание трассы SQL-запросов.
"""

import json
import threading
import time
from contextlib import contextmanager


class Tracer:
    def __init__(self, path: str, run_id: str):
        """
        При создании открывает файл path в который будет записываться трасса.
        """
        self.run_id = run_id
        self.f = open(path, "w", encoding="utf-8")
        self.lock = threading.Lock()
        self.cnt = 0   #Счетчик событий
        self.t0 = time.perf_counter()   #Стартовое время

    def event(self, name: str, **fields):
        """
        Записывает событие в файл.
        """
        t = round(time.perf_counter() - self.t0, 6)
        with self.lock:
            self.cnt += 1
            rec = {"run_id": self.run_id, "seq": self.cnt, "t": t, "event": name, **fields}
            self.f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")

    def bind(self, session_id):
        """
        Создает свой SessionTracer для конкретной сессии
        """
        return SessionTracer(self, session_id)

    def close(self):
        """
        Закрывает файл
        """
        with self.lock:
            self.f.flush()
            self.f.close()


class SessionTracer:
    """Класс-обертка для транзакции. Выполняет SQL, записывает транзакции и возвращает результат."""

    def __init__(self, tracer: Tracer, session_id):
        self.tracer = tracer
        self.session_id = session_id
        self.tx = 0     # Счетчик транзакций
        self.step = 0   # Шаг внутри одной транзакции
        self.current_tx = None  # Текущая транзакция и None если вне её

    def event(self, name, **fields):
        self.tracer.event(name, session=self.session_id, **fields)

    @contextmanager
    def transaction(self, conn, abort: bool = False):
        tx = self.tx
        self.tx += 1
        self.step = 0
        self.current_tx = tx
        started = time.perf_counter()
        self.event("tx_begin", tx=tx, abort=abort)
        try:
            with conn.transaction(force_rollback=abort):
                yield conn
        except BaseException as e:
            code = getattr(e, "sqlstate", None)
            outcome = {"40P01": "deadlock", "40001": "serialization"}.get(code, "error")
            self.event("tx_end", tx=tx, outcome=outcome, sqlstate=code,
                       error=type(e).__name__,
                       duration_ms=round((time.perf_counter() - started) * 1000, 3))
            raise
        else:
            self.event("tx_end", tx=tx,
                       outcome="rollback" if abort else "commit",
                       duration_ms=round((time.perf_counter() - started) * 1000, 3))
        finally:
            self.current_tx = None

    def execute(self, conn, sql, params=None, **meta):
        tx = self.current_tx
        step = self.step
        self.step += 1
        self.event("step_start", tx=tx, step=step, sql=sql, params=params, **meta)
        started = time.perf_counter()
        try:
            result = conn.execute(sql, params)
        except BaseException as e:
            self.event("step_error", tx=tx, step=step,
                       duration_ms=round((time.perf_counter() - started) * 1000, 3),
                       sqlstate=getattr(e, "sqlstate", None), error=type(e).__name__)
            raise
        else:
            self.event("step_done", tx=tx, step=step,
                       duration_ms=round((time.perf_counter() - started) * 1000, 3))
            return result
