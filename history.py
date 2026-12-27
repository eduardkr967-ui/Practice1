"""
Создает историю переплетений
"""

import json
import random
import time
from pathlib import Path
from threading import Event

def sample_transaction(rng, ops, hot_share, rollback_share, hot_keys, rows):
    """
        Определяет особенности следующей транзакции:
        Берется ли строка из hot_keys или нет,
        Решает, нужен ли строке откат (abort).
    """
    n = rng.randint(*ops)
    keys = []
    while len(keys) < n:
        if rng.random() < hot_share:
            k = rng.choice(hot_keys)
        else:
            k = rng.randint(1, rows)
        keys.append(k)
    abort = rng.random() < rollback_share
    return keys, abort

def build_session_history(spec, config, seed, hot_keys):
    """
        Создает историю для конкретной пишущей сессии.
    """
    rng = random.Random(f"{seed}-s-{spec['id']}-i")
    interval = 1.0 / spec["rate"]
    think_l, think_r = spec["think_ms"]

    steps = []  # Шаги
    txs = []  # Транзакции
    idx = 0  # Счетчик шагов
    tx = 0  # Счетчик транзакций
    next_start = float(spec["start_sec"])

    while next_start < spec["end_sec"]:
        keys, abort = sample_transaction(
            rng, spec["ops"], spec["hot_share"], spec["rollback_share"],
            hot_keys, config["rows"])
        txs.append({"keys": keys, "abort": abort})

        t = next_start
        steps.append({"session": spec["id"], "idx": idx, "tx": tx, "op": "begin", "abort": abort, "t_ms": round(t * 1000)})
        idx += 1

        for i, key in enumerate(keys):
            if i and think_r > 0:
                t += rng.uniform(think_l, think_r) / 1000
            steps.append({"session": spec["id"], "idx": idx, "tx": tx, "op": "update", "key": key, "t_ms": round(t * 1000)})
            idx += 1

        steps.append({"session": spec["id"], "idx": idx, "tx": tx, "op": "end", "abort": abort, "t_ms": round(t * 1000)});
        idx += 1

        tx += 1
        next_start += interval
        if next_start < t:
            next_start = t

    return {"session": spec["id"], "transactions": txs, "steps": steps}

def build_history(seed, config, hot_keys, plan):
    """
        Комбинирует историю для всех пишущих сессий.
    """
    writer_specs = [s for s in plan["sessions"] if s["role"] == "writer"]
    sessions_histories = [build_session_history(s, config, seed, hot_keys) for s in writer_specs]

    rng = random.Random(f"{seed}-hist-merge")
    priority = {s["id"]: rng.random() for s in writer_specs}

    steps = []
    for h in sessions_histories:
        for st in h["steps"]:
            steps.append(st)
    steps.sort(key=lambda st: (st["t_ms"], priority[st["session"]], st["idx"]))

    return {
        "seed": seed,
        "sessions": writer_specs,
        "sessions_histories": sessions_histories,
        "transactions": {str(h["session"]): h["transactions"] for h in sessions_histories},
        "steps": steps,
    }

def save_history(history, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(history, ensure_ascii=False, indent=2), encoding="utf-8")


class Gate:
    """Класс, дающий пошаговые разрешения на шаги."""
    def __init__(self):
        self.events = {}

    def get(self, sid, idx):
        return self.events.setdefault((sid, idx), Event())

    def allow(self, sid, idx):
        self.get(sid, idx).set()


def drive(gate, steps, start_time, pause_ms=0, tracer=None):
    """Координатор: выдаёт разрешения в порядке истории, не раньше их планового времени."""
    for st in steps:
        delay = start_time + st["t_ms"] / 1000 - time.monotonic()
        if delay > 0:
            time.sleep(delay)

        gate.allow(st["session"], st["idx"])
        if tracer is not None:
            tracer.event("grant", session=st["session"], idx=st["idx"],
                         tx=st["tx"], op=st["op"])
        if pause_ms:
            time.sleep(pause_ms / 1000)

