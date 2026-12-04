r"""
generator.py
Строит план эксперимента по конфигу.

build_plan(...) возвращает dict, который сохраняется в JSON.

Сессии создаются по этому плану.
"""

import argparse
import json
import random
from pathlib import Path

ISOLATION_LEVELS = {"READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"}


def pick(rng: random.Random, bounds, name: str):
    """Случайное значение из диапазона [a, b]: целое, если оба конца целые."""
    l, r = bounds
    if l > r:
        raise ValueError(f"{name}: начало диапазона больше конца: {bounds}")
    if isinstance(l, int) and isinstance(r, int):
        return rng.randint(l, r)
    return round(rng.uniform(l, r), 3)


def check_isolation(role: str, spec: dict) -> str:
    isolation = str(spec["isolation"]).upper()
    if isolation not in ISOLATION_LEVELS:
        raise ValueError(f"{role}: неизвестный уровень изоляции '{spec['isolation']}'")
    return isolation


def build_plan(seed: int, rows: int, duration: float, hot_keys: list, writers: dict, holders: dict) -> dict:
    """
    Для каждой сессии выбирает свои параметры из диапазонов конфига.
    """

    # Проверка конфига на правильность
    for param in ("hot_share", "rollback_share"):
        l, r = writers[param]
        if not 0 <= l <= r <= 1:
            raise ValueError(f"writers.{param} должен быть в пределах от 0 до 1: {writers[param]}")
    if writers["ops"][0] < 1:
        raise ValueError("writers.ops должен быть натуральным числом больше 0")
    if writers["rate"][0] <= 0:
        raise ValueError("writers.rate должен быть больше 0")
    if not 1 <= len(hot_keys) <= rows:
        raise ValueError("hot_key_count должен быть от 1 до rows")
    if writers["start_sec"][1] >= duration:
        raise ValueError(f"writers: start_sec должен быть меньше duration_sec")
    if holders["start_sec"][1] >= duration:
        raise ValueError(f"holders: start_sec должен быть меньше duration_sec")

    writer_isolation = check_isolation("writers", writers)
    holder_isolation = check_isolation("holders", holders)

    sessions = []

    # Генерация плана для писателей
    for i in range(writers["count"]):
        rng = random.Random(f"{seed}-plan-w-{i}")
        sessions.append({
            "id": len(sessions),
            "role": "writer",
            "start_sec": pick(rng, writers["start_sec"], "writers.start_sec"),
            "end_sec": duration,
            "rate": pick(rng, writers["rate"], "writers.rate"),
            "hot_share": pick(rng, writers["hot_share"], "writers.hot_share"),
            "rollback_share": pick(rng, writers["rollback_share"], "writers.rollback_share"),
            "ops": list(writers["ops"]),
            "think_ms": list(writers["think_ms"]),
            "isolation": writer_isolation,
        })

    # Генерация плана для держателей
    for i in range(holders["count"]):
        rng = random.Random(f"{seed}-plan-h-{i}")
        start = pick(rng, holders["start_sec"], "holders.start_sec")
        hold = pick(rng, holders["hold_sec"], "holders.hold_sec")
        sessions.append({
            "id": len(sessions),
            "role": "holder",
            "start_sec": start,
            "hold_sec": min(hold, duration - start),
            "isolation": holder_isolation,
        })

    return {
        "seed": seed,
        "rows": rows,
        "duration_sec": duration,
        "hot_keys": hot_keys,
        "sessions": sessions,
    }


def save_plan(plan: dict, path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(plan, ensure_ascii=False, indent=2), encoding="utf-8")


#####################

def print_plan(plan: dict) -> None:
    print(
        f"seed={plan['seed']}, rows={plan['rows']}, duration={plan['duration_sec']} с, hot keys count={len(plan['hot_keys'])}")
    for s in plan["sessions"]:
        if s["role"] == "writer":
            print(
                f"  [{s['id']}] writer  с {s['start_sec']:>5} с  rate={s['rate']:<3} hot={s['hot_share']:<5} rollback={s['rollback_share']:<5} {s['isolation']}")
        else:
            print(
                f"  [{s['id']}] holder  с {s['start_sec']:>5} с  держит {s['hold_sec']} с (до {round(s['start_sec'] + s['hold_sec'], 1)} с)  {s['isolation']}")


# Для того что бы протестировать генератор отдельно от runner.py

if __name__ == "__main__":
    import yaml

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--out", default=None)
    args = parser.parse_args()

    with open(args.config, encoding="utf-8") as f:
        config = yaml.safe_load(f)

    seed, rows = config["seed"], config["rows"]
    hot_keys = random.Random(f"{seed}-hk").sample(range(1, rows + 1), config["hot_key_count"])

    plan = build_plan(seed, rows, config["duration_sec"], hot_keys, config["writers"], config["holders"])
    print_plan(plan)

    out = args.out or f"plans/{Path(args.config).stem}_plan.json"
    save_plan(plan, out)
    print(f"[plan] записан {out}")
