r"""
    Основной файл.

    Запуск: py -3.15 runner.py --config .\scenarios\main.yaml
"""

import argparse
import csv
import statistics
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
import random

import yaml
import json

import db_base as db
import generator as gen
from archetypes import ARCHETYPES, Updater
from graph import build_graphs
from trace import Tracer
from history import build_history, save_history, Gate, drive

METRIC_FIELDS = [
    "n_live_tup", "n_dead_tup", "n_tup_upd", "n_tup_hot_upd",
    "autovacuum_count", "vacuum_count",
    "table_size_bytes", "index_size_bytes", "lock_waiters",
]
FIELDS = ["elapsed_sec", "phase", "committed", "rolled_back", "failed", "deadlocks", *METRIC_FIELDS]


def collect_metrics(conn) -> dict:
    row = conn.execute("""
        SELECT n_live_tup, n_dead_tup, n_tup_upd, n_tup_hot_upd,
               autovacuum_count, vacuum_count,
               pg_relation_size(relid),
               pg_indexes_size(relid),
               (SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock')
        FROM pg_stat_user_tables
        WHERE relid = 'accounts'::regclass
    """).fetchone()
    return dict(zip(METRIC_FIELDS, row))


def percentile(values: list[float], p: int) -> float | None:
    if len(values) < 2:
        return None
    return round(statistics.quantiles(values, n=100)[p - 1], 3)


if __name__ == "__main__":
    ##################
    ####  PATHS  #####
    ##################

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--output", default=None)
    args = parser.parse_args()

    config_path = args.config
    if args.output:
        output_path = args.output
    else:
        stem = Path(args.config).stem
        output_path = f"results/{stem}_{datetime.now():%Y%m%d_%H%M%S}.csv"

    ####################
    ####LOAD CONFIG ####
    ####################

    with open(config_path, encoding="utf-8") as f:
        config = yaml.safe_load(f)

    scenario = config["scenario"]
    seed = config["seed"]
    rows = config["rows"]
    duration = config["duration_sec"]
    cooldown = config["cooldown_sec"]
    hot_keys = random.Random(f"{seed}-hk").sample(range(1, rows + 1), config["hot_key_count"])

    writers = config["writers"]
    holders = config["holders"]

    plan = gen.build_plan(seed, rows, duration, hot_keys, writers, holders)
    gen.save_plan(plan, f"plans/plan_{datetime.now():%Y%m%d_%H%M%S}.json")

    # Создаем spec для каждой из параллельных сессий
    specs = [s for s in plan["sessions"]]

    # Инициализация истории
    history = build_history(seed, config, hot_keys, plan)
    save_history(history, f"plans/history_{datetime.now():%Y%m%d_%H%M%S}.json")
    gate = Gate()

    # Инициализация трассы
    trace_path = Path(output_path).with_suffix(".trace.jsonl")
    trace_path.parent.mkdir(parents=True, exist_ok=True)
    tracer = Tracer(str(trace_path), run_id=Path(output_path).stem)

    stop = threading.Event()
    sessions = [
        ARCHETYPES[spec["role"]](spec, rows, seed, hot_keys, stop,
                                 tracer=tracer.bind(spec["id"]),
                                 history=history["transactions"].get(str(spec["id"])),
                                 gate=gate,
                                 )
        for spec in specs
    ]
    writers = [s for s in sessions if isinstance(s, Updater)]

    ########################
    ####VACUUM SETTINGS ####
    ########################

    av_cfg = config.get("autovacuum", {})
    av_mode = str(av_cfg.get("mode", "default")).lower()
    if av_mode not in {"default", "manual", "off"}:
        raise ValueError("autovacuum.mode: допустимо default | manual | off")

    vacuum_schedule = sorted(float(t) for t in av_cfg.get("manual_vacuum_at_sec", []))
    if av_mode == "manual" and not vacuum_schedule:
        raise ValueError("autovacuum.manual_vacuum_at_sec: пуст при установленном mode = manual")

    ######################
    ####LOAD DATABASE ####
    ######################

    service = db.connect_service()
    service.execute("CREATE EXTENSION IF NOT EXISTS pgstattuple")  # Точный подсчет мёртвых версий
    db.reset_db(service)
    db.init_db(service, rows)
    if av_mode in {"manual", "off"}:  # Убираем неконтролируемый autovacuum
        service.execute("ALTER TABLE accounts SET (autovacuum_enabled = false)")
    settings = db.get_settings(service)
    db.connect_db(size=len(sessions))

    #######################
    ####RUN SCENARIOUS ####
    #######################

    tracer.event("run_start", seed=seed, sessions=len(specs), config=config)

    print(f"[run] scenario={scenario} seed={seed} rows={rows} sessions={len(sessions)}")
    print(f"[run] PostgreSQL {settings['server_version']}, "
          f"autovacuum_naptime={settings['autovacuum_naptime']}")

    errors: list[str] = []
    start_lsn = service.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
    start_time = time.monotonic()

    planned_end = max((st["t_ms"] for st in history["steps"]), default=0) / 1000

    # Несколько потоков
    def worker(session, spec):
        try:
            session.run()
        except Exception as e:
            errors.append(f"{spec['role']}: {e}")
            stop.set()

    threads = [
        threading.Thread(target=worker, args=(s, spec), daemon=True)
        for s, spec in zip(sessions, specs)
    ]
    writer_threads = [t for t, s in zip(threads, sessions) if isinstance(s, Updater)]

    # Поток-коодринатор, выдающий разрешения на продолжения
    coord = threading.Thread(
        target=drive,
        args=(gate, history["steps"], start_time,
              config["history"]["pause_ms"], tracer),
        daemon=True,
    )
    threads.append(coord)
    for t in threads:
        t.start()

    samples = []
    vacuum_events = []
    load = None  # Итоги на момент окончания записи
    end_time = None  # Время завершения всех сессий
    try:
        while True:
            now_time = time.monotonic() - start_time
            writing = any(t.is_alive() for t in writer_threads)  # Смотрим, жив ли ещё хотя бы один пишущий поток

            # Ручной VACUUM
            while vacuum_schedule and now_time >= vacuum_schedule[0]:
                time_vacuum_ideal = vacuum_schedule.pop(0)
                dead_before = collect_metrics(service)["n_dead_tup"]
                time_vacuum_start = time.perf_counter()

                tracer.event("vacuum_start", planned_sec=time_vacuum_ideal, dead_before=dead_before)
                service.execute("VACUUM (ANALYZE) accounts")

                dead_after = collect_metrics(service)["n_dead_tup"]
                duration_ms = round((time.perf_counter() - time_vacuum_start) * 1000, 1)

                tracer.event("vacuum_done", planned_sec=time_vacuum_ideal,
                             dead_before=dead_before, dead_after=dead_after,
                             duration_ms=duration_ms)

                vacuum_events.append({
                    "time_vacuum_ideal": time_vacuum_ideal,
                    "time_vacuum_real": round(now_time, 2),
                    "dead_before": dead_before,
                    "dead_after": dead_after,
                    "duration_ms": duration_ms,
                })

            # Сбор метрик
            m = collect_metrics(service)
            m["elapsed_sec"] = round(now_time, 2)

            if writing:
                m["phase"] = "delay_load" if now_time >= planned_end else "load"
            else:
                m["phase"] = "after_load"

            m["committed"] = sum(w.committed for w in writers)
            m["rolled_back"] = sum(w.rolled_back for w in writers)
            m["failed"] = sum(w.failed for w in writers)
            m["deadlocks"] = sum(w.deadlocks for w in writers)
            samples.append(m)
            last_vacuum = (
                f"{vacuum_events[-1]['dead_before']}->{vacuum_events[-1]['dead_after']}"
                if vacuum_events else "-"
            )
            print(f"[metrics] t={now_time:>6.1f}s {m['phase']:<10} "
                  f"commit={m['committed']:<6} rollback={m['rolled_back']:<6} "
                  f"failed={m['failed']:<4} deadlock={m['deadlocks']:<3} "
                  f"dead~{m['n_dead_tup']:<6} "
                  f"table={m['table_size_bytes'] // 1024} KiB  "
                  f"index={m['index_size_bytes'] // 1024} KiB  "
                  f"vac={m['vacuum_count']} manual={len(vacuum_events)} "
                  f"last_vac={last_vacuum}  autovac={m['autovacuum_count']}")

            # WAL/LSN
            if not writing and load is None:
                end_lsn = service.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
                wal = service.execute(
                    "SELECT pg_wal_lsn_diff(%s, %s)", (end_lsn, start_lsn)
                ).fetchone()[0]
                load = {
                    "load_duration_sec": round(now_time, 1),
                    "wal_bytes": int(wal),
                    "dead_exact_after_load": db.exact_dead_tuples(service),
                }

            if end_time is None and not any(t.is_alive() for t in threads):
                end_time = now_time
            if end_time is not None and now_time - end_time >= cooldown:
                break
            time.sleep(1)
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=10)
        tracer.event("run_end", ok=not errors, errors=errors)
        tracer.close()

    final = samples[-1]
    final_dead = db.exact_dead_tuples(service)
    db.close_db()
    service.close()

    #################
    #### Summary ####
    #################

    attempts = final["committed"] + final["rolled_back"] + final["failed"]

    load = load or {}
    latencies = [x for w in writers for x in w.update_ms]
    duration = load.get("load_duration_sec")
    wal_bytes = load.get("wal_bytes")
    committed_rows = sum(w.committed for w in writers)

    summary = {
        "scenario": scenario,
        "ok": not errors,
        "errors": errors,
        "attempts": attempts,
        "committed": final["committed"],
        "rolled_back": final["rolled_back"],
        "failed": final["failed"],
        "deadlocks": final["deadlocks"],
        "actual_tx_per_sec": round(attempts / duration, 1) if duration else None,
        "update_ms_p50": percentile(latencies, 50),
        "update_ms_p95": percentile(latencies, 95),
        "update_ms_p99": percentile(latencies, 99),
        "hot_update_share": (round(final["n_tup_hot_upd"] / final["n_tup_upd"], 3)
                             if final["n_tup_upd"] else None),
        "max_dead_estimate": max(s["n_dead_tup"] for s in samples),
        "max_lock_waiters_sampled": max(s["lock_waiters"] for s in samples),
        **load,
        "wal_bytes_per_committed_row": (round(wal_bytes / committed_rows, 1)
                                        if wal_bytes and committed_rows else None),
        "dead_exact_final": final_dead,
        "table_size_bytes_final": final["table_size_bytes"],
        "index_size_bytes_final": final["index_size_bytes"],
        "autovacuum_count": final["autovacuum_count"],
        "manual_vacuum_events": vacuum_events,
        "autovacuum_mode": av_mode,
        "config": config,
        "postgres_settings": settings,
    }

    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(samples)
    with open(out.with_suffix(".json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)

    for key, value in summary.items():
        if key not in ("config", "postgres_settings"):
            print(f"  {key}: {value}")
    print(f"[done] {len(samples)} samples → {out} и {out.with_suffix('.json')}")

    graphs_dir = out.parent / "graphs" / out.stem
    graph_paths = build_graphs(samples, summary, plan, graphs_dir)
    print(f"[graphs] {len(graph_paths)} графиков в {graphs_dir}")

    sys.exit(0 if summary["ok"] else 1)
