r"""
graph.py
Построение графиков профиля деградации MVCC по результатам прогона (results/*.csv).

По умолчанию запускается после всей нагрузки файла runner.py

Отдельный запуск:
    py -3.15 graph.py
    py -3.15 graph.py --csv results\main.csv
    py -3.15 graph.py --csv results\main.csv --out results\graphs\run
    
    --csv: Путь к csv-таблице с результатами
    --out: Директория выхода
    --plan: Путь к плану

При отдельном запуске, по умолчанию берётся самый свежий results\*.csv, а json-сводка берется на его основе (по дате).

Графики складываются в results\graphs\<YYYY-MM-DD_HH-MM-SS>\:
    01_transactions.png   — транзакции и конфликты
    02_mvcc_vacuum.png    — живые/мертвые версии и VACUUM
    03_disk.png           — размер heap и индексов
    04_updates_hot.png    — обновления и доля HOT

Функции построения:
    plot_transactions(data, out_path, summary)
    plot_mvcc(data, out_path, summary, plan)
    plot_disk(data, out_path, summary)
    plot_updates(data, out_path, summary)
"""

import argparse
import csv
import json
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # Только сохранение файлов

import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np

DPI = 150

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "axes.unicode_minus": False,
    "axes.titlesize": 11,
    "axes.labelsize": 10,
    "xtick.labelsize": 9,
    "ytick.labelsize": 9,
    "legend.fontsize": 9,
    "figure.titlesize": 13,
})


##############################
###Загрузка и формат данных###
##############################

def load_results(csv_path) -> dict:
    """Читает CSV метрик и возвращает dict колонок: числа — float, phase — str."""
    csv_path = Path(csv_path)
    with open(csv_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        raise ValueError(f"Пустой CSV: {csv_path}")
    return as_columns(rows)


def as_columns(data) -> dict:
    """Приводит data к dict numpy-массивов."""
    if isinstance(data, dict):
        columns = {}
        for name, values in data.items():
            arr = np.asarray(values)
            if name == "phase":
                columns[name] = arr.astype(str)
            else:
                columns[name] = arr.astype(float)
        return columns
    if isinstance(data, (list, tuple)) and data and isinstance(data[0], dict):
        keys = list(data[0].keys())
        return as_columns({key: [row[key] for row in data] for key in keys})
    raise TypeError("as_columns: неверная data")


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


#########################
###Элементы оформления###
#########################

def style(ax):
    ax.grid(True, which="major", color="0.8", ls="--", lw=0.7, alpha=0.7)
    ax.set_axisbelow(True)
    ax.tick_params(length=3)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


def formate_numbers(axis):
    axis.set_major_formatter(mticker.StrMethodFormatter("{x:,.0f}"))


def zero_bottom(ax, values, set_int: bool = False):
    """Настройки оси Y"""
    values = np.asarray(values, dtype=float)
    top = float(np.nanmax(values))
    ax.set_ylim(0, top * 1.25)
    if set_int:
        ax.yaxis.set_major_locator(mticker.MaxNLocator(integer=True))


def shade_phases(ax, data: dict, label: bool = False):
    """Показывает на графике фазы:
        load - фаза активной нагрузки;
        delay_load - фаза, когда по истории нагрузка должна уже была быть закончена, но из-за задержек она все ещё продолжеется;
        after_load - фаза, когда нагрузка действительно закончилась."""

    phase = data["phase"]
    t = data["elapsed_sec"]

    bounds = [0] + [i for i in range(1, len(phase)) if phase[i] != phase[i - 1]] + [len(t)]
    if not bounds[1:-1]:
        return
    colors = ["0.90", "0.70"]

    for k in range(1, len(bounds) - 1):
        start = bounds[k]
        end = bounds[k + 1] - 1
        ax.axvspan(
            float(t[start]), float(t[end]),
            color=colors[k - 1], zorder=0,
            label=(str(phase[start]) if label else None),
        )

    for idx in bounds[1:-1]:
        ax.axvline(float(t[idx]), color="0.45", ls="--", lw=1.0, zorder=1)


def shade_holders(ax, plan: dict):
    """Создает полосы отмечающие окна в которых читатель удерживает снимок"""
    labelled_flag = True
    for session in plan.get("sessions", []):
        if session.get("role") != "holder":
            continue
        start = float(session.get("start_sec"))
        end = start + float(session.get("hold_sec"))
        ax.axvspan(
            start, end,
            color="#ff7f0e", alpha=0.15, zorder=0.5,
            label=("Окно держателя снимка" if labelled_flag else None),
        )
        labelled_flag = False


def mark_vacuum(ax, summary: dict, y: float, va: str):
    """Вертикальные линии, которые показывают время ручных VACUUM"""
    events = summary["manual_vacuum_events"]
    x0, x1 = ax.get_xlim()
    span = x1 - x0
    labelled_flag = False
    
    for event in events:
        tv = float(event["time_vacuum_real"])

        ax.axvline(
            tv, color="#2ca02c", ls=":", lw=1.6, zorder=2,
            label=("Ручной VACUUM" if not labelled_flag else None),
        )
        labelled_flag = True
        
        before = event["dead_before"]
        after = event["dead_after"]
        place_near_right = (tv - x0) / span > 0.7
        ax.annotate(
            f"VACUUM {before}→{after}",
            xy=(tv, y), xycoords=("data", "axes fraction"),
            xytext=(-4 if place_near_right else 4, 0), textcoords="offset points",
            ha="right" if place_near_right else "left", va=va,
            fontsize=8, color="#1e7d1e", zorder=5,
            bbox=dict(facecolor="white", edgecolor="none", alpha=0.75, pad=1.5),
        )


def mark_exact_dead(ax, data: dict, summary: dict) -> None:
    """Показывает точные замеры pgstattuple из JSON-сводки."""
    t_after_load = summary["load_duration_sec"]
    n_after_load = summary["dead_exact_after_load"]
    n_final = summary["dead_exact_final"]

    ax.plot(
        [float(t_after_load), float(data["elapsed_sec"][-1])],
        [float(n_after_load), float(n_final)],
        marker="X", ms=8, color="black", ls="none",
        zorder=6, clip_on=False,
        label="pgstattuple (точное число мертвых)",
    )


def meta_suffix(summary) -> str:
    """Создает хвост заголовка"""
    return (
        f" — {summary['scenario']}, "
        f"seed={summary['config']['seed']}, "
        f"autovacuum={summary['autovacuum_mode']}"
    )


def save(fig, out_path):
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return out


#############################
###Построение 4-х графиков###
#############################

def plot_transactions(data, out_path, summary):
    """График 1: committed/rolled_back, failed/deadlocks и lock_waiters.

    Поля: elapsed_sec, phase, committed, rolled_back, failed, deadlocks, lock_waiters.
    failed включает deadlock.
    """
    data = as_columns(data)
    t = data["elapsed_sec"]

    fig, axes = plt.subplots(3, 1, sharex=True, figsize=(12, 9), constrained_layout=True)

    ax = axes[0]
    ax.step(t, data["committed"], where="post", color="#2ca02c", lw=1.9, label="committed")
    ax.step(t, data["rolled_back"], where="post", color="#ff7f0e", lw=1.9, label="rolled_back")
    ax.set_title("Исходы транзакций")
    ax.set_ylabel("Транзакции, шт.")
    style(ax)
    shade_phases(ax, data, label=True)
    zero_bottom(ax, data["committed"])
    ax.legend(loc="upper left", framealpha=0.92)
    formate_numbers(ax.yaxis)

    ax = axes[1]
    ax.step(t, data["failed"], where="post", color="#d62728", lw=3.2, alpha=0.35, label="failed")
    ax.step(t, data["deadlocks"], where="post", color="#9467bd", lw=1.7, label="deadlocks")
    ax.set_title("Конфликты (failed включает deadlocks)")
    ax.set_ylabel("Конфликты, шт.")
    style(ax)
    shade_phases(ax, data)
    zero_bottom(ax, np.concatenate([data["failed"], data["deadlocks"]]), set_int=True)
    ax.legend(loc="upper left", framealpha=0.92)
    formate_numbers(ax.yaxis)

    ax = axes[2]
    ax.step(t, data["lock_waiters"], where="post", color="#17becf", lw=1.7, label="lock_waiters")
    ax.set_title("Ожидание блокировок (мгновенная выборка 1 раз/с)")
    ax.set_ylabel("Сессий в ожидании, шт.")
    ax.set_xlabel("Время от старта, с")
    style(ax)
    shade_phases(ax, data)
    zero_bottom(ax, data["lock_waiters"], set_int=True)
    ax.legend(loc="upper left", framealpha=0.92)
    formate_numbers(ax.yaxis)
    
    ax.set_xlim(float(t[0]), float(t[-1]))

    fig.suptitle("Транзакции и конкуренция" + meta_suffix(summary))
    return save(fig, out_path)


def plot_mvcc(data, out_path, summary, plan):
    """График 2: Живые/Мертвые версии и счетчики VACUUM.

    Поля: elapsed_sec, phase, n_live_tup, n_dead_tup, vacuum_count, autovacuum_count
    n_dead_tup это оценка pg_stat. Точные значения pgstattuple берутся из summary
    События VACUUM берутся из summary["manual_vacuum_events"]
    Окно снимка берется из plan.
    """
    data = as_columns(data)
    t = data["elapsed_sec"]

    fig, axes = plt.subplots(2, 1, sharex=True, figsize=(12, 8), constrained_layout=True)

    ax = axes[0]
    ax.plot(t, data["n_live_tup"], color="#1f77b4", lw=1.9, label="n_live_tup")
    ax.plot(t, data["n_dead_tup"], color="#d62728", lw=1.9, label="n_dead_tup")
    ax.set_title("Живые и мtртвые версии")
    ax.set_ylabel("Кортежи, шт.")
    style(ax)
    shade_phases(ax, data, label=True)
    shade_holders(ax, plan)
    zero_bottom(ax, np.concatenate([data["n_live_tup"], data["n_dead_tup"]]))
    mark_exact_dead(ax, data, summary)
    mark_vacuum(ax, summary, y=0.10, va="bottom")
    ax.legend(loc="upper left", ncol=2, fontsize=8.5, framealpha=0.92)
    formate_numbers(ax.yaxis)

    ax = axes[1]
    ax.step(t, data["vacuum_count"], where="post", color="#2ca02c", lw=1.9, label="vacuum_count (ручной)")
    ax.step(t, data["autovacuum_count"], where="post", color="#9467bd", lw=1.9, label="autovacuum_count")
    ax.set_title("Счетчик VACUUM")
    ax.set_ylabel("Запусков, шт.")
    ax.set_xlabel("Время от старта, с")
    style(ax)
    shade_phases(ax, data)
    zero_bottom(ax, np.concatenate([data["vacuum_count"], data["autovacuum_count"]]), set_int=True)
    ax.legend(loc="upper left", framealpha=0.92)
    formate_numbers(ax.yaxis)
    
    ax.set_xlim(float(t[0]), float(t[-1]))

    fig.suptitle("MVCC: мёртвые версии и очистка" + meta_suffix(summary))
    return save(fig, out_path)


def plot_disk(data, out_path, summary):
    """График 3: размер heap и индексов (Кб) + общий размер.

    Поля: elapsed_sec, phase, table_size_bytes, index_size_bytes.
    """
    data = as_columns(data)
    t = data["elapsed_sec"]

    table_kib = data["table_size_bytes"] / 1024.0
    index_kib = data["index_size_bytes"] / 1024.0
    total_kib = table_kib + index_kib

    fig, ax = plt.subplots(figsize=(12, 6), constrained_layout=True)
    ax.plot(t, table_kib, color="#1f77b4", lw=2.0, label="table_size (heap)")
    ax.plot(t, index_kib, color="#ff7f0e", lw=2.0, label="index_size (index)")
    ax.plot(t, total_kib, color="0.45", lw=1.3, ls="--", label="Общий")
    ax.set_ylabel("Размер, Кб")
    ax.set_xlabel("Время от старта, с")
    style(ax)
    shade_phases(ax, data, label=True)
    zero_bottom(ax, total_kib)
    mark_vacuum(ax, summary, y=0.96, va="top")
    ax.legend(loc="upper left", framealpha=0.92)
    formate_numbers(ax.yaxis)
    
    ax.set_xlim(float(t[0]), float(t[-1]))

    growth_table = (table_kib[-1] / table_kib[0] - 1) * 100
    growth_index = (index_kib[-1] / index_kib[0] - 1) * 100
    title = (f"Рост: heap {growth_table:+.1f} %, index {growth_index:+.1f} %")
    
    fig.suptitle(title + meta_suffix(summary))
    return save(fig, out_path)


def plot_updates(data, out_path, summary):
    """График 4: n_tup_upd, n_tup_hot_upd и из этого - доля HOT.

    Поля: elapsed_sec, phase, n_tup_upd, n_tup_hot_upd.
    n_tup_upd включает обновления откатившихся транзакций.
    """
    data = as_columns(data)
    t = data["elapsed_sec"]
    upd = data["n_tup_upd"]
    hot = data["n_tup_hot_upd"]

    share = np.full_like(t, np.nan, dtype=float)
    mask = upd > 0
    share[mask] = hot[mask] / upd[mask]

    fig, ax = plt.subplots(figsize=(12, 6), constrained_layout=True)
    ax.step(t, upd, where="post", color="#1f77b4", lw=2.0, label="n_tup_upd")
    ax.step(t, hot, where="post", color="#ff7f0e", lw=2.0, label="n_tup_hot_upd")
    ax.set_ylabel("Кортежи, шт.")
    ax.set_xlabel("Время от старта, с")
    style(ax)
    shade_phases(ax, data, label=True)
    zero_bottom(ax, upd)
    formate_numbers(ax.yaxis)
    
    ax.set_xlim(float(t[0]), float(t[-1]))
    
    ax2 = ax.twinx()
    ax2.plot(t, share, color="0.35", lw=1.4, ls="-.", label="hot_share = n_tup_hot_upd / n_tup_upd")
    ax2.set_ylabel("Доля HOT")
    ax2.spines["top"].set_visible(False)
    ax2.tick_params(length=3)
    ax2.set_ylim(0, 1)

    handles, labels = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(handles + h2, labels + l2, loc="upper left", framealpha=0.92, fontsize=9)
    ax.text(
        0.995, 0.02,
        "n_tup_upd включает обновления откатившихся транзакций",
        transform=ax.transAxes, ha="right", va="bottom",
        fontsize=8, color="0.45",
        bbox=dict(facecolor="white", edgecolor="none", alpha=0.75, pad=1.5),
    )

    final_share = share[-1]

    title = "Обновления и HOT"
    if np.isfinite(final_share):
        title += f": доля HOT в конце: {final_share:.3f}"
    fig.suptitle(title + meta_suffix(summary))
    return save(fig, out_path)



################################
###Запуск построения графиков###
################################

def build_graphs(data, summary, plan, out_dir: Path) -> list[Path]:
    """Строит 4 графика и возвращает пути к ним."""
    out_dir = Path(out_dir)
    return [
        plot_transactions(data, out_dir / "01_transactions.png", summary=summary),
        plot_mvcc(data, out_dir / "02_mvcc_vacuum.png", summary=summary, plan=plan),
        plot_disk(data, out_dir / "03_disk.png", summary=summary),
        plot_updates(data, out_dir / "04_updates_hot.png", summary=summary),
    ]

def main(argv=None) -> int:
    root = Path(__file__).resolve().parent
    results_dir = root / "results"

    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", type=Path, default=None)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--plan", type=Path, default=None)
    args = parser.parse_args(argv)

    csv_path = args.csv
    if csv_path is None:
        candidates = sorted(results_dir.glob("*.csv"), key=lambda p: p.stat().st_mtime)
        if not candidates:
            parser.error(f"В {results_dir} нет CSV-файлов; укажите --csv")
        csv_path = candidates[-1]
    csv_path = csv_path.resolve()
    if not csv_path.exists():
        parser.error(f"CSV не найден: {csv_path}")

    data = load_results(csv_path)

    summary_path = csv_path.with_suffix(".json")
    summary = load_json(summary_path) if summary_path.exists() else None
    if summary is None:
        parser.error(f"Ошибка: чтение JSON сводки: {summary_path}")

    plan_path = args.plan
    if plan_path is None:
        parts = csv_path.stem.split("_")
        if len(parts) >= 2:
            candidate = root / "plans" / f"plan_{'_'.join(parts[-2:])}.json"
            if candidate.exists():
                plan_path = candidate
    plan = load_json(plan_path) if plan_path else None
    if plan is None:
        parser.error(f"План не найден: {plan_path}")

    out = args.out or results_dir / "graphs" / datetime.now().strftime("%Y-%m-%d_%H-%M-%S")

    created = build_graphs(data, summary, plan, out)
    print(f"Созданные графики")
    for path in created:
        print(f"  {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
