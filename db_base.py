import os
import psycopg
from psycopg_pool import ConnectionPool
from collections.abc import Iterator
from contextlib import contextmanager

from dotenv import load_dotenv

load_dotenv()

DB_USER = os.getenv("POSTGRES_USER")
DB_PASS = os.getenv("POSTGRES_PASSWORD")
DB_HOST = os.getenv("POSTGRES_HOST")
DB_PORT = os.getenv("POSTGRES_PORT")
DB_NAME = os.getenv("POSTGRES_DB")

DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

if not all([DB_USER, DB_PASS, DB_HOST, DB_PORT, DB_NAME]):
    raise RuntimeError("Не все переменные окружения POSTGRES_* заданы в .env")

_pool: ConnectionPool | None = None


def connect_db(size: int) -> None:
    """Пул соединений для транзакций"""
    global _pool
    if _pool is None or _pool.closed:
        pool = ConnectionPool(
            conninfo=DATABASE_URL,
            min_size=size,
            max_size=size,
            open=False,
        )
        try:
            pool.open(wait=True)
        except Exception:
            pool.close()
            raise
        _pool = pool


def connect_service() -> psycopg.Connection:
    """Отдельное соединение вне пула для инициализации"""
    return psycopg.connect(DATABASE_URL, autocommit=True)


def close_db() -> None:
    global _pool

    if _pool is not None:
        _pool.close()
        _pool = None


@contextmanager
def get_db() -> Iterator[psycopg.Connection]:
    pool = _pool
    if pool is None:
        raise RuntimeError("Пул соединений закрыт")
    with pool.connection() as conn:
        yield conn


def reset_db(conn: psycopg.Connection) -> None:
    """Сброс БД: удаляет таблицу accounts"""
    conn.execute("DROP TABLE IF EXISTS accounts CASCADE")


def init_db(conn: psycopg.Connection, rows: int) -> None:
    """Создает таблицу accounts и заполняет её случайными данными."""
    conn.execute("CREATE TABLE accounts (id SERIAL PRIMARY KEY, balance INT)")
    conn.execute(
        "INSERT INTO accounts (balance) SELECT 100 FROM generate_series(1, %s)",
        (rows,),
    )
    conn.execute("SELECT pg_stat_force_next_flush()")
    conn.execute("VACUUM (ANALYZE) accounts")
    conn.execute("CHECKPOINT")

def get_settings(conn: psycopg.Connection) -> dict:
    return dict(conn.execute("""
        SELECT name, current_setting(name) FROM pg_settings
        WHERE name LIKE 'autovacuum%'
           OR name IN ('server_version', 'shared_buffers', 'synchronous_commit', 'full_page_writes')
    """).fetchall())

def exact_dead_tuples(conn) -> int | None:
    """
    Точный подсчёт через pgstattuple.
    """
    return conn.execute(
        "SELECT dead_tuple_count FROM pgstattuple('accounts')"
    ).fetchone()[0]
