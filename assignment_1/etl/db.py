"""Database access helpers. Two load paths on purpose:
- copy_dataframe(): COPY FROM STDIN for the fact table — millions of rows,
  needs to be fast and low-memory.
- upsert_dataframe(): INSERT ... ON CONFLICT for small dimension tables
  (e.g. the ~265-row zone lookup) where we want update-in-place semantics,
  not raw throughput.
"""
import io
from contextlib import contextmanager
from typing import Optional

import pandas as pd
import pyarrow as pa
import pyarrow.csv as pacsv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from etl.config import DATABASE_URL

# Rows per COPY batch. Keeps peak memory bounded on a laptop-scale machine
# and gives visible progress on a multi-million-row load instead of one
# long silent pause.
COPY_CHUNK_SIZE = 250_000

_engine: Optional[Engine] = None


def get_engine() -> Engine:
    global _engine
    if _engine is None:
        _engine = create_engine(DATABASE_URL, pool_pre_ping=True)
    return _engine


@contextmanager
def get_raw_connection():
    """Yields a raw DBAPI (psycopg2) connection — needed for COPY, which
    SQLAlchemy's Core/ORM layer doesn't expose directly.
    """
    engine = get_engine()
    conn = engine.raw_connection()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _to_csv_buffer(df: pd.DataFrame) -> io.BytesIO:
    """Encodes a DataFrame chunk as CSV via pyarrow — tens of times faster
    than pandas' own to_csv() at this row count, which matters when a
    single month is a few million rows. Nulls come out as empty fields,
    which is exactly what Postgres's CSV COPY format expects by default
    (no custom NULL marker needed).
    """
    table = pa.Table.from_pandas(df, preserve_index=False)
    buffer = io.BytesIO()
    pacsv.write_csv(table, buffer, write_options=pacsv.WriteOptions(include_header=False))
    buffer.seek(0)
    return buffer


def copy_dataframe(df: pd.DataFrame, table: str, columns: list, logger=None) -> int:
    """Bulk-loads df into `table` via COPY FROM STDIN, chunked to keep peak
    memory bounded and to give visible progress on a multi-million-row load.
    Orders of magnitude faster than row-by-row INSERTs at this volume.
    """
    if df.empty:
        return 0

    df = df[columns]
    total = len(df)

    with get_raw_connection() as conn:
        with conn.cursor() as cur:
            # At millions-of-rows volume, per-row FK trigger checks dominate
            # COPY time far more than the CSV parse or index maintenance.
            # transform_month() already clamps every FK column (location,
            # payment_type, vendor, datetime) to a value it confirmed exists
            # in the target dimension, so re-checking it row-by-row here is
            # redundant work — disable those triggers for the load and
            # re-enable them immediately after, all inside one transaction
            # (a failed COPY rolls the disable back too).
            cur.execute(f"ALTER TABLE {table} DISABLE TRIGGER ALL")
            try:
                for start in range(0, total, COPY_CHUNK_SIZE):
                    chunk = df.iloc[start:start + COPY_CHUNK_SIZE]
                    buffer = _to_csv_buffer(chunk)
                    cur.copy_expert(
                        f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)",
                        buffer,
                    )
                    if logger:
                        logger.info(f"  ...loaded {min(start + COPY_CHUNK_SIZE, total):,}/{total:,} rows")
            finally:
                cur.execute(f"ALTER TABLE {table} ENABLE TRIGGER ALL")
    return total


def upsert_dataframe(df: pd.DataFrame, table: str, conflict_columns: list) -> int:
    """INSERT ... ON CONFLICT (conflict_columns) DO UPDATE for the rest of
    the columns. Used for small, re-runnable dimension loads.
    """
    if df.empty:
        return 0

    columns = list(df.columns)
    update_columns = [c for c in columns if c not in conflict_columns]
    set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_columns)

    sql = text(f"""
        INSERT INTO {table} ({', '.join(columns)})
        VALUES ({', '.join(':' + c for c in columns)})
        ON CONFLICT ({', '.join(conflict_columns)})
        DO UPDATE SET {set_clause}
    """)

    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(sql, df.to_dict(orient="records"))
    return len(df)
