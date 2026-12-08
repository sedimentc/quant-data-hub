"""Atomic Parquet ZSTD storage, deduplicating merge, and SSD->HDD compaction/backup helpers."""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import threading
from pathlib import Path
from typing import Sequence

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)


def write_parquet_atomic(
    table: pa.Table,
    target_path: Path,
    compression: str = "zstd",
    compression_level: int = 3,
) -> Path:
    """Write a PyArrow table to Parquet atomically via a temp file."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(target_path.suffix + f".tmp.{os.getpid()}.{threading.get_ident()}")
    try:
        pq.write_table(
            table,
            tmp_path,
            compression=compression,
            compression_level=compression_level,
            use_dictionary=True,
            write_statistics=True,
        )
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
    return target_path


def upsert_parquet_partition(
    new_table: pa.Table,
    target_path: Path,
    dedup_keys: Sequence[str],
    order_by: Sequence[str],
    schema: pa.Schema | None = None,
) -> int:
    """Merge new_table into an existing Parquet partition file via streaming DuckDB COPY (low RAM)."""
    if new_table.num_rows == 0:
        return 0
    if schema is not None:
        new_table = new_table.cast(schema)

    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(target_path.suffix + f".tmp.{os.getpid()}.{threading.get_ident()}")
    key_cols = ", ".join(dedup_keys)
    ord_cols = ", ".join(order_by)
    tmp_esc = tmp_path.as_posix().replace("'", "''")

    tmp_dir = "/tmp/duckdb_oimon"
    os.makedirs(tmp_dir, exist_ok=True)
    use_symbol_buckets = (
        schema is not None
        and target_path.exists()
        and target_path.stat().st_size >= 8 * 1024 * 1024
        and "symbol" in dedup_keys
        and len(order_by) >= 1
        and order_by[0] == "symbol"
    )
    con = duckdb.connect()
    try:
        mem_cap = "64MB" if use_symbol_buckets else "96MB"
        con.execute(
            f"SET memory_limit='{mem_cap}'; SET threads=1; SET preserve_insertion_order=false; SET temp_directory='{tmp_dir}';"
        )
        con.register("incoming", new_table)
        if not target_path.exists():
            sel_cols = ", ".join(f'"{f.name}"' for f in schema) if schema is not None else "* EXCLUDE (_rn)"
            sql = f"""
                COPY (
                    SELECT {sel_cols} FROM (
                        SELECT *, ROW_NUMBER() OVER (PARTITION BY {key_cols} ORDER BY {ord_cols} DESC) AS _rn
                        FROM incoming
                    ) WHERE _rn = 1
                    ORDER BY {ord_cols}
                ) TO '{tmp_esc}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 64000)
            """
            con.execute(sql)
        elif use_symbol_buckets and schema is not None:
            tgt_esc = target_path.as_posix().replace("'", "''")
            sel_cols = ", ".join(f'"{f.name}"' for f in schema)
            # 8 ordered symbol ranges cover 100% of UTF-8 strings + NULLs while keeping DuckDB peak RAM < 64MB
            bounds: list[str | None] = [None, "C", "F", "J", "M", "P", "S", "V", None]
            with pq.ParquetWriter(
                tmp_path,
                schema,
                compression="zstd",
                compression_level=3,
                use_dictionary=True,
                write_statistics=True,
            ) as writer:
                for lo, hi in zip(bounds[:-1], bounds[1:]):
                    if lo is None and hi is not None:
                        where = f"(symbol < '{hi}' OR symbol IS NULL)"
                    elif lo is not None and hi is not None:
                        where = f"(symbol >= '{lo}' AND symbol < '{hi}')"
                    elif lo is not None and hi is None:
                        where = f"(symbol >= '{lo}')"
                    else:
                        where = "TRUE"
                    sql = f"""
                        WITH combined AS (
                            SELECT {sel_cols}, 0 AS _priority FROM read_parquet('{tgt_esc}', hive_partitioning=false) WHERE {where}
                            UNION ALL BY NAME
                            SELECT {sel_cols}, 1 AS _priority FROM incoming WHERE {where}
                        )
                        SELECT {sel_cols} FROM (
                            SELECT *, ROW_NUMBER() OVER (
                                PARTITION BY {key_cols}
                                ORDER BY _priority DESC, {ord_cols} DESC
                            ) AS _rn
                            FROM combined
                        ) WHERE _rn = 1
                        ORDER BY {ord_cols}
                    """
                    tbl = con.sql(sql).to_arrow_table()
                    if tbl.num_rows > 0:
                        writer.write_table(tbl.cast(schema), row_group_size=64000)
                    del tbl
        else:
            tgt_esc = target_path.as_posix().replace("'", "''")
            sel_cols = ", ".join(f'"{f.name}"' for f in schema) if schema is not None else "* EXCLUDE (_priority, _rn)"
            sql = f"""
                COPY (
                    WITH combined AS (
                        SELECT *, 0 AS _priority FROM read_parquet('{tgt_esc}', hive_partitioning=false)
                        UNION ALL BY NAME
                        SELECT *, 1 AS _priority FROM incoming
                    )
                    SELECT {sel_cols} FROM (
                        SELECT *, ROW_NUMBER() OVER (
                            PARTITION BY {key_cols}
                            ORDER BY _priority DESC, {ord_cols} DESC
                        ) AS _rn
                        FROM combined
                    ) WHERE _rn = 1
                    ORDER BY {ord_cols}
                ) TO '{tmp_esc}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 64000)
            """
            con.execute(sql)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    finally:
        con.close()

    try:
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
    return int(pq.ParquetFile(target_path).metadata.num_rows)


def compact_buffer_day(
    buffer_dir: Path,
    clean_file: Path,
    dedup_keys: Sequence[str],
    order_by: Sequence[str],
    schema: pa.Schema,
    delete_buffer_after: bool = True,
) -> int:
    """Compact all chunked Parquet buffer files for one UTC date into a single sorted ZSTD Parquet file."""
    chunks = sorted(buffer_dir.glob("chunk_*.parquet"))
    if not chunks:
        return 0

    tables = [pq.read_table(c).cast(schema) for c in chunks]
    merged = pa.concat_tables(tables)
    row_count = upsert_parquet_partition(
        merged,
        clean_file,
        dedup_keys=dedup_keys,
        order_by=order_by,
        schema=schema,
    )
    if delete_buffer_after:
        for c in chunks:
            c.unlink(missing_ok=True)
        try:
            buffer_dir.rmdir()
        except OSError:
            pass
    logger.info("Compacted %d chunks -> %s (%d rows)", len(chunks), clean_file, row_count)
    return row_count


def mirror_hot_to_cold(hot_root: Path, cold_backup_root: Path, subpaths: Sequence[str]) -> None:
    """Cross-disk disaster backup (GM7 NVMe -> WD Red 8TB HDD) for irreproducible datasets."""
    cold_backup_root.mkdir(parents=True, exist_ok=True)
    rsync_bin = shutil.which("rsync")
    for rel in subpaths:
        src = hot_root / rel
        if not src.exists():
            continue
        dst = cold_backup_root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        if rsync_bin:
            cmd = [rsync_bin, "-a", "--delete", f"{src.as_posix()}/", f"{dst.as_posix()}/"]
            subprocess.run(cmd, check=True)
            logger.info("Backed up %s -> %s", src, dst)
        else:
            shutil.copytree(src, dst, dirs_exist_ok=True)
            logger.info("Copied %s -> %s", src, dst)
