#!/usr/bin/env python3
"""Utility to turn Wikipedia SQL dumps into Neo4j bulk import CSVs."""
from __future__ import annotations

import argparse
import atexit
import csv
import functools
import gzip
import io
import os
import re
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import Iterator, List, Optional, Sequence, Set, Tuple

ESCAPE_RE = re.compile(r"\\.")
INSERT_PATTERN = re.compile(
    r"INSERT\s+(?:IGNORE\s+)?INTO\s+`?(?P<table>\w+)`?\s+VALUES\s*(?P<values>.+);",
    re.IGNORECASE | re.DOTALL,
)

DEFAULT_WORKERS = min(16, os.cpu_count() or 16)
WORKER_CONN: Optional[sqlite3.Connection] = None
WORKER_LOOKUP: Optional[sqlite3.Cursor] = None
WORKER_NAMESPACE_FILTER: Optional[Set[int]] = None


def human_size(num: float) -> str:
    """Return a human-readable representation for byte counts."""
    if num <= 0:
        return "0 B"
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    for unit in units:
        if num < 1024 or unit == units[-1]:
            return f"{num:.1f} {unit}"
        num /= 1024
    return f"{num:.1f} PiB"


def format_rate(num: float) -> str:
    if num <= 0:
        return "0 B/s"
    return f"{human_size(num)}/s"


class ProgressTracker:
    """Emit tqdm-style progress using compressed bytes as a proxy."""

    def __init__(self, label: str, file_path: Path, enabled: bool = True) -> None:
        self.label = label
        self.enabled = enabled
        self.total = file_path.stat().st_size if file_path.exists() else 0
        self.last_pos = 0
        self._bar = None
        self._fallback_total = human_size(self.total) if self.total else "unknown"
        self._start = time.perf_counter()
        self._last_report_time = self._start
        self._last_rate = 0.0
        self._min_interval = 1.0
        if not enabled:
            return
        try:
            from tqdm import tqdm  # type: ignore
        except ImportError:
            self._bar = None
        else:
            self._bar = tqdm(
                total=self.total or None,
                unit="B",
                unit_scale=True,
                desc=label,
                leave=True,
                mininterval=0.5,
            )

    def update(self, position: int) -> None:
        if not self.enabled or position <= self.last_pos:
            return
        now = time.perf_counter()
        delta = position - self.last_pos
        elapsed = max(now - self._start, 1e-6)
        self._last_rate = position / elapsed
        if self._bar is not None:
            self._bar.update(delta)
            if now - self._last_report_time >= self._min_interval:
                self._bar.set_postfix_str(format_rate(self._last_rate))
                self._last_report_time = now
        else:
            should_emit = (now - self._last_report_time) >= self._min_interval
            if self.total and position >= self.total:
                should_emit = True
            if should_emit:
                percent = (position / self.total * 100) if self.total else 0.0
                message = (
                    f"[{self.label}] {percent:6.2f}% "
                    f"({human_size(position)} / {self._fallback_total}) "
                    f"{format_rate(self._last_rate)}"
                )
                print(message, end="\r", file=sys.stderr, flush=True)
                self._last_report_time = now
        self.last_pos = position

    def close(self) -> None:
        if not self.enabled:
            return
        elapsed = max(time.perf_counter() - self._start, 1e-6)
        rate = self.last_pos / elapsed
        if self._bar is not None:
            if self._bar.total is None and self.total:
                self._bar.total = self.total
            self._bar.set_postfix_str(format_rate(rate))
            self._bar.close()
        else:
            if self.total:
                percent = (self.last_pos / self.total * 100) if self.total else 0.0
                message = (
                    f"[{self.label}] {percent:6.2f}% "
                    f"({human_size(self.last_pos)} / {self._fallback_total}) "
                    f"{format_rate(rate)} elapsed {elapsed:.1f}s"
                )
            else:
                message = (
                    f"[{self.label}] processed {human_size(self.last_pos)} "
                    f"{format_rate(rate)} elapsed {elapsed:.1f}s"
                )
            print(message, file=sys.stderr)


def unescape_mysql(value: str) -> str:
    """Translate MySQL style escape sequences into raw characters."""

    def replace(match: re.Match[str]) -> str:
        seq = match.group(0)
        return {
            "\\0": "\0",
            "\\b": "\b",
            "\\n": "\n",
            "\\r": "\r",
            "\\t": "\t",
            "\\Z": "\x1A",
            "\\\\": "\\",
            "\\'": "'",
            '\\"': '"',
        }.get(seq, seq[1])

    return ESCAPE_RE.sub(replace, value)


def parse_token(token: str) -> Optional[object]:
    token = token.strip()
    if not token or token.upper() == "NULL":
        return None
    try:
        return int(token)
    except ValueError:
        try:
            return float(token)
        except ValueError:
            return token


def parse_values_segment(segment: str) -> Iterator[List[Optional[object]]]:
    idx = 0
    end = len(segment)
    while idx < end:
        ch = segment[idx]
        if ch.isspace() or ch == ',':
            idx += 1
            continue
        if ch != '(':
            idx += 1
            continue
        idx += 1
        row: List[Optional[object]] = []
        current: List[str] = []
        value_from_string: Optional[str] = None
        in_string = False
        while idx <= end:
            if idx >= end:
                raise ValueError("Unexpected end of segment while parsing INSERT values")
            ch = segment[idx]
            if in_string:
                if ch == '\\':
                    idx += 1
                    if idx >= end:
                        raise ValueError("Backslash at end of segment")
                    current.append(segment[idx])
                    idx += 1
                    continue
                if ch == "'":
                    value_from_string = unescape_mysql(''.join(current))
                    current = []
                    in_string = False
                    idx += 1
                    continue
                current.append(ch)
                idx += 1
                continue
            if value_from_string is not None and ch.isspace():
                idx += 1
                continue
            if ch == "'":
                in_string = True
                current = []
                idx += 1
                continue
            if ch == ',':
                row.append(value_from_string if value_from_string is not None else parse_token(''.join(current)))
                value_from_string = None
                current = []
                idx += 1
                continue
            if ch == ')':
                row.append(value_from_string if value_from_string is not None else parse_token(''.join(current)))
                value_from_string = None
                current = []
                idx += 1
                yield row
                break
            current.append(ch)
            idx += 1
    return


def open_dump(path: Path) -> io.TextIOWrapper:
    if path.suffix == '.gz':
        gz = gzip.open(path, 'rb')
        return io.TextIOWrapper(gz, encoding='utf-8', errors='ignore')
    return open(path, 'rt', encoding='utf-8', errors='ignore')


def stream_position(handle: io.TextIOBase) -> int:
    raw = handle
    if hasattr(raw, 'buffer'):
        raw = raw.buffer  # type: ignore
    while hasattr(raw, 'raw'):
        raw = raw.raw  # type: ignore
    if hasattr(raw, 'fileobj'):
        raw = raw.fileobj  # type: ignore
    try:
        return raw.tell()  # type: ignore
    except Exception:
        return 0


def iter_table_rows(
    path: Path,
    table: str,
    progress: Optional[ProgressTracker] = None,
) -> Iterator[List[Optional[object]]]:
    with open_dump(path) as handle:
        buffer: List[str] = []
        for raw_line in handle:
            if not buffer and 'INSERT' not in raw_line:
                continue
            buffer.append(raw_line)
            if raw_line.rstrip().endswith(';'):
                statement = ''.join(buffer).strip()
                buffer = []
                match = INSERT_PATTERN.match(statement)
                if not match:
                    continue
                if match.group('table') != table:
                    continue
                values_segment = match.group('values')
                for row in parse_values_segment(values_segment):
                    yield row
                if progress is not None:
                    progress.update(stream_position(handle))
        if progress is not None and progress.total:
            progress.update(progress.total)


def _process_page_chunk(
    chunk: List[List[Optional[object]]],
    namespace_tuple: Tuple[int, ...],
) -> Tuple[List[Tuple[int, str, str, int]], List[Tuple[int, str, int]], int]:
    namespace_filter = set(namespace_tuple)
    csv_rows: List[Tuple[int, str, str, int]] = []
    index_rows: List[Tuple[int, str, int]] = []
    processed = 0
    for row in chunk:
        processed += 1
        if len(row) < 3:
            continue
        page_id = int(row[0])
        namespace = int(row[1] or 0)
        title_raw = row[2] if isinstance(row[2], str) else str(row[2] or '')
        if namespace_filter and namespace not in namespace_filter:
            continue
        title = title_raw
        display_title = title.replace('_', ' ')
        csv_rows.append((page_id, title, display_title, namespace))
        index_rows.append((namespace, title, page_id))
    return csv_rows, index_rows, processed


def _flush_page_futures(
    futures: List,  # type: ignore[valid-type]
    writer: csv.writer,
    cursor: sqlite3.Cursor,
    written: int,
    processed: int,
    start_time: float,
    limit: Optional[int] = None,
) -> Tuple[List, int, int]:  # type: ignore[valid-type]
    ready = []
    for future in as_completed(futures, timeout=None):
        ready.append(future)
        if limit is not None and len(ready) >= limit:
            break
    for future in ready:
        futures.remove(future)
    for future in ready:
        csv_rows, index_rows, chunk_processed = future.result()
        processed += chunk_processed
        if index_rows:
            cursor.executemany(
                "INSERT OR REPLACE INTO page_index(namespace, title, page_id) VALUES (?, ?, ?)",
                index_rows,
            )
            cursor.connection.commit()
        if csv_rows:
            writer.writerows(csv_rows)
            written += len(csv_rows)
        if processed and processed % 500000 == 0:
            elapsed = max(time.perf_counter() - start_time, 1e-6)
            row_rate = processed / elapsed
            node_rate = written / elapsed if written else 0.0
            print(
                f"[page] processed {processed:,} rows, wrote {written:,} nodes | "
                f"{row_rate:,.0f} rows/s, {node_rate:,.0f} nodes/s",
                file=sys.stderr,
            )
    return futures, written, processed


def process_page_dump(
    page_dump: Path,
    sqlite_path: Path,
    nodes_csv: Path,
    include_namespaces: Sequence[int],
    resume: bool,
    progress_enabled: bool,
    workers: int,
    chunk_size: int,
) -> None:
    if resume:
        if not nodes_csv.exists():
            raise FileNotFoundError(f'Expected nodes CSV at {nodes_csv} when resuming')
        if not sqlite_path.exists():
            raise FileNotFoundError(f'Expected SQLite index at {sqlite_path} when resuming')
        print('[page] resume enabled; re-using existing CSV and index', file=sys.stderr)
        return

    if nodes_csv.exists():
        nodes_csv.unlink()
    if sqlite_path.exists():
        sqlite_path.unlink()

    namespace_filter = set(include_namespaces)

    conn = sqlite3.connect(sqlite_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS page_index (namespace INTEGER NOT NULL, title TEXT NOT NULL, page_id INTEGER NOT NULL, PRIMARY KEY(namespace, title)) WITHOUT ROWID"
        )
    finally:
        conn.commit()

    progress = ProgressTracker('page', page_dump, enabled=progress_enabled)
    writer_file = nodes_csv.open('w', encoding='utf-8', newline='')
    writer = csv.writer(
        writer_file,
        quoting=csv.QUOTE_MINIMAL,
        escapechar='\\',
        doublequote=True,
        lineterminator='\n',
    )
    writer.writerow(["page_id:ID(Page)", "title", "display_title", "namespace:int"])

    cursor = conn.cursor()
    processed = 0
    written = 0
    start_time = time.perf_counter()

    if workers <= 1:
        batch: List[Tuple[int, str, int]] = []
        for row in iter_table_rows(page_dump, 'page', progress):
            if len(row) < 3:
                continue
            page_id = int(row[0])
            namespace = int(row[1] or 0)
            title_raw = row[2] if isinstance(row[2], str) else str(row[2] or '')
            processed += 1
            if namespace_filter and namespace not in namespace_filter:
                continue
            title = title_raw
            display_title = title.replace('_', ' ')
            writer.writerow([page_id, title, display_title, namespace])
            batch.append((namespace, title, page_id))
            written += 1
            if len(batch) >= 5000:
                cursor.executemany(
                    "INSERT OR REPLACE INTO page_index(namespace, title, page_id) VALUES (?, ?, ?)",
                    batch,
                )
                conn.commit()
                batch.clear()
            if processed % 500000 == 0:
                elapsed = max(time.perf_counter() - start_time, 1e-6)
                row_rate = processed / elapsed
                node_rate = written / elapsed if written else 0.0
                print(
                    f"[page] processed {processed:,} rows, wrote {written:,} nodes | "
                    f"{row_rate:,.0f} rows/s, {node_rate:,.0f} nodes/s",
                    file=sys.stderr,
                )
        if batch:
            cursor.executemany(
                "INSERT OR REPLACE INTO page_index(namespace, title, page_id) VALUES (?, ?, ?)",
                batch,
            )
            conn.commit()
            batch.clear()
    else:
        chunk: List[List[Optional[object]]] = []
        pending = []
        namespace_tuple = tuple(sorted(namespace_filter))
        with ProcessPoolExecutor(max_workers=workers) as executor:
            for row in iter_table_rows(page_dump, 'page', progress):
                chunk.append(row)
                if len(chunk) >= chunk_size:
                    pending.append(executor.submit(_process_page_chunk, chunk, namespace_tuple))
                    chunk = []
                    if len(pending) >= workers * 2:
                        limit = max(1, len(pending) - workers)
                        pending, written, processed = _flush_page_futures(
                            pending, writer, cursor, written, processed, start_time, limit=limit
                        )
            if chunk:
                pending.append(executor.submit(_process_page_chunk, chunk, namespace_tuple))
                chunk = []
            while pending:
                pending, written, processed = _flush_page_futures(
                    pending, writer, cursor, written, processed, start_time, limit=None
                )
        conn.commit()

    elapsed = max(time.perf_counter() - start_time, 1e-6)

    writer_file.flush()
    writer_file.close()
    cursor.close()
    conn.close()
    progress.close()
    row_rate = processed / elapsed if processed else 0.0
    node_rate = written / elapsed if written else 0.0
    print(
        f"[page] completed with {written:,} nodes from {processed:,} rows in {elapsed:.1f}s | "
        f"{row_rate:,.0f} rows/s, {node_rate:,.0f} nodes/s",
        file=sys.stderr,
    )


def _init_pagelink_worker(sqlite_path: str, namespace_filter: Sequence[int]) -> None:
    global WORKER_CONN, WORKER_LOOKUP, WORKER_NAMESPACE_FILTER
    WORKER_NAMESPACE_FILTER = set(namespace_filter) if namespace_filter else set()
    WORKER_CONN = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True, check_same_thread=False)
    WORKER_CONN.row_factory = lambda _cursor, row: row[0]
    WORKER_LOOKUP = WORKER_CONN.cursor()
    atexit.register(_close_pagelink_worker)


def _close_pagelink_worker() -> None:
    global WORKER_CONN, WORKER_LOOKUP
    if WORKER_LOOKUP is not None:
        WORKER_LOOKUP.close()
        WORKER_LOOKUP = None
    if WORKER_CONN is not None:
        WORKER_CONN.close()
        WORKER_CONN = None


def _process_pagelinks_chunk(
    chunk: List[List[Optional[object]]],
) -> Tuple[List[Tuple[int, int, int]], int, int]:
    assert WORKER_LOOKUP is not None
    namespace_filter = WORKER_NAMESPACE_FILTER or set()
    results: List[Tuple[int, int, int]] = []
    skipped_missing = 0
    processed = 0
    for row in chunk:
        if len(row) < 4:
            continue
        source_id = int(row[0])
        target_namespace = int(row[1] or 0)
        target_title_raw = row[2] if isinstance(row[2], str) else str(row[2] or '')
        source_namespace = int(row[3] or 0)
        processed += 1
        if namespace_filter:
            if source_namespace not in namespace_filter or target_namespace not in namespace_filter:
                continue
        target_id = WORKER_LOOKUP.execute(
            "SELECT page_id FROM page_index WHERE namespace=? AND title=?",
            (target_namespace, target_title_raw),
        ).fetchone()
        if target_id is None:
            skipped_missing += 1
            continue
        if int(target_id) == source_id:
            continue
        results.append((source_id, int(target_id), target_namespace))
    return results, skipped_missing, processed


def _drain_pagelink_futures(
    futures: List,  # type: ignore[valid-type]
    writer: csv.writer,
    written: int,
    skipped_missing: int,
    processed: int,
    start_time: float,
    limit: Optional[int] = None,
) -> Tuple[List, int, int, int]:  # type: ignore[valid-type]
    ready = []
    for future in as_completed(futures, timeout=None):
        ready.append(future)
        if limit is not None and len(ready) >= limit:
            break
    for future in ready:
        futures.remove(future)
    for future in ready:
        rows, chunk_skipped, chunk_processed = future.result()
        skipped_missing += chunk_skipped
        processed += chunk_processed
        for source_id, target_id, target_namespace in rows:
            writer.writerow([source_id, target_id, target_namespace])
            written += 1
        if processed and processed % 1_000_000 == 0:
            elapsed = max(time.perf_counter() - start_time, 1e-6)
            link_rate = processed / elapsed
            rel_rate = written / elapsed if written else 0.0
            print(
                f"[pagelinks] processed {processed:,} links, wrote {written:,}, "
                f"missing targets {skipped_missing:,} | {link_rate:,.0f} links/s, {rel_rate:,.0f} rel/s",
                file=sys.stderr,
            )
    return futures, written, skipped_missing, processed


def process_pagelinks_dump(
    pagelinks_dump: Path,
    sqlite_path: Path,
    rels_csv: Path,
    include_namespaces: Sequence[int],
    resume: bool,
    progress_enabled: bool,
    workers: int,
    chunk_size: int,
) -> None:
    if resume:
        if not rels_csv.exists():
            raise FileNotFoundError(f'Expected relationships CSV at {rels_csv} when resuming')
        print('[pagelinks] resume enabled; re-using existing relationships CSV', file=sys.stderr)
        return

    namespace_filter = set(include_namespaces)
    if not sqlite_path.exists():
        raise FileNotFoundError('SQLite index not found; run without --resume first')

    progress = ProgressTracker('pagelinks', pagelinks_dump, enabled=progress_enabled)
    writer_file = rels_csv.open('w', encoding='utf-8', newline='')
    writer = csv.writer(
        writer_file,
        quoting=csv.QUOTE_MINIMAL,
        escapechar='\\',
        doublequote=True,
        lineterminator='\n',
    )
    writer.writerow(["source_id:START_ID(Page)", "target_id:END_ID(Page)", "target_namespace:int"])

    written = 0
    processed = 0
    skipped_missing = 0
    start_time = time.perf_counter()

    if workers <= 1:
        conn = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
        conn.row_factory = lambda _cursor, row: row[0]
        lookup = conn.cursor()

        @functools.lru_cache(maxsize=1_000_000)
        def resolve(namespace: int, title: str) -> Optional[int]:
            result = lookup.execute(
                "SELECT page_id FROM page_index WHERE namespace=? AND title=?",
                (namespace, title),
            ).fetchone()
            return int(result) if result is not None else None

        for row in iter_table_rows(pagelinks_dump, 'pagelinks', progress):
            if len(row) < 4:
                continue
            source_id = int(row[0])
            target_namespace = int(row[1] or 0)
            target_title_raw = row[2] if isinstance(row[2], str) else str(row[2] or '')
            source_namespace = int(row[3] or 0)
            processed += 1
            if namespace_filter:
                if source_namespace not in namespace_filter or target_namespace not in namespace_filter:
                    continue
            target_id = resolve(target_namespace, target_title_raw)
            if target_id is None:
                skipped_missing += 1
                continue
            if target_id == source_id:
                continue
            writer.writerow([source_id, target_id, target_namespace])
            written += 1
            if processed % 1_000_000 == 0:
                elapsed = max(time.perf_counter() - start_time, 1e-6)
                link_rate = processed / elapsed
                rel_rate = written / elapsed if written else 0.0
                print(
                    f"[pagelinks] processed {processed:,} links, wrote {written:,}, missing targets {skipped_missing:,} | "
                    f"{link_rate:,.0f} links/s, {rel_rate:,.0f} rel/s",
                    file=sys.stderr,
                )

        lookup.close()
        conn.close()
    else:
        chunk: List[List[Optional[object]]] = []
        pending = []
        namespace_tuple = tuple(sorted(namespace_filter))
        with ProcessPoolExecutor(
            max_workers=workers,
            initializer=_init_pagelink_worker,
            initargs=(str(sqlite_path), namespace_tuple),
        ) as executor:
            for row in iter_table_rows(pagelinks_dump, 'pagelinks', progress):
                chunk.append(row)
                if len(chunk) >= chunk_size:
                    pending.append(executor.submit(_process_pagelinks_chunk, chunk))
                    chunk = []
                    if len(pending) >= workers * 2:
                        limit = max(1, len(pending) - workers)
                        pending, written, skipped_missing, processed = _drain_pagelink_futures(
                            pending, writer, written, skipped_missing, processed, start_time, limit=limit
                        )
            if chunk:
                pending.append(executor.submit(_process_pagelinks_chunk, chunk))
                chunk = []
            while pending:
                pending, written, skipped_missing, processed = _drain_pagelink_futures(
                    pending, writer, written, skipped_missing, processed, start_time, limit=None
                )

    elapsed = max(time.perf_counter() - start_time, 1e-6)

    writer_file.flush()
    writer_file.close()
    progress.close()
    link_rate = processed / elapsed if processed else 0.0
    rel_rate = written / elapsed if written else 0.0
    print(
        f"[pagelinks] completed with {written:,} relationships (skipped {skipped_missing:,} missing targets) in {elapsed:.1f}s | "
        f"{link_rate:,.0f} links/s, {rel_rate:,.0f} rel/s",
        file=sys.stderr,
    )


def run_bulk_import(
    neo4j_home: Path,
    database: str,
    nodes_csv: Path,
    rels_csv: Path,
    skip_import: bool,
) -> None:
    if skip_import:
        print("[import] Skipping Neo4j bulk import per configuration", file=sys.stderr)
        return
    neo4j_admin = neo4j_home / 'bin' / 'neo4j-admin'
    if os.name == 'nt':
        neo4j_admin = neo4j_admin.with_suffix('.bat')
    if not neo4j_admin.exists():
        raise FileNotFoundError(f"neo4j-admin not found at {neo4j_admin}")
    cmd = [
        str(neo4j_admin),
        'database',
        'import',
        'full',
        database,
        "--overwrite-destination=true",
        f"--nodes=Page={nodes_csv}",
        f"--relationships=LINKS_TO={rels_csv}",
    ]
    print(f"[import] Running {' '.join(cmd)}", file=sys.stderr)
    subprocess.run(cmd, check=True)


def parse_namespaces(raw: Sequence[str]) -> List[int]:
    namespaces: List[int] = []
    for item in raw:
        if not item:
            continue
        for part in item.split(','):
            part = part.strip()
            if not part:
                continue
            namespaces.append(int(part))
    return sorted(set(namespaces))


def clamp_workers(requested: int) -> int:
    cpu_count = os.cpu_count() or 1
    return max(1, min(requested, cpu_count))


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Load Wikipedia link graph into Neo4j")
    parser.add_argument("--page-dump", required=True, type=Path, help="Path to enwiki-latest-page.sql.gz")
    parser.add_argument(
        "--pagelinks-dump", required=True, type=Path, help="Path to enwiki-latest-pagelinks.sql.gz"
    )
    parser.add_argument(
        "--workspace",
        default=Path("workspace"),
        type=Path,
        help="Directory for intermediate CSV and SQLite files",
    )
    parser.add_argument(
        "--namespaces",
        nargs="*",
        default=["0"],
        help="Namespace ids to import (default: 0 for main namespace)",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Reuse previously generated CSV/SQLite without rebuilding",
    )
    parser.add_argument(
        "--neo4j-home",
        type=Path,
        help="Neo4j installation directory; if set the script will run neo4j-admin bulk import",
    )
    parser.add_argument(
        "--database",
        default="neo4j",
        help="Neo4j database name when running neo4j-admin",
    )
    parser.add_argument(
        "--skip-import",
        action="store_true",
        help="Generate CSVs but do not invoke neo4j-admin",
    )
    parser.add_argument(
        "--no-progress",
        action="store_true",
        help="Disable tqdm-style compressed byte progress reporting",
    )
    parser.add_argument(
        "--page-workers",
        type=int,
        default=DEFAULT_WORKERS,
        help="Worker processes for page dump parsing (default: min(16, CPU cores))",
    )
    parser.add_argument(
        "--page-chunk-size",
        type=int,
        default=20000,
        help="Number of page rows per worker job when multiprocessing",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help="Worker processes for pagelinks parsing (default: min(16, CPU cores))",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=20000,
        help="Number of pagelinks rows per worker job when multiprocessing",
    )
    args = parser.parse_args(argv)

    namespaces = parse_namespaces(args.namespaces)
    if not namespaces:
        parser.error("At least one namespace must be provided")

    workspace = args.workspace
    workspace.mkdir(parents=True, exist_ok=True)
    sqlite_path = workspace / "page_index.sqlite"
    nodes_csv = workspace / "page_nodes.csv"
    rels_csv = workspace / "page_links.csv"

    progress_enabled = not args.no_progress
    page_workers = clamp_workers(args.page_workers)
    link_workers = clamp_workers(args.workers)
    page_chunk_size = max(1000, args.page_chunk_size)
    link_chunk_size = max(1000, args.chunk_size)

    process_page_dump(
        args.page_dump,
        sqlite_path,
        nodes_csv,
        namespaces,
        args.resume,
        progress_enabled,
        page_workers,
        page_chunk_size,
    )
    process_pagelinks_dump(
        args.pagelinks_dump,
        sqlite_path,
        rels_csv,
        namespaces,
        args.resume,
        progress_enabled,
        link_workers,
        link_chunk_size,
    )

    if args.neo4j_home:
        run_bulk_import(args.neo4j_home, args.database, nodes_csv, rels_csv, args.skip_import)
    else:
        print(
            "[info] CSV generation finished. Use neo4j-admin database import full to ingest the data.",
            file=sys.stderr,
        )
        print(
            f"[info] Suggested command: neo4j-admin database import full {args.database} --overwrite-destination=true",
            file=sys.stderr,
        )
        print(
            f"        --nodes=Page={nodes_csv} --relationships=LINKS_TO={rels_csv}",
            file=sys.stderr,
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

