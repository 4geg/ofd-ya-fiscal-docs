import asyncio
import csv
import gzip
import hashlib
import zlib
from contextlib import closing, contextmanager, asynccontextmanager
from collections import Counter
import io
import json
import logging
import math
import os
import random
import re
import sqlite3
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
from functools import lru_cache
from contextvars import ContextVar
from pathlib import Path
from typing import Any, Literal

import certifi
import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field, field_validator
from starlette.datastructures import Headers, MutableHeaders
from urllib.parse import parse_qs, urlencode, urlsplit

try:
    import ijson.backends.yajl2_c as json_stream
except ImportError:
    import ijson.backends.python as json_stream
from ijson.common import ObjectBuilder

from config_store import APP_DATA_DIR, CACHE_FILE, add_or_select_profile, delete_profile, get_active_profile, get_profile_secret, get_load_profile, get_runtime_settings, list_profiles, select_profile, set_manual_settings, LOAD_PROFILES, MANUAL_SETTING_LABELS, MANUAL_SETTING_RANGES, STORAGE_MODE_NAMES, set_runtime_setting
from config_store import get_fn_access_exclusions
from resource_bundle import ensure_resources
from version import APP_NAME, VERSION, RELEASE_REPOSITORY

BASE_URL = "https://api.ofd-ya.ru"
LOGGER = logging.getLogger("ofd_app.api")
APP_INSTANCE_ID = uuid.uuid4().hex
SEARCH_CONCURRENCY_CAP: ContextVar[int] = ContextVar("ofd_concurrency_cap", default=200)
SEARCH_PROFILE: ContextVar[dict[str, Any] | None] = ContextVar("ofd_load_profile", default=None)
RESOURCE_DIR = ensure_resources(APP_DATA_DIR)
RESULTS_DIR = APP_DATA_DIR / "results"
RESULTS_DIR.mkdir(exist_ok=True)


def read_json_without_array(stream: Any, prefix_to_skip: str, buffer_size: int = 32768) -> dict[str, Any]:
    """Read metadata without ever materializing the documents/legacy rows array."""
    builder = ObjectBuilder()
    for prefix, event, value in json_stream.parse(stream, use_float=False, buf_size=buffer_size):
        if prefix == prefix_to_skip:
            if event == "start_array":
                builder.event("start_array", None)
                builder.event("end_array", None)
            elif event == "null":
                builder.event(event, value)
            elif event != "end_array":
                raise ValueError("Ожидался массив документов")
            continue
        if prefix.startswith(prefix_to_skip + "."):
            continue
        builder.event(event, float(value) if isinstance(value, Decimal) else value)
    return builder.value


def python_json_numbers(value: Any) -> Any:
    """Match json.load float semantics, while retaining arbitrarily large ints."""
    pending = [value]
    while pending:
        container = pending.pop()
        if isinstance(container, dict):
            items = container.items()
        elif isinstance(container, list):
            items = enumerate(container)
        else:
            continue
        for key, item in items:
            if isinstance(item, Decimal):
                container[key] = float(item)
            elif isinstance(item, (dict, list)):
                pending.append(item)
    return value


def result_db_path(store_id: str) -> Path:
    if not re.fullmatch(r"[0-9a-f]{32}", store_id):
        raise ValueError("Некорректный идентификатор результата")
    return RESULTS_DIR / (store_id + ".sqlite")


def configure_result_connection(connection: sqlite3.Connection, profile: dict[str, Any]) -> None:
    connection.execute(f"PRAGMA cache_size=-{profile['sqlite_cache_mb'] * 1024}")
    connection.execute("PRAGMA temp_store=FILE")
    connection.execute("PRAGMA busy_timeout=30000")


RESULT_READERS: dict[str, int] = {}
RESULT_READERS_LOCK = threading.RLock()
RESULT_WRITERS: dict[str, set[str]] = {}
HISTORY_PENDING_DELETIONS: set[str] = set()
HISTORY_SOFT_LIMIT_BYTES = 5 * 1024 ** 3
HISTORY_CLEARING = False


def raw_pack_path(name: str) -> Path:
    if not re.fullmatch(r"[0-9a-f]{32}\.raw", name):
        raise ValueError("Некорректное имя архива документов")
    return RESULTS_DIR / name


class ResultConnection(sqlite3.Connection):
    """A live export/card prevents removal of its snapshot and referenced packs."""
    store_id: str | None = None

    def close(self) -> None:
        super().close()
        retry_cleanup = False
        with RESULT_READERS_LOCK:
            if self.store_id is not None:
                count = RESULT_READERS.get(self.store_id, 1) - 1
                if count:
                    RESULT_READERS[self.store_id] = count
                else:
                    RESULT_READERS.pop(self.store_id, None)
                    retry_cleanup = self.store_id in HISTORY_PENDING_DELETIONS
                self.store_id = None
        if retry_cleanup:
            threading.Thread(target=cleanup_after_reader_close, name="history-release", daemon=True).start()


class BoundedRawReader:
    def __init__(self, stream: Any, offset: int, size: int):
        if offset < 0 or size <= 0 or offset + size > os.fstat(stream.fileno()).st_size:
            raise ValueError("Архив документа повреждён или неполон")
        self.stream, self.remaining = stream, size
        stream.seek(offset)

    def read(self, size: int = -1) -> bytes:
        size = self.remaining if size < 0 else min(size, self.remaining)
        data = self.stream.read(size)
        self.remaining -= len(data)
        return data


@contextmanager
def open_raw_record(name: str, offset: int, size: int):
    # Each entry is an independent gzip member; never read the next receipt.
    with raw_pack_path(name).open("rb") as source:
        with gzip.GzipFile(fileobj=BoundedRawReader(source, offset, size), mode="rb") as decoded:
            yield decoded


class IntermediateMemory:
    """One byte budget shared by every HTTP response in this search."""
    def __init__(self, limit_mb: int):
        self.limit = limit_mb * 1024 * 1024
        self.used = 0
        self.lock = threading.Lock()

    def reserve(self, size: int) -> bool:
        with self.lock:
            if self.used + size > self.limit:
                return False
            self.used += size
            return True

    def release(self, size: int) -> None:
        with self.lock:
            self.used -= size


class IntermediateBuffer:
    def __init__(self, profile: dict[str, Any], budget: IntermediateMemory):
        self.budget, self.mode = budget, profile["storage_mode"]
        self.reserved = 0
        self.on_disk = self.mode == "disk"
        self.stream = self._disk_file() if self.on_disk else io.BytesIO()
        self.threshold = min(budget.limit, 8 * 1024 * 1024) if self.mode == "mixed" else budget.limit

    def _disk_file(self):
        return tempfile.TemporaryFile(mode="w+b", dir=RESULTS_DIR)

    def _spill(self) -> None:
        target = self._disk_file()
        try:
            with self.stream.getbuffer() as data:
                for start in range(0, len(data), 65536):
                    target.write(data[start:start + 65536])
        except BaseException:
            target.close()
            raise
        self.stream.close()
        self.stream = target
        self.budget.release(self.reserved)
        self.reserved = 0
        self.on_disk = True

    def write(self, data: bytes) -> None:
        if not self.on_disk:
            if self.reserved + len(data) > self.threshold:
                self._spill()
            elif self.budget.reserve(len(data)):
                self.reserved += len(data)
            else:
                # A response larger than the memory limit spills instead of being
                # dropped, or deadlocking other workers while waiting for memory.
                self._spill()
        self.stream.write(data)

    def read(self, *args: Any):
        return self.stream.read(*args)

    def readinto(self, *args: Any):
        return self.stream.readinto(*args)

    def seek(self, *args: Any):
        return self.stream.seek(*args)

    def tell(self):
        return self.stream.tell()

    def close(self) -> None:
        try:
            self.stream.close()
        finally:
            self.budget.release(self.reserved)
            self.reserved = 0


class DiskRows:
    """Small reference to a disk index. Iteration holds one compact row at a time."""
    def __init__(self, store_id: str, owner: Any = None):
        self.store_id, self.owner = store_id, owner
        self.path = result_db_path(store_id)
        self._count = None

    def connect(self) -> sqlite3.Connection:
        with RESULT_READERS_LOCK:
            # StreamingResponse may resume a sequential generator on another
            # worker thread; readers never use a connection concurrently.
            connection = sqlite3.connect(f"{self.path.as_uri()}?mode=ro", uri=True,
                                         factory=ResultConnection, check_same_thread=False)
            connection.store_id = self.store_id
            RESULT_READERS[self.store_id] = RESULT_READERS.get(self.store_id, 0) + 1
        try:
            configure_result_connection(connection, get_load_profile())
        except BaseException:
            connection.close()
            raise
        return connection

    def __len__(self) -> int:
        if self.owner is not None:
            return self.owner.count
        if self._count is None:
            with closing(self.connect()) as connection:
                self._count = connection.execute("SELECT count(*) FROM documents").fetchone()[0]
        return self._count

    def __iter__(self):
        with closing(self.connect()) as connection:
            for (compact,) in connection.execute("SELECT compact FROM documents ORDER BY date_sort DESC, rid"):
                yield json.loads(compact)

    def sort(self, **kwargs: Any) -> None:
        pass  # The date_sort index already supplies the default order.

    def counts(self) -> dict[str, int]:
        with closing(self.connect()) as connection:
            return dict(connection.execute("SELECT json_extract(compact, '$.type'), count(*) FROM documents GROUP BY json_extract(compact, '$.type')"))

    def is_legacy(self) -> bool:
        with closing(self.connect()) as connection:
            return "raw" in {r[1] for r in connection.execute("PRAGMA table_info(documents)")}

    def detail(self, *, rid: int | None = None, document_key: str | None = None) -> dict[str, Any] | None:
        with closing(self.connect()) as connection:
            legacy = "raw" in {r[1] for r in connection.execute("PRAGMA table_info(documents)")}
            fields = "compact,raw" if legacy else "compact,raw_file,raw_offset,raw_size"
            record = connection.execute("SELECT " + fields + " FROM documents WHERE " + ("rid=?" if rid is not None else "doc_key=?"), (rid if rid is not None else document_key,)).fetchone()
            if record is None:
                return None
            if legacy:
                raw = json.loads(record[1])
            else:
                with open_raw_record(*record[1:]) as source:
                    raw = json.load(source)
            return {**json.loads(record[0]), "raw": raw}


class DocumentStore:
    """SQLite contains only the index; full JSON is in independent gzip entries."""
    def __init__(self, copy_from: DiskRows | None = None, cancelled: threading.Event | None = None):
        self.store_id = uuid.uuid4().hex
        self.path = result_db_path(self.store_id)
        self.raw_name = self.store_id + ".raw"
        self.profile = dict(SEARCH_PROFILE.get() or get_load_profile())
        self.memory_budget = IntermediateMemory(self.profile["intermediate_memory_mb"])
        self.lock = threading.RLock()
        self.cancelled = cancelled if cancelled is not None else threading.Event()
        with RESULT_READERS_LOCK:
            self.connection = sqlite3.connect(self.path, check_same_thread=False)
            try:
                self.raw_stream = raw_pack_path(self.raw_name).open("w+b")
            except BaseException:
                self.connection.close()
                self.path.unlink(missing_ok=True)
                raise
            RESULT_WRITERS[self.store_id] = {self.raw_name}
        self.count = self.pending = 0
        try:
            legacy = copy_from is not None and copy_from.is_legacy()
            if copy_from is not None and not legacy:
                with closing(copy_from.connect()) as source:
                    # Raw references are immutable and shared; do not duplicate
                    # gigabytes of JSON on a manual retry.
                    source.backup(self.connection, pages=256)
            self.connection.execute("PRAGMA journal_mode=DELETE")
            self.connection.execute("PRAGMA synchronous=FULL")
            configure_result_connection(self.connection, self.profile)
            self.connection.execute("CREATE TABLE IF NOT EXISTS documents (rid INTEGER PRIMARY KEY, identity TEXT UNIQUE NOT NULL, doc_key TEXT NOT NULL, date_sort TEXT, document_key TEXT, compact TEXT NOT NULL, raw_file TEXT NOT NULL, raw_offset INTEGER NOT NULL, raw_size INTEGER NOT NULL)")
            self.connection.execute("CREATE INDEX IF NOT EXISTS doc_date ON documents(date_sort DESC)")
            self.connection.execute("CREATE INDEX IF NOT EXISTS doc_link ON documents(doc_key)")
            self.connection.execute("CREATE INDEX IF NOT EXISTS doc_raw_file ON documents(raw_file)")
            self.connection.commit()
            self.count = self.connection.execute("SELECT count(*) FROM documents").fetchone()[0]
            if legacy:
                with closing(copy_from.connect()) as source:
                    for compact, raw in source.execute("SELECT compact,raw FROM documents ORDER BY rid"):
                        row = json.loads(compact)
                        row["raw"] = json.loads(raw)
                        self.add(row)
                self.flush()
                if self.count != len(copy_from):
                    raise ValueError("Перенос результата не прошёл проверку количества документов")
        except BaseException:
            self.connection.close()
            self.raw_stream.close()
            with RESULT_READERS_LOCK:
                RESULT_WRITERS.pop(self.store_id, None)
                delete_result_files(self.store_id)
            raise

    def _commit(self) -> None:
        # Persist raw bytes before publishing their offsets in SQLite.
        self.raw_stream.flush()
        os.fsync(self.raw_stream.fileno())
        self.connection.commit()
        self.pending = 0

    def add(self, row: dict[str, Any]) -> None:
        if self.cancelled.is_set():
            raise RuntimeError("Запрос остановлен")
        raw = row.pop("raw", {})
        identity = json.dumps([row.get(k) for k in ("kkm_reg_id", "fs_number", "fd", "type")], ensure_ascii=False, separators=(",", ":"))
        doc_key = "~".join(str(row.get(k) if row.get(k) is not None else "") for k in ("kkm_reg_id", "fs_number", "fd", "document_key", "date_sort"))
        with self.lock:
            if self.connection is None or self.cancelled.is_set():
                raise RuntimeError("Запрос остановлен")
            previous = self.connection.execute("SELECT rid FROM documents WHERE identity=?", (identity,)).fetchone()
            rid = previous[0] if previous else self.connection.execute("SELECT coalesce(max(rid),0)+1 FROM documents").fetchone()[0]
            row["row_id"] = rid
            compact = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
            offset = self.raw_stream.tell()
            try:
                compressor = zlib.compressobj(level=1, wbits=31)
                for text in json.JSONEncoder(ensure_ascii=False, separators=(",", ":")).iterencode(raw):
                    for start in range(0, len(text), 32768):
                        self.raw_stream.write(compressor.compress(text[start:start + 32768].encode("utf-8")))
                self.raw_stream.write(compressor.flush())
                size = self.raw_stream.tell() - offset
                self.connection.execute("INSERT INTO documents(rid,identity,doc_key,date_sort,document_key,compact,raw_file,raw_offset,raw_size) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(identity) DO UPDATE SET doc_key=excluded.doc_key,date_sort=excluded.date_sort,document_key=excluded.document_key,compact=excluded.compact,raw_file=excluded.raw_file,raw_offset=excluded.raw_offset,raw_size=excluded.raw_size", (rid, identity, doc_key, row.get("date_sort") or "", row.get("document_key") or "unknown", compact, self.raw_name, offset, size))
            except BaseException:
                self.raw_stream.seek(offset)
                self.raw_stream.truncate()
                raise
            if previous is None:
                self.count += 1
            self.pending += 1
            if self.pending >= self.profile["write_batch"]:
                self._commit()

    def flush(self) -> None:
        with self.lock:
            if self.connection is not None and self.pending:
                self._commit()

    def rows(self) -> DiskRows:
        return DiskRows(self.store_id, self)

    def _compact_raw_if_needed(self) -> None:
        size = self.raw_stream.tell()
        live = self.connection.execute("SELECT coalesce(sum(raw_size),0) FROM documents WHERE raw_file=?", (self.raw_name,)).fetchone()[0]
        wasted = size - live
        if wasted < 16 * 1024 * 1024 or wasted < size * .3:
            return
        new_name = uuid.uuid4().hex + ".raw"
        new_path = raw_pack_path(new_name)
        with RESULT_READERS_LOCK:
            RESULT_WRITERS[self.store_id].add(new_name)
        try:
            self.connection.execute("CREATE TEMP TABLE raw_repack_map (rid INTEGER PRIMARY KEY, raw_offset INTEGER NOT NULL)")
            with new_path.open("w+b") as target:
                cursor = self.connection.execute("SELECT rid,raw_offset,raw_size FROM documents WHERE raw_file=? ORDER BY rid", (self.raw_name,))
                for rid, offset, length in cursor:
                    start = target.tell()
                    self.raw_stream.seek(offset)
                    remaining = length
                    while remaining:
                        chunk = self.raw_stream.read(min(remaining, 65536))
                        if not chunk:
                            raise ValueError("Неполный архив при очистке")
                        target.write(chunk)
                        remaining -= len(chunk)
                    self.connection.execute("INSERT INTO raw_repack_map VALUES(?,?)", (rid, start))
                target.flush()
                os.fsync(target.fileno())
            self.connection.execute("UPDATE documents SET raw_file=?,raw_offset=(SELECT raw_offset FROM raw_repack_map WHERE raw_repack_map.rid=documents.rid) WHERE raw_file=?", (new_name, self.raw_name))
            self.connection.execute("DROP TABLE raw_repack_map")
            self.connection.commit()
        except Exception:
            self.connection.rollback()
            new_path.unlink(missing_ok=True)
            LOGGER.exception("Очистка архива отложена; исходные данные сохранены")
            return
        self.raw_stream.close()
        try:
            raw_pack_path(self.raw_name).unlink(missing_ok=True)
        except OSError:
            pass  # Mark-and-sweep will reclaim the redundant old pack later.
        self.raw_name = new_name
        self.raw_stream = new_path.open("r+b")
        self.raw_stream.seek(0, os.SEEK_END)

    def close(self) -> None:
        with self.lock:
            if self.connection is not None:
                connection, raw_stream = self.connection, self.raw_stream
                try:
                    self._commit()
                    if not self.cancelled.is_set():
                        self._compact_raw_if_needed()
                finally:
                    self.connection = None
                    connection.close()
                    self.raw_stream.close()


def delete_result_files(store_id: str) -> None:
    path = result_db_path(store_id)
    path.unlink(missing_ok=True)
    for suffix in ("-journal", "-wal", "-shm"):
        path.with_name(path.name + suffix).unlink(missing_ok=True)
    raw_pack_path(store_id + ".raw").unlink(missing_ok=True)


def remove_unpublished_store(store: DocumentStore) -> None:
    with RESULT_READERS_LOCK:
        RESULT_WRITERS.pop(store.store_id, None)
        delete_result_files(store.store_id)
        # A finished compaction may have given this unpublished pack a fresh name.
        raw_pack_path(store.raw_name).unlink(missing_ok=True)


SEARCH_STORE: ContextVar[DocumentStore | None] = ContextVar("ofd_document_store", default=None)


class DocumentStream:
    def __init__(self, stream: Any, buffer_size: int, array_key: str = "documents"):
        self.stream, self.buffer_size, self.array_key = stream, buffer_size, array_key
        self._metadata = None

    def metadata(self) -> dict[str, Any]:
        if self._metadata is None:
            self.stream.seek(0)
            self._metadata = read_json_without_array(self.stream, self.array_key, self.buffer_size)
        return self._metadata

    def documents(self):
        self.stream.seek(0)
        for document in json_stream.items(self.stream, self.array_key + ".item", use_float=False, buf_size=self.buffer_size):
            yield python_json_numbers(document)

    def close(self) -> None:
        self.stream.close()

# Быстрый основной проход. Если часть запросов не проходит, программа сама
# повторяет только их с меньшей параллельностью.
DEFAULT_DOCUMENT_CONCURRENCY = 120
KKT_CONCURRENCY = 32
RETRY_CONCURRENCY = 24
FINAL_RETRY_CONCURRENCY = 6
CACHE_TTL_MINUTES = 30

# Internal UI type keys used by filters and saved results.
# Native YaOFD methods are selected by build_document_tasks.
DOCUMENT_TYPES: dict[str, dict[str, str | None]] = {
    "registration": {"api": None, "label": "Регистрация"},
    "reregistration": {"api": "FISCAL_REPORT_CORRECTION", "label": "Перерегистрация"},
    "close": {"api": "CLOSE_ARCHIVE", "label": "Закрытие ФН"},
    "ticket": {"api": "TICKET", "label": "Кассовый чек"},
    "open_shift": {"api": "OPEN_SHIFT", "label": "Открытие смены"},
    "close_shift": {"api": "CLOSE_SHIFT", "label": "Закрытие смены"},
    "receipt_correction": {"api": "RECEIPT_CORRECTION", "label": "Чек коррекции"},
    "bso": {"api": "BSO", "label": "БСО"},
    "bso_correction": {"api": "BSO_CORRECTION", "label": "БСО коррекции"},
}

IRKKT_STATUSES = {"FNS_RESPONSE", "FNS_ERROR", "FLC_ERROR", "FNS_NO_RESPONSE"}

TOKEN_CACHE: dict[str, dict[str, Any]] = {}
SEARCH_LOCK = asyncio.Lock()
ACTIVE_SEARCH_TASK: asyncio.Task[Any] | None = None
ACTIVE_REQUEST: dict[str, Any] | None = None
SEARCH_STATE_FILE = APP_DATA_DIR / "last_search.json"
HISTORY_STATE_FILE = APP_DATA_DIR / "result_history.json"
HISTORY_PREVIOUS_STORE_ID: str | None = None
HISTORY_INITIALIZED = False
HISTORY_LAST_INFO: dict[str, Any] = {"used_gb": 0, "snapshots": 0}

STATE: dict[str, Any] = {
    "running": False,
    "stage": "Готово",
    "done": 0,
    "total": 0,
    "found": 0,
    "errors": 0,
    "message": "",
    "cancelled": False,
    "error": "",
    "history_revision": int(time.time() * 1000),
}

# LAST_SEARCH содержит внутренний контекст для ручного повтора failed tasks.
# LAST_RESPONSE — готовый пользовательский результат. Он дополнительно хранится
# на диске, поэтому закрытие/обновление браузерной вкладки не стирает выборку.
LAST_SEARCH: dict[str, Any] = {
    "rows": [],
    "failed_tasks": [],
    "meta": {},
}
LAST_RESPONSE: dict[str, Any] | None = None
LEGACY_STORE_TO_MIGRATE: str | None = None


def load_saved_search_state() -> None:
    global LAST_RESPONSE, LEGACY_STORE_TO_MIGRATE
    if not SEARCH_STATE_FILE.exists():
        return
    store = None
    original_store_id = None
    try:
        with SEARCH_STATE_FILE.open("rb") as stream:
            data = read_json_without_array(stream, "result.rows")
        result, retry_context = data.get("result"), data.get("retry_context")
        migrated = False
        if isinstance(result, dict):
            store_id = result.get("store_id")
            if store_id:
                rows = DiskRows(store_id)
                if not rows.path.is_file():
                    raise ValueError("Не найден дисковый индекс последнего поиска")
                if rows.is_legacy():
                    # Do not block server startup on a multi-gigabyte conversion.
                    LEGACY_STORE_TO_MIGRATE = rows.store_id
            else:
                # One-time streaming migration of old last_search.json with raw.
                store = DocumentStore()
                with SEARCH_STATE_FILE.open("rb") as stream:
                    for row in json_stream.items(stream, "result.rows.item", use_float=False):
                        store.add(python_json_numbers(row))
                store.close()
                rows = store.rows()
                result.update(store_id=store.store_id, paged=True, total_rows=len(rows), rows=[])
                migrated = True
            LAST_RESPONSE = result
            LAST_SEARCH["rows"] = rows
        if isinstance(retry_context, dict):
            LAST_SEARCH.update(failed_tasks=retry_context.get("failed_tasks") or [], meta=retry_context.get("meta") or {})
            query_request = LAST_SEARCH["meta"].get("request") or {}
            if any(query_request.get(key) for key in ('query_conditions', 'query_terms', 'rnm',
                    'kkt_factory_number', 'fs_number', 'internal_name', 'retail_place', 'address')):
                for task in LAST_SEARCH["failed_tasks"]:
                    task["query_request"] = query_request
        if migrated and persist_search_state():
            # The old huge inline database is redundant after an atomic switch.
            if original_store_id:
                delete_result_files(original_store_id)
            cleanup_result_stores(None, clear_history=True, publish_current=True)
            STATE.update(stage="Готово", message="Сохранённые документы перенесены в компактный индекс")
    except Exception:
        LOGGER.exception("Не удалось восстановить последний результат поиска")
    finally:
        if store is not None:
            store.close()


def persist_search_state(result: dict[str, Any] | None = None, retry_context: dict[str, Any] | None = None) -> bool:
    result = LAST_RESPONSE if result is None else result
    retry_context = LAST_SEARCH if retry_context is None else retry_context
    if result is None:
        return False
    temp = SEARCH_STATE_FILE.with_suffix(".tmp")
    try:
        with temp.open("w", encoding="utf-8") as stream:
            stream.write('{"version":2,"saved_at":')
            json.dump(datetime.now().isoformat(timespec="seconds"), stream)
            stream.write(',"result":')
            json.dump(result, stream, ensure_ascii=False, separators=(",", ":"))
            stream.write(',"retry_context":{"failed_tasks":[')
            for index, task in enumerate(retry_context.get("failed_tasks") or []):
                if index:
                    stream.write(",")
                json.dump({key: value for key, value in task.items() if key != "query_request"}, stream, ensure_ascii=False, separators=(",", ":"))
            stream.write('],"meta":')
            json.dump(retry_context.get("meta") or {}, stream, ensure_ascii=False, separators=(",", ":"))
            stream.write("}}")
            stream.flush()
            os.fsync(stream.fileno())
        temp.replace(SEARCH_STATE_FILE)
        return True
    except Exception:
        LOGGER.exception("Не удалось сохранить последний результат поиска")
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass
        return False


def snapshot_files(store_id: str) -> set[Path]:
    path = result_db_path(store_id)
    files = {path, *(path.with_name(path.name + suffix) for suffix in ("-journal", "-wal", "-shm"))}
    # Do not lease an internal GC inspection, or closing it would recurse into GC.
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as connection:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(documents)")}
        if "compact" not in columns or not {"raw", "raw_file"}.intersection(columns):
            raise ValueError("Неизвестный формат индекса; очистка отложена")
        if "raw_file" in columns:
            for (name,) in connection.execute("SELECT DISTINCT raw_file FROM documents"):
                if not isinstance(name, str):
                    raise ValueError("Некорректная ссылка на архив; очистка отложена")
                files.add(raw_pack_path(name))
    if any(not file.is_file() for file in files if file.suffix == ".raw"):
        raise ValueError("Архив результата не найден; очистка отложена")
    return files


def history_storage_info() -> dict[str, Any]:
    global HISTORY_LAST_INFO
    with RESULT_READERS_LOCK:
        files = [path for path in RESULTS_DIR.iterdir() if path.is_file() and
                 re.fullmatch(r"[0-9a-f]{32}\.(?:sqlite(?:-(?:journal|wal|shm))?|raw)", path.name)]
        size = 0
        for path in files:
            try:
                size += path.stat().st_size
            except FileNotFoundError:
                pass
        current = (LAST_RESPONSE or {}).get("store_id")
        count = sum(path.suffix == ".sqlite" and (path.stem not in RESULT_WRITERS or path.stem == current) for path in files)
        HISTORY_LAST_INFO = {"used_bytes": size, "used_gb": round(size / 1024 ** 3, 3), "snapshots": count,
                "soft_limit_gb": 5, "pending_deletions": len(HISTORY_PENDING_DELETIONS),
                "busy": bool(STATE["running"] or RESULT_WRITERS), "clearing": HISTORY_CLEARING,
                "history_revision": STATE["history_revision"], "current_store_id": current}
        return dict(HISTORY_LAST_INFO)


def cleanup_after_reader_close() -> None:
    try:
        cleanup_result_stores()
    except (OSError, ValueError):
        LOGGER.exception("Отложенная очистка истории не выполнена")


def cleanup_result_stores(previous_store_id: str | None = None, *, clear_history: bool = False,
                          publish_current: bool = False) -> dict[str, Any]:
    global HISTORY_PREVIOUS_STORE_ID, HISTORY_INITIALIZED
    # Serialize GC with new leases and in-progress writers. A published current
    # snapshot, shared packs and active exports must survive every cleanup.
    with RESULT_READERS_LOCK:
        current = (LAST_RESPONSE or {}).get("store_id")
        # LAST_RESPONSE changes just before last_search.json is atomically
        # written. An export finishing in that gap must not reclaim the last
        # durable snapshot. Only the post-persist publisher may cross this gate.
        if current in RESULT_WRITERS and not publish_current:
            return history_storage_info()
        if current is None and SEARCH_STATE_FILE.exists():
            raise ValueError("Последний результат не восстановлен; очистка отложена для сохранности данных")
        paths = {path.stem: path for path in RESULTS_DIR.glob("*.sqlite") if re.fullmatch(r"[0-9a-f]{32}", path.stem)}
        if current is not None and current not in paths:
            raise ValueError("Индекс текущего результата не найден; очистка отложена")
        if publish_current:
            RESULT_WRITERS.pop(current, None)
            RESULT_WRITERS.pop(previous_store_id, None)
        if not HISTORY_INITIALIZED:
            try:
                saved = json.loads(HISTORY_STATE_FILE.read_text(encoding="utf-8"))
                HISTORY_PREVIOUS_STORE_ID = saved.get("previous_store_id") if saved.get("current_store_id") == current else saved.get("current_store_id")
            except (OSError, ValueError, AttributeError):
                candidates = [path for key, path in paths.items() if key != current and key not in RESULT_WRITERS]
                HISTORY_PREVIOUS_STORE_ID = max(candidates, key=lambda path: path.stat().st_mtime).stem if candidates else None
            HISTORY_INITIALIZED = True
        previous = previous_store_id if previous_store_id is not None else HISTORY_PREVIOUS_STORE_ID
        if clear_history or not isinstance(previous, str) or previous == current or previous not in paths:
            previous = None
        intended = {key for key in (current, previous) if key in paths}
        protected = intended | set(RESULT_READERS)
        try:
            references = {key: snapshot_files(key) for key in protected if key in paths and key not in RESULT_WRITERS}
            pair_files = set().union(*(references.get(key, set()) for key in intended))
            pair_bytes = sum(path.stat().st_size for path in pair_files if path.exists())
            if previous and pair_bytes > HISTORY_SOFT_LIMIT_BYTES:
                intended.discard(previous)
                previous = None
            temporary = HISTORY_STATE_FILE.with_suffix(".tmp")
            with temporary.open("w", encoding="utf-8") as stream:
                json.dump({"current_store_id": current, "previous_store_id": previous}, stream)
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(HISTORY_STATE_FILE)
        except (OSError, ValueError, sqlite3.Error):
            LOGGER.exception("Очистка истории отложена: не удалось проверить или сохранить ссылки")
            if clear_history:
                raise ValueError("История не удалена: не удалось проверить сохранность текущего результата")
            return history_storage_info()
        HISTORY_PREVIOUS_STORE_ID = previous
        HISTORY_PENDING_DELETIONS.clear()
        keep = intended | set(RESULT_READERS) | set(RESULT_WRITERS)
        for key, path in paths.items():
            if key not in intended and key in RESULT_READERS:
                HISTORY_PENDING_DELETIONS.add(key)
            if key not in keep:
                try:
                    path.unlink()
                    for suffix in ("-journal", "-wal", "-shm"):
                        path.with_name(path.name + suffix).unlink(missing_ok=True)
                except OSError:
                    keep.add(key)
                    HISTORY_PENDING_DELETIONS.add(key)
        try:
            referenced = set().union(*(snapshot_files(key) for key in keep if key in paths and key not in RESULT_WRITERS))
            referenced.update(raw_pack_path(name) for names in RESULT_WRITERS.values() for name in names)
        except (OSError, ValueError, sqlite3.Error):
            LOGGER.exception("Очистка архивов отложена: не удалось проверить ссылки")
            return history_storage_info()
        for path in RESULTS_DIR.glob("*.raw"):
            if re.fullmatch(r"[0-9a-f]{32}\.raw", path.name) and path not in referenced:
                try:
                    path.unlink()
                except OSError:
                    pass
        return history_storage_info()


def close_search_store() -> None:
    """Release cancelled/failed scratch results; keep both published contexts."""
    store = SEARCH_STORE.get()
    if store is None:
        return
    store.cancelled.set()
    try:
        store.close()
    finally:
        saved_rows = LAST_SEARCH.get("rows")
        keep = {(LAST_RESPONSE or {}).get("store_id"), getattr(saved_rows, "store_id", None)}
        if store.store_id not in keep:
            try:
                remove_unpublished_store(store)
            except OSError:
                pass


async def finish_storage_work(function: Any, *args: Any, **kwargs: Any) -> Any:
    """Cancellation waits for disk work, so clearing cannot race a late write."""
    worker = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
    cancelled = False
    while True:
        try:
            result = await asyncio.shield(worker)
            break
        except asyncio.CancelledError:
            if worker.done():
                raise
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError
    return result


def clear_all_search_results() -> dict[str, Any]:
    global LAST_RESPONSE, LEGACY_STORE_TO_MIGRATE, HISTORY_PREVIOUS_STORE_ID, HISTORY_INITIALIZED
    with RESULT_READERS_LOCK:
        # Remove the durable restore pointer before deleting any documents.
        SEARCH_STATE_FILE.unlink(missing_ok=True)
        SEARCH_STATE_FILE.with_suffix(".tmp").unlink(missing_ok=True)
        LAST_RESPONSE = None
        LAST_SEARCH.update(rows=[], failed_tasks=[], meta={})
        quick_operations_for_store.cache_clear()
        LEGACY_STORE_TO_MIGRATE = None
        HISTORY_PREVIOUS_STORE_ID = None
        HISTORY_INITIALIZED = True
        # SEARCH_LOCK is held and the cancelled task has finished all disk work.
        RESULT_WRITERS.clear()
        STATE.update(running=False, stage="История очищена", done=0, total=0, found=0,
                     errors=0, message="Все результаты запросов удалены", cancelled=False,
                     error="", batch=None, history_revision=STATE["history_revision"] + 1)
        return cleanup_result_stores(clear_history=True)


def effective_concurrency(requested: int) -> int:
    return max(1, min(requested, SEARCH_CONCURRENCY_CAP.get()))


async def run_bounded_workers(items: list[Any], worker: Any, concurrency: int) -> None:
    """At most N coroutine tasks, not one waiting task for every KKT/FN."""
    iterator = iter(items)
    async def consume() -> None:
        for item in iterator:
            await worker(item)
    pending = [asyncio.create_task(consume()) for _ in range(min(len(items), concurrency))]
    try:
        await asyncio.gather(*pending)
    finally:
        for task in pending:
            if not task.done():
                task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


load_saved_search_state()

app = FastAPI(title="ЯОФД — фискальные документы", version=VERSION)


class LocalApiMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http' or not scope['path'].startswith('/api/'):
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        origin = headers.get('origin')
        expected_origin = f'{scope["scheme"]}://{headers.get("host", "")}'
        if (headers.get('sec-fetch-site') in {'cross-site', 'same-site'}
                or (origin is not None and origin != expected_origin)):
            response = JSONResponse({"detail": "Откройте интерфейс ЯОФД в его локальной вкладке."}, status_code=403)
            await response(scope, receive, send)
            return

        async def send_without_caching_keys(message):
            if message['type'] == 'http.response.start' and scope['path'].startswith('/api/keys'):
                MutableHeaders(scope=message)['Cache-Control'] = 'no-store'
            await send(message)

        await self.app(scope, receive, send_without_caching_keys)


app.add_middleware(LocalApiMiddleware)


@app.exception_handler(RequestValidationError)
async def invalid_api_request(request: Request, error: RequestValidationError) -> JSONResponse:
    detail = [{key: item[key] for key in ('loc', 'type')}
              for item in error.errors()]
    return JSONResponse({"detail": detail}, status_code=422)

async def migrate_saved_store_background() -> None:
    global LAST_RESPONSE, ACTIVE_SEARCH_TASK, LEGACY_STORE_TO_MIGRATE
    original_id = LEGACY_STORE_TO_MIGRATE
    cancelled = threading.Event()
    store = None
    worker = None
    published = False

    def convert() -> DocumentStore:
        converted = DocumentStore(copy_from=DiskRows(original_id), cancelled=cancelled)
        try:
            converted.close()
        except BaseException:
            remove_unpublished_store(converted)
            raise
        return converted

    try:
        async with SEARCH_LOCK:
            STATE.update(running=True, cancelled=False, error="", stage="Перенос сохранённых документов",
                         message="Перенос большого результата может занять время; прежние документы доступны", done=0, total=0)
            SEARCH_PROFILE.set(get_load_profile())
            worker = asyncio.create_task(asyncio.to_thread(convert))
            store = await asyncio.shield(worker)
            old_response = LAST_RESPONSE
            old_rows = LAST_SEARCH["rows"]
            new_response = {**old_response, "store_id": store.store_id, "total_rows": store.count, "paged": True, "rows": []}
            LAST_RESPONSE = new_response
            LAST_SEARCH["rows"] = store.rows()
            # This tiny metadata write is atomic; do not await between switching
            # RAM references and persisting, so cancellation cannot split them.
            if persist_search_state():
                published = True
                LEGACY_STORE_TO_MIGRATE = None
                await asyncio.to_thread(cleanup_result_stores, None, clear_history=True, publish_current=True)
                STATE.update(stage="Готово", message="Сохранённые документы перенесены в компактный индекс")
            else:
                LAST_RESPONSE, LAST_SEARCH["rows"] = old_response, old_rows
                remove_unpublished_store(store)
                STATE.update(stage="Ошибка переноса", message="Старый результат сохранён; не удалось записать новое состояние")
    except asyncio.CancelledError:
        cancelled.set()
        if worker is not None:
            try:
                completed = await worker
                if not published:
                    remove_unpublished_store(completed)
            except (Exception, asyncio.CancelledError):
                pass
        if not published:
            STATE.update(stage="Перенос остановлен", message="Прежний результат сохранён", cancelled=True)
    except Exception:
        LOGGER.exception("Перенос результата отложен; прежний результат сохранён")
        STATE.update(stage="Ошибка переноса", message="Прежний результат сохранён. Подробности в журнале.")
    finally:
        STATE["running"] = False
        if ACTIVE_SEARCH_TASK is asyncio.current_task():
            ACTIVE_SEARCH_TASK = None


@app.on_event("startup")
async def start_saved_store_migration() -> None:
    global ACTIVE_SEARCH_TASK
    if LEGACY_STORE_TO_MIGRATE:
        STATE["running"] = True
        ACTIVE_SEARCH_TASK = asyncio.create_task(migrate_saved_store_background(), name="migrate-result-index")
    else:
        try:
            await asyncio.to_thread(cleanup_result_stores)
        except (OSError, ValueError):
            LOGGER.exception("Очистка истории при запуске отложена")



class QueryCondition(BaseModel):
    # CSV creates typed chips. Keep identifiers as strings (including leading zeroes).
    type: Literal["rnm", "kkt", "fn", "fd", "fpd", "internal", "retail", "address", "shift"]
    completeness: Literal["full", "partial"]
    data: str

    @field_validator("data")
    @classmethod
    def nonempty_data(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("Значение условия не должно быть пустым")
        return value


class SearchRequest(BaseModel):
    date_from: str
    date_to: str
    time_from: str = "00:00"
    time_to: str = "23:59"
    refresh_kkt: bool = False
    load_kkt_names: bool = False
    load_fns_data: bool = False
    ya_api_parallelism: Literal[1, 2, 4, 8, 16] = 16
    document_types: list[str] = Field(
        default_factory=lambda: ["registration", "reregistration", "close"]
    )
    # Быстрые условия верхней панели. Несколько значений объединяются по ИЛИ:
    # удобно добавить три РНМ и запросить только эти три кассы.
    query_terms: list[str] = Field(default_factory=list)
    query_conditions: list[QueryCondition] = Field(default_factory=list)
    # Точные/расширенные фильтры по каталогу ККТ. Между полями действует И.
    rnm: str = ""
    kkt_factory_number: str = ""
    fs_number: str = ""
    internal_name: str = ""
    retail_place: str = ""
    address: str = ""
    shift_num: str = ""
    irkkt_statuses: list[str] = Field(default_factory=list)
    concurrency: int = Field(default=DEFAULT_DOCUMENT_CONCURRENCY, ge=20, le=200)


class ApiKeyAddRequest(BaseModel):
    api_key: str


class ApiKeySelectRequest(BaseModel):
    profile_id: str


class LocalFilterRequest(BaseModel):
    store_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    terms: list[str] = Field(default_factory=list, max_length=10000)
    conditions: list[QueryCondition] = Field(default_factory=list, max_length=10000)
    document_types: list[str] = Field(default_factory=lambda: list(DOCUMENT_TYPES), max_length=32)
    date_from: str = ""
    date_to: str = ""
    advanced: dict[str, str] = Field(default_factory=dict)
    sort_key: Literal["date_sort", "inserted_at_sort", "type", "kkm_internal_name", "kkm_reg_id", "kkm_factory_number", "fs_number", "fd", "fpd", "shift", "amount", "fns_flc_status", "fns_status", "inserted_at", "address"] = "date_sort"
    sort_dir: Literal["asc", "desc"] = "desc"
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=50, ge=1, le=1000)


LOCAL_FIELD_KEYS = {"rnm": "kkm_reg_id", "kkt": "kkm_factory_number", "fn": "fs_number", "fd": "fd", "fpd": "fpd", "shift": "shift", "internal": "kkm_internal_name", "retail": "retail_place", "address": "address"}
LOCAL_SEARCH_KEYS = ("date", "inserted_at", "type", "raw_type", "kkm_internal_name", "kkm_reg_id", "kkm_factory_number", "fs_number", "fd", "fpd", "shift", "amount", "fns_flc_status", "fns_status", "fns_description", "retail_place", "address")


def local_cell_text(value: Any) -> str:
    return str(value if value is not None else "").strip()


def local_predicate(request: LocalFilterRequest):
    types = set(request.document_types)
    all_types = set(DOCUMENT_TYPES).issubset(types)
    terms = [clean_text(term).lower() for term in request.terms if clean_text(term)]
    full, fragments = {}, {}
    for condition in request.conditions:
        value = condition.data.strip() if condition.type == "fpd" else condition.data.strip().lower()
        if condition.completeness == "full":
            full.setdefault(condition.type, set()).add(value)
        else:
            fragments.setdefault(condition.type, []).append(value)
    advanced = [(LOCAL_FIELD_KEYS[k], v.strip().lower()) for k, v in request.advanced.items() if k in LOCAL_FIELD_KEYS and v.strip()]
    status = request.advanced.get("status", "").strip().lower()
    if all_types and not terms and not request.conditions and not advanced and not status and not request.date_from and not request.date_to:
        return lambda compact: True

    def matches(compact: str) -> bool:
        row = json.loads(compact)
        kind = row.get("document_key", "unknown")
        if not types or (kind == "unknown" and not all_types) or (kind != "unknown" and kind not in types):
            return False
        date = str(row.get("date_sort") or "")
        if request.date_from and (not date or date < request.date_from):
            return False
        if request.date_to and date and date > request.date_to:
            return False
        if not terms and not request.conditions and not advanced and not status:
            return True
        values = {k: local_cell_text(row.get(k)).lower() for k in LOCAL_SEARCH_KEYS}
        if any(value not in values.get(key, "") for key, value in advanced):
            return False
        if status and not any(status in values.get(k, "") for k in ("fns_flc_status", "fns_status", "fns_description")):
            return False
        if not terms and not request.conditions:
            return True
        if any(term in value for term in terms for value in values.values()):
            return True
        for kind, wanted in full.items():
            key = LOCAL_FIELD_KEYS.get(kind)
            actual = local_cell_text(row.get(key)) if kind == "fpd" else values.get(key, "")
            if actual in wanted:
                return True
        for kind, wanted in fragments.items():
            key = LOCAL_FIELD_KEYS.get(kind)
            actual = local_cell_text(row.get(key)) if kind == "fpd" else values.get(key, "")
            if any(value in actual for value in wanted):
                return True
        return False
    return matches


def natural_compare(left: str, right: str) -> int:
    try:
        a, b = float(left), float(right)
        if math.isfinite(a) and math.isfinite(b):
            return (a > b) - (a < b)
    except ValueError:
        pass
    split = lambda text: [(0, int(part)) if part.isdigit() else (1, part.lower().replace("ё", "е")) for part in re.split(r"(\d+)", text)]
    a, b = split(left), split(right)
    return (a > b) - (a < b)


def local_connection(request: LocalFilterRequest) -> sqlite3.Connection:
    rows = DiskRows(request.store_id)
    if not rows.path.is_file():
        raise HTTPException(status_code=404, detail="Этот результат уже заменён. Восстанови последний поиск.")
    connection = rows.connect()
    connection.create_function("matches", 1, local_predicate(request), deterministic=True)
    connection.create_function("sort_value", 1, lambda compact: local_cell_text(json.loads(compact).get(request.sort_key)), deterministic=True)
    connection.create_collation("NATURAL_RU", natural_compare)
    return connection


def query_local_page(request: LocalFilterRequest, cancelled: threading.Event | None = None) -> dict[str, Any]:
    page_size = min(request.page_size, get_load_profile()["page_rows"])
    with closing(local_connection(request)) as connection:
        if cancelled is not None:
            connection.set_progress_handler(lambda: int(cancelled.is_set()), 1000)
        counts = dict(connection.execute("SELECT document_key,count(*) FROM documents WHERE matches(compact) GROUP BY document_key"))
        total = sum(counts.values())
        page = min(request.page, max(1, (total + page_size - 1) // page_size))
        order = "ASC" if request.sort_dir == "asc" else "DESC"
        sort_expression = "date_sort" if request.sort_key == "date_sort" else "sort_value(compact) COLLATE NATURAL_RU"
        records = connection.execute(f"SELECT compact FROM documents WHERE matches(compact) ORDER BY {sort_expression} {order},rid LIMIT ? OFFSET ?", (page_size, (page - 1) * page_size))
        rows = [json.loads(record[0]) for record in records]
    return {"rows": rows, "filtered_count": total, "type_counts": counts, "page": page, "page_size": page_size}


RECEIPT_FIELD_LABELS = {
    "user": "Пользователь", "userName": "Пользователь", "userInn": "ИНН пользователя", "inn": "ИНН",
    "operator": "Кассир", "operatorName": "Имя кассира", "operatorInn": "ИНН кассира", "cashier": "Кассир", "cashierInn": "ИНН кассира",
    "taxationType": "Система налогообложения", "taxationSystem": "Система налогообложения", "appliedTaxationType": "Система налогообложения",
    "operationType": "Признак расчёта", "calculationType": "Тип расчёта", "paymentType": "Признак способа расчёта",
    "calculationTypeSign": "Признак способа расчёта", "calculationSubjectSign": "Признак предмета расчёта", "productType": "Признак предмета расчёта",
    "totalSum": "Итого", "resultSum": "Итоговая сумма", "cashSum": "Оплата наличными", "cashTotalSum": "Оплата наличными",
    "electronicSum": "Оплата безналичными", "ecashTotalSum": "Оплата безналичными", "ecashSum": "Сумма безналичной оплаты",
    "prepaidSum": "Предоплата", "prepaymentSum": "Предоплата", "postpaymentSum": "Постоплата", "creditSum": "Оплата в кредит",
    "provisionSum": "Встречное предоставление", "counterSubmissionSum": "Встречное предоставление",
    "agentSum": "Сумма агента", "paymentAgentSum": "Сумма платёжного агента", "agentFee": "Вознаграждение агента",
    "agentCommission": "Комиссия агента", "commissionSum": "Сумма комиссии", "commission": "Комиссия", "commissionAmount": "Сумма комиссии", "feeSum": "Сумма сбора",
    "receiptCode": "Код чека", "requestNumber": "Номер чека за смену", "kktNumber": "Номер ККТ", "kktModel": "Модель ККТ", "fiscalDriveModel": "Модель ФН",
    "ffdVersion": "Версия ФФД", "fiscalFormatVersion": "Версия ФФД", "fiscalDocumentVersion": "Версия ФФД",
    "address": "Адрес", "paymentAddress": "Адрес расчётов", "retailAddress": "Адрес места установки", "retailPlaceAddress": "Адрес места расчётов",
    "retailPlace": "Место расчётов", "paymentPlace": "Место расчётов", "ofdInn": "ИНН ОФД", "ofdName": "ОФД", "fnsUrl": "Сайт ФНС",
    "name": "Наименование", "quantity": "Количество", "price": "Цена", "sum": "Сумма", "items": "Позиции", "itemsCount": "Количество позиций",
    "taxes": "Налоги", "nds": "Ставка НДС", "ndsType": "Ставка НДС", "ndsRate": "Ставка НДС", "ndsSum": "Сумма НДС",
    "nds0": "Сумма расчётов с НДС 0%", "ndsNo": "Сумма расчётов без НДС",
    "correctionType": "Тип коррекции", "correctionReason": "Основание коррекции", "correctionDescription": "Описание коррекции",
    "correctionDate": "Дата основания коррекции", "correctionNumber": "Номер основания коррекции", "reason": "Основание", "date": "Дата", "number": "Номер",
    "registrationNumber": "Регистрационный номер", "kkmRegId": "РНМ", "kkmFactoryNumber": "ЗН ККТ", "fiscalDriveNumber": "ЗН ФН", "fsFactoryNumber": "ЗН ФН",
    "fiscalDocumentNumber": "ФД", "fiscalSign": "ФПД", "transactionDate": "Дата и время ФД", "shiftNum": "Смена", "shiftNumber": "Смена",
    "insertedAt": "Поступление в ОФД", "fnsFlcStatus": "Статус ФЛК ФНС", "fnsStatus": "Код ФНС", "fnsDescription": "Описание ФНС", "fnsConfirmation": "Подтверждение ФНС",
    "fiscalReport": "Данные регистрации", "fiscalReportCorrection": "Данные перерегистрации", "closeArchive": "Данные закрытия ФН",
    "ticket": "Данные чека", "receiptCorrection": "Данные коррекции", "bso": "Данные БСО", "bsoCorrection": "Данные коррекции БСО", "openShift": "Данные открытия смены", "closeShift": "Данные закрытия смены",
    "productCodeNew": "Коды товара и маркировки", "productCode": "Код товара", "gs1m": "Код маркировки", "gs1": "Код товара (GS1)",
    "ean8": "Код товара (EAN-8)", "ean13": "Код товара (EAN-13)", "itf14": "Код товара (ITF-14)", "undefined": "Код товара неустановленного формата",
    "kmk": "Короткий код маркировки", "mi": "Идентификационный знак мехового изделия", "egais2": "Код товара (ЕГАИС 2.0)", "egais3": "Код товара (ЕГАИС 3.0)",
    "rawProductCode": "Исходный код товара", "productIdType": "Тип кода товара", "gtin": "Международный номер товара", "sernum": "Серийный номер товара",
    "labelCodeProcessMode": "Режим обработки маркировки", "labelCodeProcesMode": "Режим обработки маркировки", "checkingProdInformationResult": "Результат проверки товара",
    "checkingLabeledProdResult": "Результат проверки маркировки", "controlCode": "Контрольный код маркировки", "labeledProdFractionalQuantity": "Дробное количество маркированного товара",
    "fractionalPart": "Дробная часть количества", "numerator": "Числитель", "denominator": "Знаменатель", "itemsQuantityMeasure": "Единица измерения количества",
    "paymentAgentByProductType": "Признак агента по предмету расчёта", "paymentAgentType": "Признак платёжного агента", "paymentAgentData": "Данные платёжного агента",
    "providerInn": "ИНН поставщика", "providerData": "Данные поставщика", "providerPhone": "Телефон поставщика", "providerName": "Название поставщика",
    "transferOperatorName": "Название оператора перевода", "transferOperatorAddress": "Адрес оператора перевода", "transferOperatorInn": "ИНН оператора перевода",
    "paymentAgentOperation": "Операция платёжного агента", "paymentAgentPhone": "Телефон платёжного агента", "paymentOperatorPhone": "Телефон оператора приёма платежей", "transferOperatorPhone": "Телефон оператора перевода",
    "industryReceiptRequisite": "Отраслевой реквизит", "itemsIndustryDetails": "Отраслевые реквизиты позиции", "foivId": "Код федерального органа", "idFoiv": "Код федерального органа",
    "documentDate": "Дата документа-основания", "documentNumber": "Номер документа-основания", "foundationDocDateTime": "Дата документа-основания", "foundationDocNumber": "Номер документа-основания", "industryPropValue": "Значение отраслевого реквизита",
    "userProperty": "Дополнительный реквизит пользователя", "properties": "Дополнительные реквизиты", "property": "Дополнительный реквизит", "key": "Название реквизита", "value": "Значение реквизита", "propertyName": "Название реквизита", "propertyValue": "Значение реквизита",
    "buyerPhoneOrAddress": "Телефон или почта покупателя", "buyerInformation": "Сведения о покупателе", "buyer": "Покупатель", "buyerInn": "ИНН покупателя", "internetPayment": "Признак расчёта в интернете",
    "allECashProp": "Сведения о безналичной оплате", "ecashProp": "Безналичная оплата", "ecashSign": "Признак способа безналичной оплаты", "ecashIdent": "Идентификатор безналичной оплаты", "ecashAddInfo": "Дополнительные сведения об оплате",
    "amountsReceiptNds": "Суммы НДС чека", "amountsNds": "НДС", "machineNumber": "Номер автомата", "online": "Признак работы онлайн", "irkktStatus": "Статус ККТ", "transactionType": "Тип документа",
    "dateTime": "Дата и время ФД", "kktRegId": "РНМ", "kktNumber": "ЗН ККТ", "shiftNumber": "Номер смены",
    "requestmessage": "Фискальный документ", "responsemessage": "Ответ ОФД", "meta": "Служебные данные ОФД",
    "receiveTimeMs": "Время поступления в ОФД", "dateTimeMs": "Время ФД", "messageFNS": "Ответ ФНС",
    "fnsTimeMs": "Время ответа ФНС", "fnsError": "Описание ошибки ФНС", "flcError": "Ошибка ФЛК", "flcValidationErrors": "Ошибки проверки ФЛК",
    "code": "Код типа документа", "retailAddress": "Адрес расчетов", "retailPlaceAddress": "Адрес расчетов",
    "retailPlace": "Место расчетов", "requestNumber": "Номер чека в смене", "appliedTaxationType": "Система налогообложения",
    "documentKktVersion": "Версия ФФД ККТ", "kktVersion": "Версия ККТ", "ofdName": "Наименование ОФД", "ofdInn": "ИНН ОФД",
    "correctionReasonCode": "Причина перерегистрации", "operatorMessage": "Код ответа ОФД", "messageForFN": "Ответ для ФН",
    "ofdResponseCode": "Код ответа для ФН", "ofdFiscalSign": "Фискальный признак ОФД",
    "id": "Внутренний идентификатор", "retailPlaceId": "Идентификатор места установки", "_retailPlaceId": "Идентификатор места установки", "kkmInternalName": "Внутреннее имя в ОФД",
}
for _rate in (5, 7, 10, 18, 20, 22):
    RECEIPT_FIELD_LABELS[f"nds{_rate}"] = f"Сумма НДС {_rate}%"
    RECEIPT_FIELD_LABELS[f"ndsCalculated{_rate}"] = f"Сумма НДС по расчётной ставке {_rate}/{100 + _rate}"
for _format in range(1, 7):
    RECEIPT_FIELD_LABELS[f"f{_format}"] = f"Код товара (формат Ф.{_format})"

RECEIPT_PAYLOAD_KEYS = {"fiscalReport", "fiscalReportCorrection", "closeArchive", "ticket", "receiptCorrection", "bso", "bsoCorrection", "openShift", "closeShift"}
YA_MONETARY_FIELDS = {'totalSum', 'cashSum', 'cashTotalSum', 'electronicSum', 'ecashTotalSum',
    'ecashSum', 'prepaidSum', 'creditSum', 'provisionSum', 'price', 'sum', 'correctionSum', 'ndsSum',
    'nds0', 'ndsNo', *(f'nds{rate}' for rate in (5, 7, 10, 18, 20, 22)),
    *(f'ndsCalculated{rate}' for rate in (5, 7, 10, 18, 20, 22))}
ZERO_HIDDEN_RECEIPT_FIELDS = {
    "cashSum", "cashTotalSum", "electronicSum", "ecashTotalSum", "ecashSum", "prepaidSum", "prepaymentSum", "postpaymentSum", "creditSum", "provisionSum", "counterSubmissionSum",
    "agentSum", "paymentAgentSum", "agentFee", "agentCommission", "commissionSum", "commission", "commissionAmount", "feeSum", "ndsNo",
    *(f"nds{rate}" for rate in (5, 7, 10, 18, 20, 22)), *(f"ndsCalculated{rate}" for rate in (5, 7, 10, 18, 20, 22)),
}


def receipt_field_label(path: tuple[str, ...]) -> str:
    parts = []
    skip_index = False
    for index, key in enumerate(path):
        if skip_index:
            skip_index = False
            continue
        if key in RECEIPT_PAYLOAD_KEYS:
            continue
        if key == "items" and index + 1 < len(path) and path[index + 1].isdigit():
            parts.append("Позиция " + path[index + 1])
            skip_index = True
        else:
            parts.append(key if key.isdigit() else RECEIPT_FIELD_LABELS.get(key, "Дополнительный реквизит"))
    if "items" in path and "productCodeNew" in path:
        index = path.index("items") + 1
        if index < len(path) and path[index].isdigit():
            label = RECEIPT_FIELD_LABELS.get(path[-1], "Дополнительный реквизит")
            if "gs1m" in path:
                mark = path.index("gs1m")
                return f"Код маркировки позиции {path[index]}" + (f" / {label}" if mark < len(path) - 1 else "")
            return f"{label} позиции {path[index]}"
    if path[-1] in {"nds0", "ndsNo"} or re.fullmatch(r"nds(?:Calculated)?\d+", path[-1]):
        return RECEIPT_FIELD_LABELS.get(path[-1], "Дополнительный налоговый реквизит") + (' (коп.)' if path[-1] in YA_MONETARY_FIELDS else '')
    return " / ".join(parts) + (' (коп.)' if path[-1] in YA_MONETARY_FIELDS else '')


def receipt_fields(document: dict[str, Any], path: tuple[str, ...] = ()):
    """Flatten one receipt for CSV; zero/false and unknown keys remain present."""
    for key, value in document.items():
        current = path + (key,)
        if isinstance(value, dict):
            if value:
                yield from receipt_fields(value, current)
            else:
                yield current, receipt_field_label(current), "{}"
        elif isinstance(value, list):
            if not value:
                yield current, receipt_field_label(current), "[]"
            for index, item in enumerate(value, 1):
                if isinstance(item, dict):
                    if item:
                        yield from receipt_fields(item, current + (str(index),))
                    else:
                        yield current + (str(index),), receipt_field_label(current + (str(index),)), "{}"
                else:
                    yield current + (str(index),), receipt_field_label(current + (str(index),)), json.dumps(item, ensure_ascii=False) if isinstance(item, list) else item
        else:
            yield current, receipt_field_label(current), value


def export_raw_document(record: tuple, legacy: bool) -> dict[str, Any]:
    if legacy:
        raw = json.loads(record[1])
    else:
        with open_raw_record(*record[1:]) as stream:
            raw = json.load(stream)
    return raw.get("document") or {}


EXPORT_COLUMNS = [("Дата и время ФД", "date"), ("Тип документа", "type"), ("Внутреннее имя в ОФД", "kkm_internal_name"), ("Место установки", "retail_place"), ("РНМ", "kkm_reg_id"), ("ЗН ККТ", "kkm_factory_number"), ("ЗН ФН", "fs_number"), ("ФД", "fd"), ("ФПД", "fpd"), ("Смена", "shift"), ("Сумма чека, руб.", "amount"), ("Статус ФЛК ФНС", "fns_flc_status"), ("Код ФНС", "fns_status"), ("Описание ФНС", "fns_description"), ("Поступление в ОФД", "inserted_at"), ("Адрес", "address")]


def csv_cell(value: Any) -> Any:
    if isinstance(value, str) and (value.startswith(('\t', '\r', '\n'))
                                   or value.lstrip().startswith(('=', '+', '-', '@', '＝', '＋', '－', '＠'))):
        return "'" + value
    return value


def stream_export(request: LocalFilterRequest, format_name: str):
    with closing(local_connection(request)) as connection:
        order = "ASC" if request.sort_dir == "asc" else "DESC"
        legacy = "raw" in {r[1] for r in connection.execute("PRAGMA table_info(documents)")}
        columns = "compact,raw" if legacy else "compact,raw_file,raw_offset,raw_size"
        sort_expression = "date_sort" if request.sort_key == "date_sort" else "sort_value(compact) COLLATE NATURAL_RU"
        records = connection.execute(f"SELECT {columns} FROM documents WHERE matches(compact) ORDER BY {sort_expression} {order},rid")
        if format_name == "csv":
            # Discover columns in a streaming first pass, never collect receipts.
            # CSV retains zeros: suppression is presentation-only in the card.
            fields: dict[tuple[str, ...], str] = {}
            for record in records:
                for path, label, value in receipt_fields(export_raw_document(record, legacy)):
                    if path not in fields:
                        fields[path] = label
            labels = list(fields.values())
            duplicates = {label for label, count in Counter(labels).items() if count > 1}
            labels = [label + (f" (реквизит {i + 1})" if label in duplicates else "") for i, label in enumerate(labels)]
            api_names = json.dumps({label: ".".join(path) for label, path in zip(labels, fields)
                                    if any(not key.isdigit() and key not in RECEIPT_FIELD_LABELS for key in path)}, ensure_ascii=False)
            buffer = io.StringIO(newline="")
            writer = csv.writer(buffer, delimiter=";", quoting=csv.QUOTE_ALL, lineterminator="\r\n")
            writer.writerow(map(csv_cell, [label for label, key in EXPORT_COLUMNS] + labels + ["Служебные имена полей API"]))
            yield "\ufeff" + buffer.getvalue()
            records = connection.execute(f"SELECT {columns} FROM documents WHERE matches(compact) ORDER BY {sort_expression} {order},rid")
            for record in records:
                row = json.loads(record[0])
                values = {path: value for path, label, value in receipt_fields(export_raw_document(record, legacy))}
                buffer.seek(0); buffer.truncate(0)
                cells = [row.get(key) for label, key in EXPORT_COLUMNS]
                cells.extend(values.get(path, "") for path in fields)
                cells.append(api_names if api_names != "{}" else "")
                writer.writerow(map(csv_cell, cells))
                yield buffer.getvalue()
        else:
            yield "["
            for index, record in enumerate(records):
                row = json.loads(record[0]); row.pop("row_id", None)
                if index:
                    yield ","
                yield json.dumps(row, ensure_ascii=False, separators=(",", ":"))[:-1] + ',"raw":'
                if legacy:
                    raw = record[1]
                    for start in range(0, len(raw), 65536):
                        yield raw[start:start + 65536]
                else:
                    with open_raw_record(*record[1:]) as source:
                        for chunk in iter(lambda: source.read(65536), b""):
                            yield chunk
                yield "}"
            yield "]"


def set_state(**kwargs: Any) -> None:
    STATE.update(kwargs)


def clean_text(value: Any) -> str:
    return str(value or "").strip().lower()


def contains(value: Any, needle: str) -> bool:
    if not needle:
        return True
    return needle in clean_text(value)


def safe_error_text(error: Exception) -> str:
    text = f"{type(error).__name__}: {error}"
    return text[:800]


ACTIVE_HTTP_REQUESTS = 0


class ActiveResponseStream(httpx.AsyncByteStream):
    def __init__(self, stream: httpx.AsyncByteStream):
        self.stream, self.closed = stream, False

    async def __aiter__(self):
        async for chunk in self.stream:
            yield chunk

    async def aclose(self) -> None:
        global ACTIVE_HTTP_REQUESTS
        if not self.closed:
            self.closed = True
            try:
                await self.stream.aclose()
            finally:
                ACTIVE_HTTP_REQUESTS -= 1


class TrackedAsyncClient(httpx.AsyncClient):
    async def send(self, *args: Any, **kwargs: Any) -> httpx.Response:
        global ACTIVE_HTTP_REQUESTS
        ACTIVE_HTTP_REQUESTS += 1
        try:
            response = await super().send(*args, **kwargs)
        except BaseException:
            ACTIVE_HTTP_REQUESTS -= 1
            raise
        if kwargs.get("stream", False) and not response.is_closed:
            response.stream = ActiveResponseStream(response.stream)
        else:
            ACTIVE_HTTP_REQUESTS -= 1
        return response


def create_http_client(*, limits: httpx.Limits, timeout: httpx.Timeout, http2: bool = False) -> httpx.AsyncClient:
    """Create one HTTP client with an explicit bundled CA store.

    PyInstaller onefile does not always discover certifi's CA bundle reliably on its own.
    Keeping this explicit makes HTTPS behave the same in source and in the frozen EXE.
    """
    return TrackedAsyncClient(
        limits=limits,
        timeout=timeout,
        http2=http2,
        verify=certifi.where(),
    )


async def request_json(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    retries: int = 3,
    **kwargs: Any,
) -> dict[str, Any]:
    """HTTP-запрос с повторами на временных сетевых/серверных ошибках."""
    last_error: Exception | None = None

    for attempt in range(1, retries + 1):
        try:
            response = await client.request(method, url, **kwargs)

            if response.status_code in (429, 500, 502, 503, 504):
                if attempt < retries:
                    retry_after = response.headers.get("Retry-After", "")
                    try:
                        delay = float(retry_after)
                    except ValueError:
                        delay = attempt * 0.9 + random.uniform(0.05, 0.35)
                    await asyncio.sleep(min(delay, 8.0))
                    continue

            response.raise_for_status()

            if response.status_code == 204 or not response.content.strip():
                return {}

            try:
                return await asyncio.to_thread(response.json)
            except ValueError as error:
                last_error = error
                if attempt < retries:
                    await asyncio.sleep(attempt * 0.8)
                    continue
                raise

        except (
            httpx.TimeoutException,
            httpx.NetworkError,
            httpx.RemoteProtocolError,
        ) as error:
            last_error = error
            if attempt < retries:
                await asyncio.sleep(attempt * 0.8 + random.uniform(0.05, 0.3))
                continue
            raise

    if last_error:
        raise last_error

    raise RuntimeError("Неизвестная ошибка HTTP-запроса")


class YaRequestGate:
    """Bounded native queue; clean responses permit growth, overload lowers it."""
    def __init__(self):
        self.condition = asyncio.Condition()
        self.active = 0
        self.configure(1)

    def configure(self, limit):
        self.requested = min(16, max(1, int(limit)))
        self.ceiling = self.requested
        self.limit = min(4, self.requested)
        self.calls = self.peak = self.busy_events = 0
        self.rate_limits = 0
        self.clean_responses = 0
        self.stable_limit = 1
        self.cooldown_until = 0.0

    def record_success(self):
        self.clean_responses += 1
        if self.clean_responses >= 32:
            self.stable_limit = self.limit
            self.clean_responses = 0
            self.limit = min(self.ceiling, self.limit * 2)

    def slow_down(self, reason='busy', retry_after=0.0):
        if reason == 'busy': self.busy_events += 1
        else: self.rate_limits += 1
        now = time.monotonic()
        if now >= self.cooldown_until:
            self.limit = (max(1, min(self.limit // 2, self.stable_limit))
                          if self.requested > 4 else 1)
            self.ceiling = self.limit
            self.stable_limit = min(self.stable_limit, self.limit)
            self.clean_responses = 0
            self.cooldown_until = now + .8
            LOGGER.warning('ЯОФД: ограничение нагрузки (%s); лимит очереди снижен до %s', reason, self.limit)
        if retry_after > 0:
            self.cooldown_until = max(self.cooldown_until, now + retry_after)

    def snapshot(self):
        return {'requested_parallelism': self.requested, 'parallelism': self.limit,
                'peak_parallelism': self.peak, 'http_calls': self.calls,
                'busy_responses': self.busy_events, 'rate_limit_responses': self.rate_limits,
                'active': self.active}

    async def __aenter__(self):
        async with self.condition:
            while self.active >= self.limit or time.monotonic() < self.cooldown_until:
                delay = self.cooldown_until - time.monotonic()
                if delay > 0:
                    try:
                        await asyncio.wait_for(self.condition.wait(), delay)
                    except TimeoutError:
                        pass
                else:
                    await self.condition.wait()
            self.active += 1
            self.calls += 1
            self.peak = max(self.peak, self.active)
        return self

    async def __aexit__(self, *args):
        async with self.condition:
            self.active -= 1
            self.condition.notify_all()


YA_HTTP_LOCK = YaRequestGate()
YA_RESPONSE_TIMEOUT = 30.0
YA_CATALOG_TIMEOUT = 92.0
YA_NAMES_TIMEOUT = 62.0
YA_ACTIVE_REQUEST: dict[str, Any] = {}
YA_ACTIVE_REQUESTS: dict[object, dict[str, Any]] = {}


def ya_transport_stats():
    return YA_HTTP_LOCK.snapshot() if isinstance(YA_HTTP_LOCK, YaRequestGate) else {}


def ya_configure_transport(parallelism):
    if isinstance(YA_HTTP_LOCK, YaRequestGate):
        YA_HTTP_LOCK.configure(parallelism)


class YaRequestTimeout(httpx.TimeoutException):
    pass


def ya_retry_after(value: str) -> float:
    value = value.strip()
    try:
        if value.isascii() and value.isdecimal():
            return float(min(int(value), 60))
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        return max(0.0, min((retry_at - datetime.now(timezone.utc)).total_seconds(), 60))
    except (ValueError, OverflowError):
        return 0.0


@asynccontextmanager
async def ya_exchange(endpoint: str, attempt: int, attempts: int):
    """Absolute response deadline, including a slowly dripping response body.

    The timeout starts after acquiring a native provider connection slot.
    Caller cancellation releases both this slot and the active diagnostic.
    Headers, token and request/response bodies never enter the log.
    """
    async with YA_HTTP_LOCK:
        started = time.monotonic()
        request_id = object()
        YA_ACTIVE_REQUESTS[request_id] = dict(endpoint=endpoint, started=started,
                                 attempt=attempt, attempts=attempts, timeout=YA_RESPONSE_TIMEOUT)
        YA_ACTIVE_REQUEST.clear()
        YA_ACTIVE_REQUEST.update(next(iter(YA_ACTIVE_REQUESTS.values())))
        outcome = 'OK'
        LOGGER.info('ЯОФД POST %s; attempt=%s/%s; deadline=%.0fs', endpoint, attempt, attempts, YA_RESPONSE_TIMEOUT)
        try:
            async with asyncio.timeout(YA_RESPONSE_TIMEOUT):
                yield
        except TimeoutError:
            outcome = 'deadline'
            raise YaRequestTimeout(f'ЯОФД: {endpoint} не ответил за {YA_RESPONSE_TIMEOUT:g} с') from None
        except BaseException as error:
            if (isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 429
                    and isinstance(YA_HTTP_LOCK, YaRequestGate)):
                YA_HTTP_LOCK.slow_down('rate_limit', ya_retry_after(error.response.headers.get('Retry-After', '')))
            outcome = ('HTTP ' + str(error.response.status_code)
                       if isinstance(error, httpx.HTTPStatusError) else type(error).__name__)
            raise
        finally:
            LOGGER.info('ЯОФД %s; result=%s; elapsed=%.2fs', endpoint, outcome, time.monotonic() - started)
            YA_ACTIVE_REQUESTS.pop(request_id, None)
            YA_ACTIVE_REQUEST.clear()
            if YA_ACTIVE_REQUESTS:
                YA_ACTIVE_REQUEST.update(next(iter(YA_ACTIVE_REQUESTS.values())))

YA_REPORT_TYPES = {'registration': '1', 'reregistration': '2', 'close': '3'}
YA_RECEIPT_TYPES = {'ticket', 'receipt_correction', 'bso', 'bso_correction'}
YA_SHIFT_TYPES = {'open_shift', 'close_shift'}


class YaBusyError(ValueError):
    pass


class YaAuthError(ValueError):
    pass


class YaAccessError(ValueError):
    """A permanent permission refusal, never an empty report interval."""
    def __init__(self, message, *, scope='document'):
        super().__init__(message)
        self.scope = scope


def normalize_api_token(value: str) -> str:
    """Treat the provider token as opaque: no fixed length/JWT segment rule."""
    token = value.strip()
    if not token:
        raise ValueError('API-токен не введён')
    if token.casefold().startswith(('bearer ', 'ofdapitoken:')):
        raise ValueError('Вставьте только значение токена, без Bearer или Ofdapitoken:')
    if any(ord(char) < 33 or ord(char) > 126 for char in token):
        raise ValueError('Внутри токена есть пробел, перенос строки или недопустимый символ. Скопируйте токен целиком из Профиль → API.')
    return token


def ya_validate(data: Any, expected: str | None = None) -> Any:
    if isinstance(data, dict):
        description = str(data.get('desc') or data.get('error') or '')
        if 'busy' in description.casefold():
            if isinstance(YA_HTTP_LOCK, YaRequestGate):
                YA_HTTP_LOCK.slow_down()
            raise YaBusyError('ЯОФД: поток занят')
        if 'invalid jwt' in description.casefold() or 'no jwt' in description.casefold():
            raise YaAuthError('ЯОФД не принял API-токен. Скопируйте действующий токен целиком из Профиль → API и проверьте права доступа.')
        reason = re.sub(r'\s+', ' ', description).strip().casefold().rstrip('.')
        if reason in ('error: нет доступа к данному фн', 'error: нет доступа к данному фд'):
            LOGGER.warning('ЯОФД rejection=access_denied')
            raise YaAccessError('ЯОФД: нет доступа к этому ФН/ФД. Проверьте права на накопитель в личном кабинете ЯОФД. Автоповтор не выполняется; после изменения прав используйте ручной повтор.',
                                scope='fn' if reason.endswith('фн') else 'document')
        if 'за рамками разрешенного промежутка' in reason:
            raise ValueError('ЯОФД отклонил период: для getFiscalReport разрешено от 1 до 7 дней')
        if data.get('error'):
            raise ValueError('ЯОФД отклонил запрос. Проверь токен, права API и параметры метода.')
        # Check_FN code=1 with a kkt object is a successful status response.
        if description and (data.get('error') or not any(k in data for k in
                ('kkt', 'KKT', 'trade_points', 'items', 'shifts', 'requestmessage'))):
            if 'busy' in description.casefold() or data.get('code') == 3:
                if isinstance(YA_HTTP_LOCK, YaRequestGate):
                    YA_HTTP_LOCK.slow_down()
                raise YaBusyError('ЯОФД: поток занят')
            if data.get('code') not in (None, 0) or data.get('error') or 'ошиб' in description.casefold():
                # Never echo a server-provided body/token into logs or saved retries.
                raise ValueError('ЯОФД отклонил запрос. Проверь токен, права API и параметры метода.')
        if expected is not None and expected not in data:
            raise ValueError('ЯОФД: ответ не содержит ожидаемые данные (' + expected + ')')
    elif expected is not None:
        raise ValueError('ЯОФД: некорректная структура ответа')
    return data


async def ya_request(client: httpx.AsyncClient, token: str, endpoint: str,
                     body: dict[str, Any], *, expected: str | None = None,
                     retries: int = 3) -> Any:
    for attempt in range(1, retries + 1):
        try:
            # Native HTTP limits are separate from local processing/storage.
            async with ya_exchange(endpoint, attempt, retries):
                data = await request_json(client, 'POST', BASE_URL + endpoint,
                    headers=api_headers(token), retries=1,
                    json=body)
            result = ya_validate(data, expected)
            if isinstance(YA_HTTP_LOCK, YaRequestGate):
                YA_HTTP_LOCK.record_success()
            return result
        except (YaBusyError, httpx.TimeoutException, httpx.NetworkError,
                httpx.RemoteProtocolError) as error:
            if attempt == retries:
                raise
        except httpx.HTTPStatusError as error:
            if error.response.status_code not in (429, 500, 502, 503, 504) or attempt == retries:
                raise
        await asyncio.sleep(min(attempt * .8, 5))
    raise RuntimeError('ЯОФД: запрос не выполнен')


def ya_object_map(data: Any, key: str, count: bool = True) -> dict[str, Any]:
    ya_validate(data, key)
    values = data[key]
    if not isinstance(values, dict) or any(not isinstance(x, dict) for x in values.values()):
        raise ValueError('ЯОФД: некорректный каталог ' + key)
    if count and ('count' not in data or type(data['count']) is not int or data['count'] != len(values)):
        raise ValueError('ЯОФД: число записей каталога не совпало со счетчиком')
    return values


def ya_merge_kkm(unique: dict[str, dict[str, Any]], row: dict[str, Any]) -> None:
    rnm = str(row.get('kkmRegId') or '')
    fn_only = not rnm and row.get('_yaFnOnly') is True
    if not rnm and not fn_only:
        raise ValueError('ЯОФД: у кассы отсутствует РНМ')
    key = rnm or 'fn:' + str(row.get('fsFactoryNumber') or '')
    inherited = []
    if rnm:
        for drive in row.get('fiscalDrives') or []:
            placeholder = unique.pop('fn:' + str(drive['fsFactoryNumber']), None)
            if placeholder:
                inherited.extend(placeholder.get('_yaAddresses') or [])
    item = unique.setdefault(key, {**row, 'fiscalDrives': [], '_yaAddresses': []})
    known = {str(d['fsFactoryNumber']) for d in item['fiscalDrives']}
    for drive in row.get('fiscalDrives') or []:
        if str(drive['fsFactoryNumber']) not in known:
            item['fiscalDrives'].append(drive)
            known.add(str(drive['fsFactoryNumber']))
    for address in [row.get('kkmAddress'), *(row.get('_yaAddresses') or []), *inherited]:
        if address and address not in item['_yaAddresses']:
            item['_yaAddresses'].append(address)
    for key, value in row.items():
        if key not in ('fiscalDrives', '_yaAddresses') and value is not None and value != '':
            item[key] = value


def ya_fiscal_document(document: dict[str, Any]) -> dict[str, Any]:
    fiscal = document.get('requestmessage', document)
    if not isinstance(fiscal, dict):
        raise ValueError('ЯОФД: некорректный фискальный документ')
    return fiscal


def ya_status_matches(document: dict[str, Any], statuses: list[str]) -> bool:
    if not statuses:
        return True
    meta = document.get('meta') or {}
    message = (document.get('responsemessage') or {}).get('messageFNS') or {}
    values = set()
    if meta.get('flcError') is True or meta.get('flcValidationErrors') is True:
        values.add('FLC_ERROR')
    if message:
        values.add('FNS_RESPONSE')
    else:
        values.add('FNS_NO_RESPONSE')
    if message.get('fnsError'):
        values.add('FNS_ERROR')
    return bool(values.intersection(statuses))


def ya_validate_identity(document: dict[str, Any], fn: str, fd: Any, sign: Any) -> None:
    fiscal = ya_fiscal_document(document)
    for key, expected in [('fiscalDriveNumber', fn), ('fiscalDocumentNumber', fd), ('fiscalSign', sign)]:
        actual = fiscal.get(key)
        if actual is None or not str(actual).isdigit() or not str(expected).isdigit() or int(str(actual)) != int(str(expected)):
            raise ValueError('ЯОФД: идентификаторы полного документа не совпали с результатом поиска')


async def ya_full_document(client: httpx.AsyncClient, token: str, fn: str,
                           document: dict[str, Any], retries: int) -> dict[str, Any]:
    fiscal = ya_fiscal_document(document)
    fd, sign = fiscal.get('fiscalDocumentNumber'), fiscal.get('fiscalSign')
    if fd is None or sign is None or not str(fd).isdigit() or not str(sign).isdigit():
        raise ValueError('ЯОФД: в списке отсутствует корректный ФД или ФПД')
    full = await ya_request(client, token, '/ofdapi/v2/getFiscalDoc',
        {'fiscalDriveNumber': fn, 'fiscalDocumentNumber': int(fd), 'fiscalSign': str(sign)},
        expected='requestmessage', retries=retries)
    ya_validate_identity(full, fn, fd, sign)
    return full


def ya_receipt_url(value: Any) -> str:
    """Accept only documented/provider-observed electronic receipt URLs."""
    if not isinstance(value, str) or value != value.strip() or len(value) > 600:
        raise ValueError('ЯОФД не вернул корректную ссылку на оригинал')
    parts = urlsplit(value)
    if (parts.scheme != 'https' or parts.netloc not in ('ofd-ya.ru', 'www.ofd-ya.ru')
            or parts.path not in ('/k', '/r') or parts.fragment
            or not re.fullmatch(r'[A-Za-z0-9_-]{8,512}={0,2}', parts.query)):
        raise ValueError('ЯОФД вернул неподдерживаемую ссылку на оригинал')
    # Preserve the opaque query verbatim: adding '=' changes the provider's URL.
    return value


def ya_require_receipt_original(row: dict[str, Any]) -> None:
    # The normalized saved type is authoritative; report codes can be ambiguous.
    if row.get('document_key') not in YA_RECEIPT_TYPES:
        raise ValueError('Оригинал на сайте ЯОФД доступен только для чеков, чеков коррекции и БСО. Откройте локальную карточку отчёта.')


async def ya_original_link(row: dict[str, Any]) -> str:
    ya_require_receipt_original(row)
    raw = row.get('raw') or {}
    profile = get_active_profile()
    if not profile:
        raise ValueError('В основном окне выберите API-токен исходного поиска и повторите открытие')
    token = str(profile['api_key'])
    if raw.get('responseMeta', {}).get('api_token_key') != hashlib.sha256(token.encode()).hexdigest():
        raise ValueError('В основном окне выберите тот же API-токен, с которым выполнен поиск')
    fiscal = ya_fiscal_document(raw.get('document') or {})
    fn, fd, sign = (fiscal.get(key) for key in
        ('fiscalDriveNumber', 'fiscalDocumentNumber', 'fiscalSign'))
    if (not re.fullmatch(r'[0-9]{16}', str(fn)) or not re.fullmatch(r'[0-9]+', str(fd))
            or int(fd) <= 0 or not re.fullmatch(r'[0-9]{1,10}', str(sign))):
        raise ValueError('В сохранённом документе отсутствуют корректные ФН, ФД или ФПД')
    # Include time waiting for the shared provider slot in the total limit.
    try:
        async with asyncio.timeout(YA_RESPONSE_TIMEOUT + 2):
            async with create_http_client(limits=httpx.Limits(max_connections=1),
                    timeout=httpx.Timeout(connect=8, read=30, write=15, pool=10)) as client:
                data = await ya_request(client, token, '/ofdapi/v2/getChequeLink',
                    {'fiscalDriveNumber': str(fn), 'fiscalDocumentNumber': int(fd),
                     'fiscalSign': str(sign)}, retries=1)
    except (TimeoutError, httpx.TimeoutException) as error:
        raise ValueError('ОФД-Я не успел вернуть ссылку. Если идёт поиск, дождитесь его завершения и повторите открытие.') from error
    if isinstance(data, dict) and str(data.get('desc') or '').strip().casefold() == 'cheque is not found':
        raise ValueError('ОФД-Я не нашёл электронный оригинал этого документа')
    if not isinstance(data, dict) or not isinstance(data.get('fiscalDocument'), dict):
        raise ValueError('ЯОФД не вернул документ вместе со ссылкой на оригинал')
    ya_validate_identity(data['fiscalDocument'], str(fn), fd, sign)
    if parse_api_datetime(ya_fiscal_document(data['fiscalDocument']).get('dateTime')) != parse_api_datetime(fiscal.get('dateTime')):
        raise ValueError('Дата оригинала не совпала с сохранённым документом')
    return ya_receipt_url(data.get('link'))


def ya_empty_report_response(data: Any, endpoint: str) -> bool:
    if endpoint != '/ofdapi/v1/getFiscalReport' or not isinstance(data, dict):
        return False
    description = re.sub(r'\s+', ' ', str(data.get('desc') or '')).strip().casefold().rstrip('.')
    return (data.get('code') == 1 and 'items' not in data
            and description == 'error: фд с такими параметрами не найден')


class SmallDocumentPage:
    """A bounded small response; large documents keep the regular disk stream."""
    def __init__(self, value, array_key='items'):
        if not isinstance(value, dict):
            raise ValueError('ЯОФД: ответ должен быть JSON-объектом')
        self.records = value.get(array_key, [])
        self.header = dict(value)
        if array_key in value and isinstance(value[array_key], list):
            self.header[array_key] = []

    def metadata(self):
        return self.header

    def documents(self):
        yield from self.records

    def close(self):
        self.records = []


async def ya_item_stream(client: httpx.AsyncClient, token: str, endpoint: str,
                         body: dict[str, Any], retries: int) -> DocumentStream | SmallDocumentPage:
    profile = SEARCH_PROFILE.get() or get_load_profile()
    store = SEARCH_STORE.get()
    budget = store.memory_budget if store else IntermediateMemory(profile['intermediate_memory_mb'])
    chunk_size = profile['http_chunk_kb'] * 1024
    for attempt in range(1, retries + 1):
        stream = None
        result = None
        transferred = False
        prefix = bytearray()
        try:
            async with ya_exchange(endpoint, attempt, retries):
                async with client.stream('POST', BASE_URL + endpoint, json=body,
                        headers={**api_headers(token), 'Accept-Encoding': 'identity'}) as response:
                    response.raise_for_status()
                    async for chunk in response.aiter_bytes(chunk_size=chunk_size):
                        if stream is None and len(prefix) + len(chunk) <= 4096:
                            prefix.extend(chunk)
                        else:
                            if stream is None:
                                stream = IntermediateBuffer(profile, budget)
                                stream.write(prefix)
                                prefix.clear()
                            stream.write(chunk)
                if stream is None:
                    result = SmallDocumentPage(json.loads(prefix))
                    metadata = result.metadata()
            if stream is not None:
                result = DocumentStream(stream, chunk_size, array_key='items')
                metadata = await asyncio.to_thread(result.metadata)
            if ya_empty_report_response(metadata, endpoint):
                result.close()
                result = SmallDocumentPage({'count': 0, 'items': []})
            else:
                ya_validate(metadata, 'items')
                if not isinstance(metadata.get('items'), list):
                    raise ValueError('ЯОФД: список документов должен быть массивом')
            if isinstance(YA_HTTP_LOCK, YaRequestGate):
                YA_HTTP_LOCK.record_success()
            transferred = True
            return result
        except (YaBusyError, httpx.TimeoutException, httpx.NetworkError,
                httpx.RemoteProtocolError) as error:
            if attempt == retries:
                raise
        except httpx.HTTPStatusError as error:
            if error.response.status_code not in (429, 500, 502, 503, 504) or attempt == retries:
                raise
        except BaseException:
            raise
        finally:
            # Ownership passes to the caller only on a successful return.
            if not transferred:
                if result is not None: result.close()
                elif stream is not None: stream.close()
        await asyncio.sleep(min(attempt * .8, 5))
    raise RuntimeError('ЯОФД: документы не получены')


def ya_page_documents(page: DocumentStream):
    for doc in page.documents():
        if not isinstance(doc, dict):
            raise ValueError('ЯОФД: некорректная запись в списке документов')
        yield doc


def ya_nonnegative_count(data: Any) -> int:
    ya_validate(data, 'count')
    if type(data['count']) is not int or data['count'] < 0:
        raise ValueError('ЯОФД: некорректный счетчик документов')
    return data['count']


def api_headers(token: str) -> dict[str, str]:
    return {'Accept': 'application/json', 'Ofdapitoken': token, 'Content-Type': 'application/json'}


async def authenticate_api_key(client: httpx.AsyncClient, api_key: str) -> str:
    api_key = normalize_api_token(api_key)
    data = await ya_request(client, api_key, '/ofdapi/v1/inn', {}, retries=2)
    if not isinstance(data, list) or not data or any(not isinstance(x, str) or not x.isdigit() for x in data):
        raise ValueError('ЯОФД: токен не вернул доступные ИНН')
    return api_key


async def get_token(client: httpx.AsyncClient, *, force: bool = False) -> str:
    profile = get_active_profile()
    if not profile:
        raise ValueError('API-токен не выбран. Добавь или выбери токен в интерфейсе.')
    return str(profile['api_key'])


async def get_organisations(client: httpx.AsyncClient, token: str) -> list[dict[str, Any]]:
    inns = await ya_request(client, token, '/ofdapi/v1/inn', {}, retries=2)
    if not isinstance(inns, list) or not inns or any(not isinstance(x, str) or not x.isdigit() for x in inns):
        raise ValueError('ЯОФД: некорректный список ИНН')
    # The token covers all delegated INNs; never silently select only the first.
    key = hashlib.sha256(token.encode()).hexdigest()
    return [{'organisationKey': key, 'organizationName': 'ЯОФД · ИНН ' + ', '.join(sorted(set(inns)))}]


async def get_retail_places(client: httpx.AsyncClient, token: str, organisation_key: str) -> list[dict[str, Any]]:
    try:
        data = await ya_request(client, token, '/ofdapi/v1/TradePoint', {}, expected='trade_points', retries=1)
        points = ya_object_map(data, 'trade_points')
        return [{'retailPlaceId': key, 'title': value.get('name') or '',
                 'address': value.get('addr') or '', 'inn': value.get('inn'),
                 'kktcount': value.get('kktcount')} for key, value in points.items()]
    except Exception as error:
        return [{'retailPlaceId': None, 'title': 'Каталог торговых точек', '_error': safe_error_text(error)}]


async def get_kkms_by_retail_place(client: httpx.AsyncClient, token: str, organisation_key: str,
                                  retail_place_id: Any, *, retries: int = 3) -> list[dict[str, Any]]:
    data = await ya_request(client, token, '/ofdapi/v1/KKTbyTradePoint',
                            {'TP': int(retail_place_id)}, expected='kkt', retries=retries)
    values = ya_object_map(data, 'kkt')
    result = []
    for fn, value in values.items():
        fn = str(value.get('factory_number_fn') or fn)
        if not value.get('register_number_kkt') or not fn.isdigit():
            raise ValueError('ЯОФД: неполные идентификаторы ККТ / ФН')
        result.append({'kkmRegId': str(value.get('register_number_kkt') or '').zfill(16),
            'fsFactoryNumber': fn, 'kkmFactoryNumber': value.get('factory_number_kkt'),
            'kkmInternalName': value.get('name') or '',
            'fiscalDrives': [{'fsFactoryNumber': fn}], '_yaCatalog': value})
    return result


def load_cache(organisation_key: str) -> tuple[list[dict[str, Any]] | None, float | None]:
    if not CACHE_FILE.exists():
        return None, None

    try:
        with CACHE_FILE.open(encoding="utf-8") as stream:
            data = json.load(stream)

        # Старые/неполные кэши намеренно не используем.
        if data.get("complete") is not True:
            return None, None
        if data.get("organisationKey") != organisation_key:
            return None, None

        saved_at = float(data.get("savedAt", 0))
        age = time.time() - saved_at
        if age > CACHE_TTL_MINUTES * 60:
            return None, None

        kkms = data.get("kkms")
        if not isinstance(kkms, list):
            return None, None

        return kkms, round(age / 60, 1)
    except Exception:
        return None, None


def save_cache(
    organisation_key: str,
    kkms: list[dict[str, Any]],
    retail_place_count: int,
) -> None:
    temp = CACHE_FILE.with_suffix(".tmp")
    with temp.open("w", encoding="utf-8") as stream:
        json.dump({
                "organisationKey": organisation_key,
                "savedAt": time.time(),
                "complete": True,
                "retailPlaceCount": retail_place_count,
                "kkms": kkms,
            }, stream, ensure_ascii=False, separators=(",", ":"))
    temp.replace(CACHE_FILE)


async def fetch_retail_place_batch(
    client: httpx.AsyncClient,
    token: str,
    organisation_key: str,
    places: list[dict[str, Any]],
    *,
    concurrency: int,
    retries: int,
    stage: str,
    unique: dict[str, dict[str, Any]],
    base_done: int,
    grand_total: int,
) -> list[dict[str, Any]]:
    concurrency = effective_concurrency(concurrency)
    semaphore = asyncio.Semaphore(max(1, concurrency))
    failed: list[dict[str, Any]] = []
    completed = 0

    set_state(
        stage=stage,
        done=base_done,
        total=grand_total,
        found=len(unique),
        errors=0,
        message="",
    )

    async def worker(place: dict[str, Any]) -> None:
        nonlocal completed
        retail_place_id = place.get("retailPlaceId")
        if retail_place_id is None:
            completed += 1
            return

        try:
            async with semaphore:
                place_kkms = await get_kkms_by_retail_place(
                    client,
                    token,
                    organisation_key,
                    retail_place_id,
                    retries=retries,
                )

            for kkm in place_kkms:
                reg_id = kkm.get("kkmRegId")
                if not reg_id:
                    continue

                # Сохраняем данные торговой точки отдельно, чтобы не смешивать
                # их с внутренним именем ККТ.
                kkm["_retailPlaceId"] = retail_place_id
                kkm["_retailPlaceTitle"] = place.get("title") or ""
                kkm["_retailPlaceAddress"] = place.get("address") or ""
                unique[str(reg_id)] = kkm
        except Exception as error:
            failed.append(
                {
                    "place": place,
                    "error": safe_error_text(error),
                }
            )
        finally:
            completed += 1
            set_state(
                done=min(grand_total, base_done + completed),
                total=grand_total,
                found=len(unique),
                errors=len(failed),
            )

    await run_bounded_workers(places, worker, concurrency)
    return failed


def ya_catalog_rows(data: Any) -> tuple[list[dict[str, Any]], str | None]:
    ya_validate(data)
    if not isinstance(data, dict):
        raise ValueError('ЯОФД: список ФН должен быть объектом')
    values = data.get('KKT', data.get('kkt'))
    if not isinstance(values, dict):
        raise ValueError('ЯОФД: ответ KKT не содержит список ФН')
    unique: dict[str, dict[str, Any]] = {}
    for fn, entries in values.items():
        if not re.fullmatch(r'\d{16}', str(fn)) or not isinstance(entries, list) or not entries:
            raise ValueError('ЯОФД: некорректная запись списка ФН')
        for value in entries:
            if not isinstance(value, dict) or not str(value.get('kktregid') or '').isdigit():
                raise ValueError('ЯОФД: отсутствует РНМ в списке ФН')
            ya_merge_kkm(unique, {'kkmRegId': str(value['kktregid']).zfill(16),
                'fsFactoryNumber': str(fn), 'kkmAddress': value.get('address') or '',
                'fiscalDrives': [{'fsFactoryNumber': str(fn)}], '_yaInventoryOnly': True})
    # The table calls count "number of KKT", but keys are FNs and values contain
    # address history. Do not reject multiple historical FNs of a single KKT.
    count = data.get('count')
    warning = None
    if type(count) is not int or count < 0:
        warning = 'ЯОФД: отсутствует корректный счётчик списка ФН'
    elif count not in {len(values), len(unique)}:
        warning = 'ЯОФД: счётчик списка ФН не согласован с полученными записями'
    return list(unique.values()), warning


def ya_tp_fn_rows(data: Any) -> list[dict[str, Any]]:
    """v1/TP {} lists historical FNs without requiring an RNM catalogue."""
    ya_validate(data, 'trade_points')
    points = data['trade_points']
    if not isinstance(points, list) or type(data.get('count')) is not int or data['count'] != len(points):
        raise ValueError('ЯОФД: неполный список ФН по адресам')
    unique = {}
    for point in points:
        if not isinstance(point, dict):
            raise ValueError('ЯОФД: некорректная запись списка ФН по адресам')
        # The PDF table and response example use different spellings.
        lists = [point[key] for key in ('fiscalDriveNumber', 'fiscalDriverNumber') if key in point]
        if not lists or any(not isinstance(values, list) for values in lists):
            raise ValueError('ЯОФД: адрес не содержит списка ФН')
        for values in lists:
            for fn in values:
                if not isinstance(fn, str) or not re.fullmatch(r'[0-9]{16}', fn):
                    raise ValueError('ЯОФД: некорректный ФН в списке по адресам')
                row = unique.setdefault(fn, {'kkmRegId': '', 'fsFactoryNumber': fn,
                    'fiscalDrives': [{'fsFactoryNumber': fn}], '_yaInventoryOnly': True,
                    '_yaFnOnly': True, '_yaAddresses': []})
                address = point.get('address')
                if address and address not in row['_yaAddresses']:
                    row['_yaAddresses'].append(address)
    return list(unique.values())


async def collect_fn_inventory(client: httpx.AsyncClient, token: str, *, prefer_fn_list: bool = True) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    unique: dict[str, dict[str, Any]] = {}
    errors = []
    # No date means all service history; filtering to only the final day would
    # silently lose replaced FNs. v2 is a protocol/transport fallback, not a
    # mandatory tour. v1/TP {} is an independent historical FN list when KKT fails;
    # no per-point cabinet crawl and no date restriction are introduced.
    try:
        async with asyncio.timeout(YA_CATALOG_TIMEOUT):
            methods = (('/ofdapi/v1/TP', '/ofdapi/v1/KKT', '/ofdapi/v2/KKT') if prefer_fn_list
                       else ('/ofdapi/v1/KKT', '/ofdapi/v1/TP', '/ofdapi/v2/KKT'))
            for index, endpoint in enumerate(methods, 1):
                stage = ('Получение списка ФН' if index == 1 else
                         'Получение списка ФН по адресам' if endpoint.endswith('/TP') else
                         'Получение списка ФН — резервный метод')
                set_state(stage=stage, done=index - 1, total=len(methods), found=0,
                          errors=len(errors), message='Каждый способ ожидает ответ не более 30 с; запрос можно остановить.')
                try:
                    data = await ya_request(client, token, endpoint, {}, retries=1)
                    if endpoint.endswith('/TP'):
                        rows = ya_tp_fn_rows(data)
                        actual = {drive['fsFactoryNumber'] for row in rows for drive in row['fiscalDrives']}
                        known = {drive['fsFactoryNumber'] for row in unique.values() for drive in row['fiscalDrives']}
                        if not known.issubset(actual):
                            for row in rows:
                                if row['fsFactoryNumber'] not in known:
                                    ya_merge_kkm(unique, row)
                            raise ValueError('Списки ФН расходятся; полнота ещё не подтверждена')
                        return [*unique.values(), *(row for row in rows if row['fsFactoryNumber'] not in known)], []
                    rows, warning = ya_catalog_rows(data)
                    for row in rows:
                        ya_merge_kkm(unique, row)
                    if not warning:
                        return list(unique.values()), []
                    errors.append(endpoint + ': ' + warning)
                except YaAuthError:
                    raise
                except Exception as error:
                    errors.append(endpoint + ': ' + safe_error_text(error))
    except TimeoutError:
        errors.append('Истекло общее время получения списка ФН')
    message = '; '.join(errors)
    if not unique:
        raise ValueError('Не удалось получить список ФН ЯОФД. ' + message +
                         '. Документы не запрашивались. Повторите позже или укажите конкретные ФН.')
    return list(unique.values()), [{'place': {'retailPlaceId': 'inventory', 'title': 'Список ФН'}, 'error': message}]


def ya_exact_fns(request: SearchRequest) -> list[str] | None:
    explicit = request.fs_number.strip()
    if re.fullmatch(r'\d{16}', explicit):
        return [explicit]
    if (not request.query_terms and request.query_conditions
            and all(c.type == 'fn' and c.completeness == 'full'
                    and re.fullmatch(r'\d{16}', c.data.strip()) for c in request.query_conditions)):
        return sorted({c.data.strip() for c in request.query_conditions})
    return None


def ya_names_required(request: SearchRequest) -> bool:
    return (request.load_kkt_names or bool(request.internal_name.strip())
            or any(c.type == 'internal' for c in request.query_conditions)
            or any(any(char.isalpha() for char in term) for term in request.query_terms))


def ya_prefilter_kkm(kkm: dict[str, Any], request: SearchRequest) -> bool:
    if kkm.get('_yaInventoryOnly') or kkm.get('_yaDirectFN'):
        # An inventory has RNM/FN/address history but not every fiscal field.
        # Do not turn "not present in inventory" into "no matching documents".
        basic = request.model_copy(update={'kkt_factory_number': '', 'retail_place': '',
            'internal_name': request.internal_name if kkm.get('_yaNamesComplete') else '',
            'rnm': request.rnm if kkm.get('kkmRegId') else '',
            'address': request.address if not kkm.get('_yaFnOnly') else '',
            'query_terms': [], 'query_conditions': []})
        return kkm_matches_query(kkm, basic)
    return kkm_matches_query(kkm, request)


async def enrich_kkt_names(client: httpx.AsyncClient, token: str, organisation_key: str,
                            kkms: list[dict[str, Any]], points=None):
    unique = {}
    for row in kkms:
        ya_merge_kkm(unique, row)
    failures = []
    try:
        async with asyncio.timeout(YA_NAMES_TIMEOUT):
            points = points if points is not None else await get_retail_places(client, token, organisation_key)
            for index, point in enumerate(points):
                set_state(stage='Загрузка названий касс из личного кабинета', done=index,
                          total=len(points), found=len(unique), errors=len(failures), message='')
                if point.get('_error'):
                    failures.append({'place': point, 'error': point['_error']})
                    continue
                try:
                    rows = await get_kkms_by_retail_place(client, token, organisation_key,
                                                         point['retailPlaceId'], retries=1)
                    for row in rows:
                        row.update(_retailPlaceId=point['retailPlaceId'], _retailPlaceTitle=point['title'],
                                   _retailPlaceAddress=point['address'])
                        ya_merge_kkm(unique, row)
                except Exception as error:
                    failures.append({'place': point, 'error': safe_error_text(error)})
    except TimeoutError:
        failures.append({'place': {'title': 'Названия касс'}, 'error': 'Истекло время загрузки названий касс из личного кабинета'})
    if not failures:
        for row in unique.values():
            row['_yaNamesComplete'] = not row.get('_yaFnOnly')
        if any(row.get('_yaFnOnly') for row in unique.values()):
            failures.append({'place': {'title': 'Названия касс'},
                'error': 'Для части исторических ФН нет соответствия кассам личного кабинета; названия не подтверждены.'})
    return list(unique.values()), failures


async def collect_all_kkms(client, token, organisation_key, retail_places=None):
    # Compatibility wrapper for callers from 1.0.0/1.0.6; native search uses the
    # inventory directly and cabinet names only when explicitly needed.
    kkms, failures = await collect_fn_inventory(client, token)
    if retail_places is not None:
        kkms, name_failures = await enrich_kkt_names(client, token, organisation_key, kkms, retail_places)
        failures.extend(name_failures)
    return kkms, failures


def parse_api_datetime(value: Any) -> datetime | None:
    if value is None or value == '':
        return None
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        try:
            seconds = float(value)
            if abs(seconds) >= 100000000000:
                seconds /= 1000
            return datetime.fromtimestamp(seconds, timezone.utc).replace(tzinfo=None)
        except (ValueError, OverflowError, OSError):
            return None

    text = str(value).strip()
    if text.isdigit() and len(text) in (10, 13):
        return parse_api_datetime(int(text))
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"

    try:
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is not None:
            # Для отбора нам важна последовательность дат внутри одного API.
            # Сохраняем локальное числовое значение без tzinfo, не пересчитывая.
            dt = dt.replace(tzinfo=None)
        return dt
    except ValueError:
        return None


def format_api_datetime(value: Any) -> str:
    """Формат интерфейса: 02.09.2026 09:31, без секунд и миллисекунд."""
    dt = parse_api_datetime(value)
    if dt is None:
        return str(value or "")
    return dt.strftime("%d.%m.%Y %H:%M")


def sortable_api_datetime(value: Any) -> str:
    """ISO без timezone для корректной локальной сортировки и фильтрации."""
    dt = parse_api_datetime(value)
    if dt is None:
        return ""
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def prepare_drives(kkm: dict[str, Any]) -> list[dict[str, Any]]:
    by_number: dict[str, dict[str, Any]] = {}

    for raw in kkm.get("fiscalDrives", []) or []:
        number = raw.get("fsFactoryNumber")
        if number:
            by_number[str(number)] = dict(raw)

    current_fs = kkm.get("fsFactoryNumber")
    if current_fs and str(current_fs) not in by_number:
        by_number[str(current_fs)] = {
            "fsFactoryNumber": str(current_fs),
            "activationDate": None,
            "expireDate": None,
            "closeArchiveDate": None,
        }

    drives = list(by_number.values())
    drives.sort(
        key=lambda drive: (
            parse_api_datetime(drive.get("activationDate")) is None,
            parse_api_datetime(drive.get("activationDate")) or datetime.max,
        )
    )
    return drives


DOCUMENT_QUERY_TYPES = {"fd", "fpd", "shift"}


def condition_matches(value: Any, condition: QueryCondition) -> bool:
    if value is None:
        return False
    actual, wanted = str(value).strip(), condition.data
    # ФПД может быть буквенно-цифровым; регистр является частью идентификатора.
    if condition.type != "fpd":
        actual, wanted = actual.casefold(), wanted.casefold()
    return actual == wanted if condition.completeness == "full" else wanted in actual


def catalog_query_values(kkm: dict[str, Any], fs_number: str | None = None) -> dict[str, list[Any]]:
    return {
        "rnm": [kkm.get("kkmRegId")],
        "kkt": [kkm.get("kkmFactoryNumber")],
        "fn": ([fs_number] if fs_number is not None else
               [drive.get("fsFactoryNumber") for drive in prepare_drives(kkm)]),
        "internal": [kkm.get("kkmInternalName") or kkm.get("title")],
        "retail": [kkm.get("_retailPlaceTitle")],
        "address": [kkm.get("kkmAddress") or kkm.get("address") or kkm.get("_retailPlaceAddress"), *(kkm.get('_yaAddresses') or [])],
    }


def matches_query_chips(kkm: dict[str, Any], request: SearchRequest, *,
                        fs_number: str | None = None, row: dict[str, Any] | None = None) -> bool:
    """OR across manual/catalog chips and typed CSV chips; advanced fields stay AND.

    FD/FPD/shift have no safe catalog prefilter. Do not silently exclude KKT:
    request their selected documents and apply those conditions to actual rows.
    """
    terms = [clean_text(term) for term in request.query_terms if clean_text(term)]
    if not terms and not request.query_conditions:
        return True
    values = catalog_query_values(kkm, fs_number)
    # Manual chips retain their existing catalog semantics, including historical FN.
    manual_values = values if row is not None else catalog_query_values(kkm)
    if any(contains(value, term) for term in terms for group in manual_values.values() for value in group):
        return True
    if row is not None:
        values.update({"fd": [row.get("fd")], "fpd": [row.get("fpd")], "shift": [row.get("shift")]})
    for condition in request.query_conditions:
        if row is None and condition.type in DOCUMENT_QUERY_TYPES:
            return True
        if any(condition_matches(value, condition) for value in values.get(condition.type, [])):
            return True
    return False


def kkm_matches_query(kkm: dict[str, Any], request: SearchRequest) -> bool:
    """Фильтр каталога ККТ до запросов документов.

    query_terms — быстрые "чипы" верхней панели. Каждый чип ищется сразу
    по РНМ, ЗН ККТ, всем ЗН ФН, внутреннему имени, торговой точке и адресу.
    Несколько чипов объединяются по ИЛИ: если добавлены три РНМ, попадут
    три соответствующие ККТ. Расширенные поля ниже объединяются по И.
    """
    rnm = clean_text(request.rnm)
    kkt_number = clean_text(request.kkt_factory_number)
    fs_number = clean_text(request.fs_number)
    internal_name = clean_text(request.internal_name)
    retail_place = clean_text(request.retail_place)
    address = clean_text(request.address)

    drive_numbers = [
        clean_text(drive.get("fsFactoryNumber"))
        for drive in prepare_drives(kkm)
        if drive.get("fsFactoryNumber")
    ]

    if rnm and not contains(kkm.get("kkmRegId"), rnm):
        return False
    if kkt_number and not contains(kkm.get("kkmFactoryNumber"), kkt_number):
        return False
    if fs_number and not any(fs_number in value for value in drive_numbers):
        return False
    if internal_name and not contains(
        kkm.get("kkmInternalName") or kkm.get("title"), internal_name
    ):
        return False
    if retail_place and not contains(kkm.get("_retailPlaceTitle"), retail_place):
        return False

    address_value = (
        kkm.get("kkmAddress")
        or kkm.get("address")
        or kkm.get("_retailPlaceAddress")
        or ""
    )
    if address and not any(contains(value, address) for value in [address_value, *(kkm.get('_yaAddresses') or [])]):
        return False

    return matches_query_chips(kkm, request)

def build_candidates(kkms: list[dict[str, Any]], period_start: datetime, period_end: datetime,
                     fs_filter: str = '') -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], int]:
    candidates = []
    for kkm in kkms:
        for drive in prepare_drives(kkm):
            fn = str(drive['fsFactoryNumber'])
            if not fs_filter or clean_text(fs_filter) in clean_text(fn):
                candidates.append({'kkm': kkm, 'drive': drive, 'fs_number': fn})
    # getFiscalReport searches registration directly. Activation-date heuristics
    # would miss replaced drives; all known historical FNs are eligible.
    return candidates, list(candidates), list(candidates), 0


async def get_documents(client, token, organisation_key, kkm_reg_id, fs_number, date_from, date_to,
                        transaction_types, *, irkkt_statuses=None, shift_num='', retries=3, task=None):
    if not task:
        raise ValueError('ЯОФД: отсутствует описание задания')
    start, end = datetime.fromisoformat(date_from), datetime.fromisoformat(date_to)
    wanted = set(task['wanted_keys'])
    profile = SEARCH_PROFILE.get() or get_load_profile()
    store = SEARCH_STORE.get()
    output = None
    first = True

    report_types = {}

    async def append_document(preview, report_key=None):
        nonlocal first, output
        fiscal = ya_fiscal_document(preview)
        if str(fiscal.get('fiscalDriveNumber')) != str(fs_number):
            raise ValueError('ЯОФД: ФН в списке документов не совпал с запросом')
        key = report_key if task['kind'] == 'reports' else canonical_document_key(preview)
        if key == 'unknown':
            raise ValueError('ЯОФД: неизвестный тип фискального документа')
        date = parse_api_datetime(fiscal.get('dateTime'))
        if date is None:
            raise ValueError('ЯОФД: в документе отсутствует корректная дата')
        if key not in wanted or not start <= date <= end:
            return
        if shift_num and str(fiscal.get('shiftNumber')) != shift_num:
            return
        # Native list methods already return fiscal fields. Full service/FNS
        # envelopes are optional, except when they determine a selected filter.
        full = preview
        if task.get('load_fns_data', True) or irkkt_statuses:
            full = await ya_full_document(client, token, fs_number, preview, retries)
            if task['kind'] != 'reports' and canonical_document_key(full) != key:
                raise ValueError('ЯОФД: тип полного документа не совпал с поиском')
            full_date = parse_api_datetime(ya_fiscal_document(full).get('dateTime'))
            if full_date != date:
                raise ValueError('ЯОФД: дата полного документа не совпала с поиском')
            if not ya_status_matches(full, irkkt_statuses or []):
                return
        if report_key:
            report_types[str(fiscal.get('fiscalDocumentNumber')) + ':' + str(fiscal.get('fiscalSign'))] = report_key
        if output is None:
            output = IntermediateBuffer(profile, store.memory_budget if store else IntermediateMemory(profile['intermediate_memory_mb']))
            output.write(b'{"documents":[')
        if not first:
            output.write(b',')
        for part in json.JSONEncoder(ensure_ascii=False, separators=(',', ':')).iterencode(full):
            output.write(part.encode('utf-8'))
        first = False

    try:
        if task['kind'] == 'reports':
            body = {'fiscalDriveNumber': fs_number, 'startDate': start.date().isoformat(),
                    'endDate': end.date().isoformat()}
            if wanted != set(YA_REPORT_TYPES):
                body['fiscalDocType'] = ','.join(sorted(YA_REPORT_TYPES[k] for k in wanted))
            async def report_page(parameters):
                page = await ya_item_stream(client, token, '/ofdapi/v1/getFiscalReport', parameters, retries)
                return page
            probe = await report_page(body)
            try:
                expected_ids = set()
                count = 0
                for document in ya_page_documents(probe):
                    count += 1
                    fiscal = ya_fiscal_document(document)
                    expected_ids.add((str(fiscal.get('fiscalDocumentNumber')), str(fiscal.get('fiscalSign'))))
                    if len(wanted) == 1:
                        await append_document(document, next(iter(wanted)))
                if count != ya_nonnegative_count(probe.metadata()) or len(expected_ids) != count:
                    raise ValueError('ЯОФД: число фискальных отчётов не совпало со счётчиком / найдены дубли')
            finally:
                probe.close()
            if len(wanted) > 1 and expected_ids:
                # The PDF does not unambiguously map native code to each report
                # category. Query explicit types only for non-empty FN/windows.
                actual_ids = set()
                for key in sorted(wanted):
                    page = await report_page({**body, 'fiscalDocType': YA_REPORT_TYPES[key]})
                    try:
                        count = 0
                        for document in ya_page_documents(page):
                            fiscal = ya_fiscal_document(document)
                            identity = (str(fiscal.get('fiscalDocumentNumber')), str(fiscal.get('fiscalSign')))
                            if identity in actual_ids:
                                raise ValueError('ЯОФД: отчёт вернулся в нескольких типах')
                            actual_ids.add(identity)
                            count += 1
                            await append_document(document, key)
                        if count != ya_nonnegative_count(page.metadata()):
                            raise ValueError('ЯОФД: число фискальных отчётов не совпало со счётчиком')
                    finally:
                        page.close()
                if actual_ids != expected_ids:
                    raise ValueError('ЯОФД: состав отчётов изменился при уточнении их типов')
        elif task['kind'] == 'receipts':
            body = {'fiscalDriveNumber': fs_number, 'date': start.date().isoformat(),
                    'timeStart': start.strftime('%H:%M:%S'), 'timeEnd': end.strftime('%H:%M:%S')}
            expected = ya_nonnegative_count(await ya_request(client, token, '/ofdapi/v1/getDocCount', body, expected='count', retries=retries))
            received, last_fd = 0, -1
            while received < expected:
                width = min(3000, expected - received)
                page = await ya_item_stream(client, token, '/ofdapi/v1/documents',
                    {**body, 'interval': f'{received + 1},{received + width}', 'sort': 'fiscalDocumentNumber:asc'}, retries)
                try:
                    count = 0
                    for document in ya_page_documents(page):
                        fd = document.get('fiscalDocumentNumber')
                        if fd is None or not str(fd).isdigit() or int(fd) <= last_fd:
                            raise ValueError('ЯОФД: повтор или неверный порядок страниц документов')
                        last_fd = int(fd)
                        count += 1
                        await append_document(document)
                    if count != width:
                        raise ValueError('ЯОФД: страница документов неполная, требуется повтор')
                    received += count
                finally:
                    page.close()
            final_count = ya_nonnegative_count(await ya_request(client, token, '/ofdapi/v1/getDocCount', body, expected='count', retries=retries))
            if final_count != expected:
                raise ValueError('ЯОФД: количество документов изменилось во время выгрузки, требуется повтор')
        elif task['kind'] == 'shifts':
            data = await ya_request(client, token, '/ofdapi/v2/KKTShift',
                {'fiscalDriveNumber': fs_number, 'startDate': start.date().isoformat(),
                 'endDate': end.date().isoformat(), 'type': 'full'}, expected='shifts', retries=retries)
            if not isinstance(data['shifts'], list):
                raise ValueError('ЯОФД: список смен должен быть массивом')
            seen_shifts = set()
            for shift in data['shifts']:
                if not isinstance(shift, dict) or shift.get('shiftNumber') is None:
                    raise ValueError('ЯОФД: некорректная смена')
                number = str(shift['shiftNumber'])
                if number in seen_shifts or (shift_num and number != shift_num):
                    continue
                seen_shifts.add(number)
                page = await ya_item_stream(client, token, '/ofdapi/v1/documentsShift',
                    {'fiscalDriveNumber': fs_number, 'shiftNumber': number, 'docType': sorted(wanted)}, retries)
                try:
                    found = set()
                    for document in ya_page_documents(page):
                        key = canonical_document_key(document)
                        if key in found:
                            raise ValueError('ЯОФД: повторный отчет в смене')
                        found.add(key)
                        await append_document(document)
                    # An existing open/close time requires its fiscal report.
                    for key, date_key in [('open_shift', 'openDateTime'), ('close_shift', 'closeDateTime')]:
                        if key in wanted and shift.get(date_key) and key not in found:
                            raise ValueError('ЯОФД: в смене отсутствует ожидаемый отчет')
                finally:
                    page.close()
        else:
            raise ValueError('ЯОФД: неизвестный вид задания')
        if output is None:
            metadata = {'documents': [], 'fsFactoryNumber': fs_number, 'api_token_key': organisation_key}
            if task['kind'] == 'reports':
                metadata['native_document_types'] = report_types
            return SmallDocumentPage(metadata, array_key='documents')
        output.write(b'],"fsFactoryNumber":' + json.dumps(fs_number).encode())
        output.write(b',"api_token_key":' + json.dumps(organisation_key).encode())
        if task['kind'] == 'reports':
            output.write(b',"native_document_types":')
            output.write(json.dumps(report_types).encode())
            if len(wanted) == 1:
                output.write(b',"native_document_type":')
                output.write(json.dumps(next(iter(wanted))).encode())
        output.write(b'}')
        result = DocumentStream(output, profile['http_chunk_kb'] * 1024)
        await asyncio.to_thread(result.metadata)
        return result
    except BaseException:
        if output is not None: output.close()
        raise


def canonical_document_key(document: dict[str, Any]) -> str:
    fiscal = ya_fiscal_document(document)
    names = {'receipt': 'ticket', 'bso': 'bso', 'receipt_correction': 'receipt_correction',
             'bso_correction': 'bso_correction', 'open_shift': 'open_shift', 'close_shift': 'close_shift'}
    if fiscal.get('doctype') in names:
        return names[fiscal['doctype']]
    codes = {1: 'registration', 11: 'registration', 12: 'reregistration', 13: 'close',
             2: 'open_shift', 5: 'close_shift', 3: 'ticket', 4: 'bso',
             31: 'receipt_correction', 41: 'bso_correction'}
    try:
        return codes.get(int(fiscal.get('code')), 'unknown')
    except (ValueError, TypeError):
        return 'unknown'


def classify_document(document: dict[str, Any]) -> str:
    key = canonical_document_key(document)
    if key in DOCUMENT_TYPES:
        return str(DOCUMENT_TYPES[key]["label"])
    return str(document.get("transactionType") or "Неизвестный тип")


def extract_amount(document: dict[str, Any]) -> Any:
    amount = ya_fiscal_document(document).get('totalSum')
    return str(Decimal(str(amount)) / 100) if amount is not None else None


def ya_result_type(document: dict[str, Any], metadata: dict[str, Any]) -> str:
    fiscal = ya_fiscal_document(document)
    identity = str(fiscal.get('fiscalDocumentNumber')) + ':' + str(fiscal.get('fiscalSign'))
    return (metadata.get('native_document_types', {}).get(identity)
            or metadata.get('native_document_type') or canonical_document_key(document))


def normalize_result(
    document: dict[str, Any],
    response_data: dict[str, Any],
    candidate: dict[str, Any],
) -> dict[str, Any]:
    kkm = candidate["kkm"]
    drive = candidate.get("drive") or {}
    fs_number = (
        ya_fiscal_document(document).get("fiscalDriveNumber")
        or response_data.get("fsFactoryNumber")
        or candidate.get("fs_number")
    )

    response_meta = {
        key: value for key, value in response_data.items() if key != "documents"
    }

    fiscal = ya_fiscal_document(document)
    meta = document.get('meta') or {}
    response = document.get('responsemessage') or {}
    fns = response.get('messageFNS') or {}
    full_service_data = isinstance(document.get('requestmessage'), dict)
    transaction_date_raw = fiscal.get('dateTime')
    inserted_at_raw = meta.get('receiveTimeMs') or fiscal.get('receivingDate')
    native_type = ya_result_type(document, response_data)
    activation_date_raw = transaction_date_raw if native_type == "registration" else drive.get("activationDate")
    close_archive_date_raw = transaction_date_raw if native_type == "close" else drive.get("closeArchiveDate")
    expire_date_raw = drive.get("expireDate")

    return {
        "date": format_api_datetime(transaction_date_raw),
        "date_raw": transaction_date_raw,
        "date_sort": sortable_api_datetime(transaction_date_raw),
        "inserted_at": format_api_datetime(inserted_at_raw),
        "inserted_at_raw": inserted_at_raw,
        "inserted_at_sort": sortable_api_datetime(inserted_at_raw),
        "type": str(DOCUMENT_TYPES.get(native_type, {}).get('label') or classify_document(document)),
        "document_key": native_type,
        "raw_type": fiscal.get("doctype") or fiscal.get("code"),
        "amount": extract_amount(document),
        "kkm_internal_name": (
            kkm.get("kkmInternalName") or kkm.get("title") or ""
        ),
        "kkm_reg_id": (str(fiscal.get("kktRegId") or kkm.get("kkmRegId")).zfill(16) if fiscal.get("kktRegId") or kkm.get("kkmRegId") else ""),
        "kkm_factory_number": (
            fiscal.get("kktNumber") or response_data.get("kkmFactoryNumber") or kkm.get("kkmFactoryNumber")
        ),
        "fs_number": fs_number,
        "fd": fiscal.get("fiscalDocumentNumber"),
        "fpd": fiscal.get("fiscalSign"),
        "shift": fiscal.get("shiftNumber"),
        "fns_flc_status": "Ошибка ФЛК" if meta.get("flcError") is True or meta.get("flcValidationErrors") is True else None,
        "fns_status": fns.get("fnsStatus") if full_service_data else "Не загружены",
        "full_service_data": full_service_data,
        "fns_description": fns.get("fnsError"),
        "fns_confirmation": format_api_datetime(fns.get("fnsTimeMs")),
        "retail_place": fiscal.get("retailPlace") or kkm.get("_retailPlaceTitle") or response_data.get("title") or "",
        "retail_place_id": kkm.get("_retailPlaceId"),
        "address": (
            fiscal.get("retailAddress") or fiscal.get("retailPlaceAddress") or response_data.get("kkmAddress")
            or kkm.get("kkmAddress")
            or kkm.get("address")
            or kkm.get("_retailPlaceAddress")
            or ""
        ),
        "online": kkm.get("online"),
        "activation_date": format_api_datetime(activation_date_raw),
        "activation_date_raw": activation_date_raw,
        "close_archive_date": format_api_datetime(close_archive_date_raw),
        "close_archive_date_raw": close_archive_date_raw,
        "expire_date": format_api_datetime(expire_date_raw),
        "expire_date_raw": expire_date_raw,
        "raw": {
            "document": document,
            "responseMeta": response_meta,
            "kkm": kkm,
            "fiscalDrive": drive,
        },
    }


def add_filtered_task(
    task_map: dict[tuple[str, str], dict[str, Any]],
    candidate: dict[str, Any],
    document_key: str,
    api_type: str,
    date_from: str,
    date_to: str,
    irkkt_statuses: list[str],
    shift_num: str,
) -> None:
    rnm = str(candidate["kkm"].get("kkmRegId") or "")
    fs_number = str(candidate.get("fs_number") or "")
    if not rnm or not fs_number:
        return

    key = (rnm, fs_number)
    task = task_map.setdefault(
        key,
        {
            "kind": "filtered",
            "candidate": candidate,
            "transaction_types": [],
            "wanted_keys": [],
            "date_from": date_from,
            "date_to": date_to,
            "irkkt_statuses": list(irkkt_statuses),
            "shift_num": shift_num,
        },
    )

    if api_type not in task["transaction_types"]:
        task["transaction_types"].append(api_type)
    if document_key not in task["wanted_keys"]:
        task["wanted_keys"].append(document_key)


def build_document_tasks(active_candidates, close_candidates, activation_candidates, selected_types,
                         date_from, date_to, irkkt_statuses, shift_num, period_start, period_end):
    tasks = []
    # Explicit fiscalDocType avoids ambiguous report codes across API versions.
    groups = [('reports', selected_types & set(YA_REPORT_TYPES), 7)]
    groups += [('receipts', selected_types & YA_RECEIPT_TYPES, 1),
               ('shifts', selected_types & YA_SHIFT_TYPES, 31)]
    for candidate in active_candidates:
        for kind, wanted, width in groups:
            if not wanted:
                continue
            day = period_start.date()
            while day <= period_end.date():
                end = min(day + timedelta(days=width - 1), period_end.date())
                tasks.append({'kind': kind, 'candidate': candidate, 'wanted_keys': sorted(wanted),
                    'transaction_types': sorted(wanted),
                    'date_from': max(datetime.combine(day, datetime.min.time()), period_start).isoformat(),
                    'date_to': min(datetime.combine(end, datetime.max.time()).replace(microsecond=0), period_end).isoformat(),
                    'irkkt_statuses': list(irkkt_statuses), 'shift_num': shift_num, 'load_fns_data': False})
                day = end + timedelta(days=1)
    return tasks


def task_label(task: dict[str, Any]) -> dict[str, Any]:
    candidate = task["candidate"]
    return {
        "kind": task.get("kind"),
        "rnm": candidate.get("kkm", {}).get("kkmRegId"),
        "fs_number": candidate.get("fs_number"),
        "types": [
            str(DOCUMENT_TYPES.get(key, {}).get("label") or key)
            for key in (task.get("wanted_keys") or [])
        ],
        "date_from": task.get("date_from"),
        "date_to": task.get("date_to"),
        "error": task.get("error", ""),
        "error_code": task.get("error_code", ""),
        "error_scope": task.get("error_scope", ""),
    }


def excluded_fn_denial(task: dict[str, Any], exclusions: set[str]) -> bool:
    return (task.get('error_code') == 'access_denied' and task.get('error_scope') == 'fn'
            and task.get('candidate', {}).get('fs_number') in exclusions)


async def execute_task_batch(
    client: httpx.AsyncClient,
    token: str,
    organisation_key: str,
    tasks: list[dict[str, Any]],
    *,
    concurrency: int,
    retries: int,
    stage: str,
) -> tuple[DiskRows, list[dict[str, Any]], int]:
    concurrency = effective_concurrency(concurrency)
    semaphore = asyncio.Semaphore(max(1, concurrency))
    store = SEARCH_STORE.get()
    if store is None:
        raise RuntimeError("Не открыт дисковый индекс результата")
    results = store.rows()
    failed: list[dict[str, Any]] = []
    exclusions = get_fn_access_exclusions()
    excluded_failures = 0
    completed = 0
    succeeded = 0
    total = len(tasks)
    fn_permission_checks = {}
    fn_permissions = set()
    denied_fns = {}

    async def fetch_native(task):
        candidate = task['candidate']
        fn = str(candidate['fs_number'])

        async def invoke():
            if task['kind'] == 'reports' and fn in denied_fns:
                raise YaAccessError(denied_fns[fn], scope='fn')
            try:
                return await get_documents(client, token, organisation_key,
                    str(candidate['kkm'].get('kkmRegId')), fn,
                    str(task['date_from']), str(task['date_to']), task.get('transaction_types'),
                    irkkt_statuses=task.get('irkkt_statuses') or [],
                    shift_num=str(task.get('shift_num') or ''), retries=retries, task=task)
            except YaAccessError as error:
                # A single inaccessible FD must not deny an otherwise valid FN.
                if task['kind'] == 'reports' and error.scope == 'fn':
                    denied_fns[fn] = str(error)
                raise

        if task['kind'] == 'reports' and fn not in fn_permissions:
            async with fn_permission_checks.setdefault(fn, asyncio.Lock()):
                if fn not in fn_permissions:
                    data = await invoke()
                    fn_permissions.add(fn)
                    return data
        return await invoke()
    # Old persisted retry tasks have no typed conditions and remain compatible.
    task_requests: dict[int, SearchRequest] = {}
    request_models: dict[int, SearchRequest] = {}
    for task in tasks:
        if task.get("query_request"):
            key = id(task["query_request"])
            if key not in request_models:
                request_models[key] = SearchRequest.model_validate(task["query_request"])
            task_requests[id(task)] = request_models[key]

    set_state(stage=stage, done=0, total=total, found=0, errors=0, message="")

    async def worker(task: dict[str, Any]) -> None:
        nonlocal completed, succeeded, excluded_failures
        candidate = task["candidate"]
        kkm = candidate["kkm"]

        try:
            async with semaphore:
                data = await fetch_native(task)

            def save_documents() -> None:
                try:
                    wanted_keys = set(task.get("wanted_keys") or [])
                    metadata = data.metadata()
                    query_request = task_requests.get(id(task))
                    for document in data.documents():
                        if store.cancelled.is_set():
                            raise RuntimeError("Запрос остановлен")
                        if ya_result_type(document, metadata) in wanted_keys:
                            row = normalize_result(document, metadata, candidate)
                            actual_kkm = {**kkm, '_yaInventoryOnly': False, '_yaDirectFN': False, 'kkmRegId': row.get('kkm_reg_id'),
                                'kkmFactoryNumber': row.get('kkm_factory_number'), 'kkmAddress': row.get('address'),
                                '_retailPlaceTitle': row.get('retail_place'), 'kkmInternalName': row.get('kkm_internal_name')}
                            if query_request is None or (kkm_matches_query(actual_kkm, query_request)
                                    and matches_query_chips(actual_kkm, query_request, fs_number=str(row.get('fs_number') or ''), row=row)):
                                store.add(row)
                finally:
                    data.close()
            if isinstance(data, SmallDocumentPage) and not data.records:
                data.close()
            else:
                await asyncio.to_thread(save_documents)

            succeeded += 1
        except Exception as error:
            failed_task = dict(task)
            failed_task["error"] = safe_error_text(error)
            if isinstance(error, (YaAccessError, YaAuthError)):
                failed_task['error'] = str(error)
            failed_task['retryable'] = not isinstance(error, (YaAccessError, YaAuthError))
            if isinstance(error, YaAccessError):
                failed_task['error_scope'] = error.scope
            failed_task['error_code'] = ('access_denied' if isinstance(error, YaAccessError)
                                         else 'invalid_token' if isinstance(error, YaAuthError) else 'request_failed')
            failed.append(failed_task)
            excluded_failures += excluded_fn_denial(failed_task, exclusions)
        finally:
            completed += 1
            set_state(
                done=completed,
                total=total,
                found=len(results),
                errors=len(failed) - excluded_failures,
            )

    await run_bounded_workers(tasks, worker, concurrency)
    if store.pending:
        await finish_storage_work(store.flush)
    return results, failed, succeeded


async def execute_tasks_with_recovery(
    client: httpx.AsyncClient,
    token: str,
    organisation_key: str,
    tasks: list[dict[str, Any]],
    *,
    primary_concurrency: int,
) -> tuple[DiskRows, list[dict[str, Any]], int]:
    """Быстрый проход -> медленный добор -> финальный добор."""
    primary_concurrency = effective_concurrency(primary_concurrency)
    all_results = SEARCH_STORE.get().rows()
    total_succeeded = 0

    rows, failed, succeeded = await execute_task_batch(
        client,
        token,
        organisation_key,
        tasks,
        concurrency=primary_concurrency,
        retries=1,
        stage="Получение документов ЯОФД",
    )
    total_succeeded += succeeded

    permanent = [task for task in failed if task.get('retryable') is False]
    failed = [task for task in failed if task.get('retryable') is not False]

    if failed:
        rows, failed, succeeded = await execute_task_batch(
            client,
            token,
            organisation_key,
            failed,
            concurrency=min(RETRY_CONCURRENCY, max(1, len(failed))),
            retries=1,
            stage=f"Автоповтор неудачных запросов ({len(failed)})",
        )
        total_succeeded += succeeded

        permanent.extend(task for task in failed if task.get('retryable') is False)
        failed = [task for task in failed if task.get('retryable') is not False]

    if failed:
        rows, failed, succeeded = await execute_task_batch(
            client,
            token,
            organisation_key,
            failed,
            concurrency=min(FINAL_RETRY_CONCURRENCY, max(1, len(failed))),
            retries=1,
            stage=f"Финальный медленный повтор ({len(failed)})",
        )
        total_succeeded += succeeded

    return all_results, permanent + failed, total_succeeded


def deduplicate(rows: Any) -> Any:
    if isinstance(rows, DiskRows):
        return rows
    unique: dict[tuple[Any, Any, Any, Any], dict[str, Any]] = {}
    for row in rows:
        # Тип включаем в ключ: теоретически ФД уникален внутри ФН, но так
        # безопаснее при необычных ответах API.
        key = (
            row.get("kkm_reg_id"),
            row.get("fs_number"),
            row.get("fd"),
            row.get("type"),
        )
        unique[key] = row
    return list(unique.values())


def make_counts(rows: Any) -> dict[str, int]:
    if isinstance(rows, DiskRows):
        return rows.counts()
    counts: dict[str, int] = {}
    for row in rows:
        label = str(row.get("type") or "Неизвестный тип")
        counts[label] = counts.get(label, 0) + 1
    return counts

def summarise_query_checks(planned_queries: int, successful_queries: int,
                           failed_tasks: list[dict[str, Any]], catalog_failed_count: int,
                           registration_unverifiable_count: int) -> dict[str, Any]:
    failed_count = len(failed_tasks)
    completeness = round(successful_queries / planned_queries * 100, 2) if planned_queries else 100.0
    catalog_complete = catalog_failed_count == 0
    request_complete = failed_count == 0
    registration_coverage_complete = registration_unverifiable_count == 0
    access_groups = {}
    for task in failed_tasks:
        if task.get('error_code') != 'access_denied' or task.get('error_scope') != 'fn':
            continue
        label = task_label(task)
        fn = label['fs_number']
        group = access_groups.setdefault(fn, {'fs_number': fn, 'rnm': label['rnm'],
            'error': label['error'], 'windows': []})
        group['windows'].append({'date_from': label['date_from'], 'date_to': label['date_to'],
                                 'types': label['types']})
    for group in access_groups.values():
        group['windows'].sort(key=lambda window: window['date_from'])

    return {
        "completeness": {
            "catalog_complete": catalog_complete,
            "catalog_failed_places": catalog_failed_count,
            "planned_queries": planned_queries,
            "successful_queries": successful_queries,
            "failed_queries": failed_count,
            "query_completeness_percent": completeness,
            "request_complete": request_complete,
            "registration_coverage_complete": registration_coverage_complete,
            "all_planned_checks_complete": catalog_complete and request_complete,
            "full_coverage": catalog_complete and request_complete and registration_coverage_complete,
        },
        "failed_queries": [task_label(task) for task in failed_tasks[:200]],
        "access_denied_fn_count": len(access_groups),
        "access_denied_query_count": sum(task.get('error_code') == 'access_denied' for task in failed_tasks),
        "access_denied_document_query_count": sum(task.get('error_code') == 'access_denied'
            and task.get('error_scope') != 'fn' for task in failed_tasks),
        "access_denied_groups": list(access_groups.values())[:200],
        "request_failure_count": sum(task.get('error_code') != 'access_denied' for task in failed_tasks),
    }


def result_for_ui(result: dict[str, Any], failed_tasks: list[dict[str, Any]]) -> dict[str, Any]:
    result = apply_fn_access_exclusions(result, failed_tasks)
    batch = result.get("batch")
    if batch and any(stage["phase"] != "completed" for stage in batch["stages"]):
        return {**result, "completeness": {**result["completeness"], "full_coverage": False}}
    return result


def apply_fn_access_exclusions(result: dict[str, Any], failed_tasks: list[dict[str, Any]]) -> dict[str, Any]:
    exclusions = get_fn_access_exclusions()
    if not exclusions:
        return result
    checks = result.get('completeness') or {}
    if checks.get('failed_queries') != len(failed_tasks):
        return result  # A legacy snapshot without complete retry data cannot be adjusted.
    visible = [task for task in failed_tasks if not excluded_fn_denial(task, exclusions)]
    excluded = len(failed_tasks) - len(visible)
    if not excluded:
        return result
    # Keep diagnostic failures on disk and remove exclusions from the displayed
    # plan. They must never be added to the successful query count.
    return {**result, **summarise_query_checks(
        checks['planned_queries'] - excluded, checks['successful_queries'], visible,
        checks['catalog_failed_places'], result.get('registration_unverifiable_count', 0),
    )}


def set_completed_search_state(payload: dict[str, Any], failures: list[dict[str, Any]], incomplete_message: str) -> None:
    visible = result_for_ui(payload, failures)
    checks = visible['completeness']
    set_state(stage='Готово', done=checks['successful_queries'], total=checks['planned_queries'],
              found=payload['total_rows'], errors=checks['failed_queries'],
              message=('Все запланированные проверки выполнены' if checks['all_planned_checks_complete']
                       else incomplete_message))


def build_payload(
    *,
    organisation_name: str,
    date_from_user: str,
    date_to_user: str,
    used_cache: bool,
    cache_age_minutes: float | None,
    kkm_count: int | None,
    matched_kkm_count: int | None,
    active_count: int,
    close_candidate_count: int,
    new_fs_count: int,
    uncertain_count: int,
    registration_unverifiable_count: int,
    rows: list[dict[str, Any]] | DiskRows,
    planned_queries: int,
    successful_queries: int,
    failed_tasks: list[dict[str, Any]],
    catalog_failed_places: list[dict[str, Any]],
    elapsed_seconds: float,
    query_filters: dict[str, Any],
) -> dict[str, Any]:
    return {
        "organisation": organisation_name,
        "period": {"from": date_from_user, "to": date_to_user},
        "used_cache": used_cache,
        "cache_age_minutes": cache_age_minutes,
        "kkm_count": kkm_count,
        "matched_kkm_count": matched_kkm_count,
        "candidate_count": active_count,
        "close_candidate_count": close_candidate_count,
        "new_fs_count": new_fs_count,
        "uncertain_candidate_count": uncertain_count,
        "registration_unverifiable_count": registration_unverifiable_count,
        "counts": make_counts(rows),
        "elapsed_seconds": round(elapsed_seconds, 1),
        "rows": [] if isinstance(rows, DiskRows) else rows,
        "store_id": rows.store_id if isinstance(rows, DiskRows) else None,
        "total_rows": len(rows),
        "paged": isinstance(rows, DiskRows),
        "large_selection": len(rows) >= 100000,
        "query_filters": query_filters,
        **summarise_query_checks(planned_queries, successful_queries, failed_tasks, len(catalog_failed_places),
                                 registration_unverifiable_count),
        "catalog_failures": [
            {
                "retailPlaceId": item.get("place", {}).get("retailPlaceId"),
                "title": item.get("place", {}).get("title"),
                "error": item.get("error", ""),
            }
            for item in catalog_failed_places[:200]
        ],
    }


SEARCH_STAGE_DAYS = 30


def search_period(request: SearchRequest) -> tuple[datetime, datetime]:
    try:
        start_day = datetime.strptime(request.date_from, "%Y-%m-%d")
        end_day = datetime.strptime(request.date_to, "%Y-%m-%d")
        start_time = datetime.strptime(request.time_from or "00:00", "%H:%M").time()
        end_time = datetime.strptime(request.time_to or "23:59", "%H:%M").time()
    except ValueError as error:
        raise ValueError("Проверь формат даты и времени") from error

    period_start = datetime.combine(start_day.date(), start_time)
    period_end = datetime.combine(end_day.date(), end_time).replace(second=59)

    if period_end < period_start:
        raise ValueError("Конец периода не может быть раньше начала")
    return period_start, period_end


def split_search_request(request: SearchRequest) -> list[SearchRequest]:
    start, end = search_period(request)
    day, last_day = start.date(), end.date()
    stages = []
    while True:
        final_day = day + timedelta(days=min(SEARCH_STAGE_DAYS - 1, (last_day - day).days))
        stages.append(request.model_copy(update={
            'date_from': day.isoformat(), 'date_to': final_day.isoformat(),
            'time_from': request.time_from if day == start.date() else '00:00',
            'time_to': request.time_to if final_day == last_day else '23:59',
            'refresh_kkt': request.refresh_kkt and not stages,
        }))
        if final_day == last_day:
            return stages
        day = final_day + timedelta(days=1)


async def open_search_store(copy_from: DiskRows | None = None) -> DocumentStore:
    copied: list[DocumentStore] = []

    def create_store() -> DocumentStore:
        copied.append(DocumentStore(copy_from=copy_from))
        return copied[0]

    try:
        store = await finish_storage_work(create_store) if copy_from is not None else DocumentStore()
    except asyncio.CancelledError:
        if copied:
            copied[0].cancelled.set()
            await finish_storage_work(copied[0].close)
            remove_unpublished_store(copied[0])
        raise
    SEARCH_STORE.set(store)
    return store


async def perform_search(request: SearchRequest, *, batch_request: SearchRequest | None = None,
                         previous: dict[str, Any] | None = None) -> dict[str, Any]:
    profile = get_load_profile()
    # The single saved load setting replaces the old filter-panel override.
    request.concurrency = profile["concurrency_cap"]
    SEARCH_PROFILE.set(profile)
    SEARCH_CONCURRENCY_CAP.set(profile["concurrency_cap"])
    started = time.perf_counter()
    period_start, period_end = search_period(request)
    if (period_end.date() - period_start.date()).days >= SEARCH_STAGE_DAYS:
        raise ValueError("Этап запроса должен охватывать не более 30 календарных дней")

    selected_types = set(request.document_types) & set(DOCUMENT_TYPES)
    if not selected_types:
        raise ValueError("Выбери хотя бы один тип фискального документа")

    if set(request.irkkt_statuses) - IRKKT_STATUSES:
        raise ValueError('ЯОФД использует отдельные признаки ответа ФНС и ошибок ФЛК. Выбери фильтры заново.')
    statuses = list(request.irkkt_statuses)

    shift_num = request.shift_num.strip()
    if shift_num and not shift_num.isdigit():
        raise ValueError("Номер смены должен содержать только цифры")

    date_from = period_start.strftime("%Y-%m-%dT%H:%M:%S")
    date_to = period_end.strftime("%Y-%m-%dT%H:%M:%S")

    # При высокой параллельности нужен запас соединений, иначе задачи будут
    # простаивать внутри локального пула, а не реально выполняться параллельно.
    # Never allocate hundreds of idle sockets for a reduced tray limit.
    if previous is None:
        ya_configure_transport(request.ya_api_parallelism)
    connection_budget = request.ya_api_parallelism
    max_connections = connection_budget
    max_keepalive = min(connection_budget, 32)
    limits = httpx.Limits(
        max_connections=max_connections,
        max_keepalive_connections=max_keepalive,
        keepalive_expiry=60,
    )
    timeout = httpx.Timeout(connect=8, read=30, write=15, pool=10)

    store = await open_search_store(previous["rows"] if previous is not None else None)
    async with create_http_client(limits=limits, timeout=timeout, http2=False) as client:
        set_state(stage="Авторизация", done=0, total=1, found=0, errors=0)
        token = await get_token(client)
        if previous is not None and hashlib.sha256(token.encode()).hexdigest() != previous["meta"]["organisation_key"]:
            raise ValueError("Для продолжения запроса выбери тот же API-токен, с которым он был запущен")

        set_state(stage="Организация", done=0, total=1, found=0, errors=0)
        organisations = await get_organisations(client, token)
        if not organisations:
            raise RuntimeError("Организации не найдены")

        organisation = organisations[0]
        organisation_key = str(organisation["organisationKey"])
        organisation_name = str(organisation.get("organizationName") or "")

        kkms = None
        cache_age = None
        used_cache = False
        catalog_failed_places = []
        direct_fns = ya_exact_fns(request)
        names_needed = ya_names_required(request)
        if direct_fns:
            kkms = [{'kkmRegId': '', 'fsFactoryNumber': fn,
                     'fiscalDrives': [{'fsFactoryNumber': fn}], '_yaDirectFN': True}
                    for fn in direct_fns]
            set_state(stage='Прямой запрос по указанным ФН', done=0, total=len(direct_fns), found=0, errors=0, message='')
        else:
            if not request.refresh_kkt:
                kkms, cache_age = load_cache(organisation_key)
                used_cache = kkms is not None
            if kkms is None:
                kkms, catalog_failed_places = await collect_fn_inventory(client, token,
                    prefer_fn_list=not bool(request.rnm.strip()))
                if not catalog_failed_places:
                    save_cache(organisation_key, kkms, 0)
                    cache_age = 0.0
        if names_needed and not all(kkm.get('_yaNamesComplete') for kkm in kkms):
            kkms, name_failures = await enrich_kkt_names(client, token, organisation_key, kkms)
            catalog_failed_places.extend(name_failures)
            if not direct_fns and not catalog_failed_places:
                save_cache(organisation_key, kkms, 0)

        all_kkm_count = None if any(row.get("_yaFnOnly") for row in kkms) else len(kkms)

        set_state(stage="Применение условий запроса", done=0, total=1, found=0, errors=0)
        filtered_kkms = [kkm for kkm in kkms if direct_fns or ya_prefilter_kkm(kkm, request)]
        inventory_stats = {
            'catalog_identity': 'fn' if any(row.get('_yaFnOnly') for row in kkms) else 'kkm',
            'fn_count': len({d['fsFactoryNumber'] for row in kkms for d in prepare_drives(row)}),
            'matched_fn_count': len({d['fsFactoryNumber'] for row in filtered_kkms for d in prepare_drives(row)}),
        }

        active, close_candidates, activation_candidates, uncertain_count = build_candidates(
            filtered_kkms,
            period_start,
            period_end,
            request.fs_number,
        )

        # In particular a full FN chip must not request all historical FN of its KKT.
        def selected_candidate(candidate: dict[str, Any]) -> bool:
            return (bool(direct_fns) or candidate['kkm'].get('_yaInventoryOnly')
                    or matches_query_chips(candidate["kkm"], request, fs_number=candidate["fs_number"]))

        active = [candidate for candidate in active if selected_candidate(candidate)]
        close_candidates = [candidate for candidate in close_candidates if selected_candidate(candidate)]
        activation_candidates = [candidate for candidate in activation_candidates if selected_candidate(candidate)]
        # Recalculate uncertainty after the typed FN prefilter, not for excluded FN.
        uncertain_count = 0

        tasks = build_document_tasks(
            active,
            close_candidates,
            activation_candidates,
            selected_types,
            date_from,
            date_to,
            statuses,
            shift_num,
            period_start,
            period_end,
        )

        for task in tasks:
            task['load_fns_data'] = request.load_fns_data or bool(statuses)

        if (request.query_conditions or request.query_terms or direct_fns or request.rnm
                or request.kkt_factory_number or request.fs_number or request.internal_name
                or request.retail_place or request.address):
            query_request = request.model_dump()
            for task in tasks:
                task["query_request"] = query_request

        planned_queries = len(tasks)
        rows = store.rows()
        failed_tasks: list[dict[str, Any]] = []
        successful_queries = 0

        if tasks:
            rows, failed_tasks, successful_queries = await execute_tasks_with_recovery(
                client,
                token,
                organisation_key,
                tasks,
                primary_concurrency=request.concurrency,
            )

    await finish_storage_work(store.close)
    rows = deduplicate(rows)
    rows.sort(key=lambda item: str(item.get("date_sort") or ""), reverse=True)

    elapsed = time.perf_counter() - started
    if previous is not None:
        base = previous["meta"]["payload_base"]
        planned_queries += base["planned_queries"]
        successful_queries += base["successful_queries"]
        failed_tasks = [*previous["failed_tasks"], *failed_tasks]
        old_failures = base["catalog_failed_places"]
        catalog_failed_places = [*old_failures, *(item for item in catalog_failed_places if item not in old_failures)]
        elapsed += base["initial_elapsed"]

    original_request = batch_request or request
    query_filters = {
        "document_types": sorted(selected_types),
        "load_kkt_names": request.load_kkt_names,
        "load_fns_data": request.load_fns_data or bool(statuses),
        "ya_api_parallelism": request.ya_api_parallelism,
        "query_terms": [term for term in request.query_terms if clean_text(term)],
        "query_conditions": [condition.model_dump() for condition in request.query_conditions],
        "date_from": original_request.date_from,
        "date_to": original_request.date_to,
        "time_from": original_request.time_from,
        "time_to": original_request.time_to,
        "rnm": request.rnm,
        "kkt_factory_number": request.kkt_factory_number,
        "fs_number": request.fs_number,
        "internal_name": request.internal_name,
        "retail_place": request.retail_place,
        "address": request.address,
        "shift_num": shift_num,
        "irkkt_statuses": statuses,
        "concurrency": request.concurrency,
    }

    payload = build_payload(
        organisation_name=organisation_name,
        date_from_user=original_request.date_from,
        date_to_user=original_request.date_to,
        used_cache=used_cache,
        cache_age_minutes=cache_age,
        kkm_count=all_kkm_count,
        matched_kkm_count=None if any(row.get("_yaFnOnly") for row in filtered_kkms) else len(filtered_kkms),
        active_count=len(active),
        close_candidate_count=len(close_candidates),
        new_fs_count=len(activation_candidates),
        uncertain_count=uncertain_count,
        registration_unverifiable_count=(uncertain_count if "registration" in selected_types else 0),
        rows=rows,
        planned_queries=planned_queries,
        successful_queries=successful_queries,
        failed_tasks=failed_tasks,
        catalog_failed_places=catalog_failed_places,
        elapsed_seconds=elapsed,
        query_filters=query_filters,
    )

    payload.update(inventory_stats)
    payload['api_transport'] = ya_transport_stats()
    LAST_SEARCH["rows"] = rows
    LAST_SEARCH["failed_tasks"] = failed_tasks
    LAST_SEARCH["meta"] = {
        "organisation_key": organisation_key,
        "organisation_name": organisation_name,
        "request": original_request.model_dump(),
        "payload_base": {
            **inventory_stats,
            'api_transport': payload['api_transport'],
            "used_cache": used_cache,
            "cache_age_minutes": cache_age,
            "kkm_count": all_kkm_count,
            "matched_kkm_count": None if any(row.get("_yaFnOnly") for row in filtered_kkms) else len(filtered_kkms),
            "active_count": len(active),
            "close_candidate_count": len(close_candidates),
            "new_fs_count": len(activation_candidates),
            "uncertain_count": uncertain_count,
            "registration_unverifiable_count": (uncertain_count if "registration" in selected_types else 0),
            "planned_queries": planned_queries,
            "successful_queries": successful_queries,
            "catalog_failed_places": catalog_failed_places,
            "query_filters": query_filters,
            "initial_elapsed": elapsed,
        },
    }

    if batch_request is None:
        set_completed_search_state(payload, failed_tasks, 'Есть непроверенные запросы')

    return payload

def retry_task_selection() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    exclusions = get_fn_access_exclusions()
    retry, excluded = [], []
    for task in LAST_SEARCH.get('failed_tasks') or []:
        (excluded if excluded_fn_denial(task, exclusions) else retry).append(task)
    return retry, excluded


async def retry_last_failed() -> dict[str, Any]:
    profile = get_load_profile()
    SEARCH_PROFILE.set(profile)
    SEARCH_CONCURRENCY_CAP.set(profile["concurrency_cap"])
    failed_tasks, excluded = retry_task_selection()
    meta: dict[str, Any] = LAST_SEARCH.get("meta") or {}

    if not meta:
        raise ValueError("Сначала выполни обычный запрос")
    if not failed_tasks:
        raise ValueError("Неудачных запросов для повторения нет")

    organisation_key = str(meta["organisation_key"])
    ya_configure_transport(meta.get('request', {}).get('ya_api_parallelism', 4))
    started = time.perf_counter()

    limits = httpx.Limits(
        max_connections=16,
        max_keepalive_connections=16,
        keepalive_expiry=45,
    )
    timeout = httpx.Timeout(connect=8, read=30, write=15, pool=10)

    store = await open_search_store(LAST_SEARCH["rows"])
    async with create_http_client(limits=limits, timeout=timeout) as client:
        token = await get_token(client)
        if hashlib.sha256(token.encode()).hexdigest() != organisation_key:
            raise ValueError('Для добора выбери тот же API-токен, с которым выполнен исходный запрос')
        rows, still_failed, succeeded = await execute_task_batch(
            client,
            token,
            organisation_key,
            failed_tasks,
            concurrency=min(10, len(failed_tasks)),
            retries=1,
            stage=f"Ручной повтор ({len(failed_tasks)} запросов)",
        )

    await finish_storage_work(store.close)
    combined_rows = rows
    combined_rows.sort(key=lambda item: str(item.get("date_sort") or ""), reverse=True)

    base = {**meta["payload_base"]}
    successful_queries = int(base["successful_queries"]) + succeeded
    base["successful_queries"] = successful_queries
    still_failed.extend(excluded)
    LAST_SEARCH["rows"] = combined_rows
    LAST_SEARCH["failed_tasks"] = still_failed

    elapsed = float(base.get("initial_elapsed", 0)) + (time.perf_counter() - started)

    payload = build_payload(
        organisation_name=str(meta["organisation_name"]),
        date_from_user=str(meta["request"]["date_from"]),
        date_to_user=str(meta["request"]["date_to"]),
        used_cache=bool(base["used_cache"]),
        cache_age_minutes=base["cache_age_minutes"],
        kkm_count=base["kkm_count"],
        matched_kkm_count=base["matched_kkm_count"],
        active_count=int(base["active_count"]),
        close_candidate_count=int(base["close_candidate_count"]),
        new_fs_count=int(base["new_fs_count"]),
        uncertain_count=int(base["uncertain_count"]),
        registration_unverifiable_count=int(base.get("registration_unverifiable_count", 0)),
        rows=combined_rows,
        planned_queries=int(base["planned_queries"]),
        successful_queries=successful_queries,
        failed_tasks=still_failed,
        catalog_failed_places=base["catalog_failed_places"],
        elapsed_seconds=elapsed,
        query_filters=base["query_filters"],
    )

    payload.update({key: base[key] for key in ('catalog_identity', 'fn_count', 'matched_fn_count') if key in base})
    transport = ya_transport_stats()
    old_transport = base.get('api_transport') or {}
    for key in ('http_calls', 'busy_responses', 'rate_limit_responses'):
        transport[key] = transport.get(key, 0) + old_transport.get(key, 0)
    transport['peak_parallelism'] = max(transport.get('peak_parallelism', 0), old_transport.get('peak_parallelism', 0))
    payload['api_transport'] = base['api_transport'] = transport
    if (LAST_RESPONSE or {}).get("batch"):
        payload["batch"] = LAST_RESPONSE["batch"]
    LAST_SEARCH['meta'] = {**meta, 'payload_base': base}
    set_completed_search_state(payload, still_failed, 'Часть запросов всё ещё не выполнена')

    return payload


@app.get("/api/health")
async def health() -> dict[str, Any]:
    return {"ok": True, "app": APP_NAME, "version": VERSION, "instance_id": APP_INSTANCE_ID}


@app.get("/static/{relative_path:path}")
async def static_resource(relative_path: str) -> Response:
    part = Path(relative_path)
    allowed = relative_path in {"docs/csv_filter_guide.pdf", "docs/csv_filter_template.csv", "fonts/NotoSans-Variable.ttf", "fonts/OFL.txt"} or (
        len(part.parts) == 2 and part.parts[0] == "icons" and part.suffix.lower() in {".svg", ".png", ".ico"}
    )
    candidate = (RESOURCE_DIR / part).resolve()
    if not allowed or not candidate.is_relative_to(RESOURCE_DIR.resolve()) or not candidate.is_file():
        raise HTTPException(status_code=404, detail="Файл не найден")
    media = "font/ttf" if part.suffix.lower() == ".ttf" else None
    return FileResponse(candidate, media_type=media, headers={"X-Content-Type-Options": "nosniff"})


@app.get("/favicon.ico")
async def favicon() -> Response:
    executable_dir = Path(sys.executable if getattr(sys, "frozen", False) else __file__).resolve().parent
    custom = executable_dir / "ofd-ya-fiscal-docs.ico"
    path = custom if custom.is_file() else RESOURCE_DIR / "icons/favicon.ico"
    return FileResponse(path, media_type="image/x-icon")


UPDATE_CACHE_FILE = APP_DATA_DIR / "update_check.json"
UPDATE_INTERVAL = 6 * 60 * 60
UPDATE_TASK: asyncio.Task[Any] | None = None
try:
    with UPDATE_CACHE_FILE.open(encoding="utf-8") as stream:
        UPDATE_CACHE = json.load(stream)
    if not isinstance(UPDATE_CACHE, dict):
        UPDATE_CACHE = {}
except (OSError, ValueError):
    UPDATE_CACHE = {}


def semantic_version(value: str):
    match = re.fullmatch(r"v?(0|[1-9]\d*)\.(0|[1-9]\d*)(?:\.(0|[1-9]\d*))?(M)?(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?", value.strip())
    if not match:
        return None
    # M is the user's modified release, newer than its numeric base version.
    return (int(match[1]), int(match[2]), int(match[3] or 0), int(bool(match[4]))), match[5].split(".") if match[5] else []


def version_is_newer(remote: str, current: str = VERSION) -> bool:
    left, right = semantic_version(remote), semantic_version(current)
    if left is None or right is None:
        return False
    if left[0] != right[0]:
        return left[0] > right[0]
    a, b = left[1], right[1]
    if not a or not b:
        return bool(b) and not a
    for x, y in zip(a, b):
        if x == y:
            continue
        if x.isdigit() and y.isdigit():
            return int(x) > int(y)
        if x.isdigit() != y.isdigit():
            return not x.isdigit()
        return x > y
    return len(a) > len(b)


async def refresh_update_cache() -> None:
    global UPDATE_CACHE
    if not RELEASE_REPOSITORY:
        return
    updated = dict(UPDATE_CACHE)
    updated["attempt_at"] = time.time()
    try:
        async with TrackedAsyncClient(timeout=6, verify=certifi.where()) as client:
            async with client.stream("GET", f"https://api.github.com/repos/{RELEASE_REPOSITORY}/releases/latest", headers={"Accept": "application/vnd.github+json", "User-Agent": "YaOFD-Fiscal-Docs/" + VERSION}) as response:
                response.raise_for_status()
                body = bytearray()
                async for chunk in response.aiter_bytes(16384):
                    if len(body) + len(chunk) > 2 * 1024 * 1024:
                        raise ValueError("Слишком большой ответ проверки версии")
                    body.extend(chunk)
        release = json.loads(body)
        if not isinstance(release, dict):
            raise ValueError("Некорректный ответ GitHub")
        tag = str(release.get("tag_name") or "")
        if not release.get("draft") and not release.get("prerelease") and semantic_version(tag):
            updated.update(latest_version=tag, checked_at=time.time())
    except (httpx.HTTPError, ValueError, TypeError):
        # A network failure never becomes a red error badge or an alert.
        pass
    UPDATE_CACHE = updated
    def save() -> None:
        try:
            temporary = UPDATE_CACHE_FILE.with_suffix(".tmp")
            with temporary.open("w", encoding="utf-8") as stream:
                json.dump(updated, stream, ensure_ascii=False)
            temporary.replace(UPDATE_CACHE_FILE)
        except OSError:
            pass
    await asyncio.to_thread(save)


@app.get("/api/update-check")
async def update_check() -> dict[str, Any]:
    global UPDATE_TASK
    if not RELEASE_REPOSITORY:
        return {"latest_version": "", "available": False, "checking": False, "configured": False}
    if (UPDATE_TASK is None or UPDATE_TASK.done()) and time.time() - float(UPDATE_CACHE.get("attempt_at") or 0) >= UPDATE_INTERVAL:
        UPDATE_TASK = asyncio.create_task(refresh_update_cache(), name="github-release-check")
    tag = str(UPDATE_CACHE.get("latest_version") or "")
    return {"latest_version": tag, "available": version_is_newer(tag), "checking": UPDATE_TASK is not None and not UPDATE_TASK.done()}


LOCAL_PAGE_LOCK = asyncio.Semaphore(1)


@app.post("/api/result-page")
async def result_page(filters: LocalFilterRequest, request: Request) -> dict[str, Any]:
    # Repeated typing must not leave multiple full scans running in parallel.
    async with LOCAL_PAGE_LOCK:
        if await request.is_disconnected():
            raise HTTPException(status_code=499, detail="Запрос страницы отменён")
        cancelled = threading.Event()
        task = asyncio.create_task(asyncio.to_thread(query_local_page, filters, cancelled))
        try:
            while not task.done():
                await asyncio.wait({task}, timeout=0.25)
                if await request.is_disconnected():
                    cancelled.set()
            return await task
        except sqlite3.OperationalError as error:
            if cancelled.is_set():
                raise HTTPException(status_code=499, detail="Запрос страницы отменён") from error
            raise
        finally:
            cancelled.set()


QUICK_REPORT_TYPES = ('registration', 'reregistration', 'close')
QUICK_DOCUMENT_CONDITIONS = {'fd', 'fpd', 'shift'}

# Tags 1101, 1205 and 1290, FNS order ЕД-7-20/662@, tables 17, 55 and 103.
QUICK_REASON_CODES = {1: 'Замена ФН', 2: 'Смена ОФД', 3: 'Изменение реквизитов',
                      4: 'Изменение настроек ККТ'}
QUICK_REASON_BITS = {
    0: 'Замена ФН', 1: 'Смена ОФД', 2: 'Изменение наименования пользователя',
    3: 'Изменение адреса или места расчётов', 4: 'Переход из автономного режима',
    5: 'Переход в автономный режим', 6: 'Изменение версии модели ККТ',
    7: 'Изменение систем налогообложения', 8: 'Изменение номера автомата',
    9: 'Отключение автоматического режима', 10: 'Включение автоматического режима',
    11: 'Включение формирования БСО', 12: 'Отключение формирования БСО',
    13: 'Отключение режима расчётов в интернете', 14: 'Включение режима расчётов в интернете',
    15: 'Отключение режима платёжного агента', 16: 'Включение режима платёжного агента',
    17: 'Отключение режима азартных игр', 18: 'Включение режима азартных игр',
    19: 'Включение режима лотереи', 20: 'Отключение режима лотереи',
    21: 'Изменение версии ФФД', 31: 'Иная причина по отчёту',
}
QUICK_USAGE_BITS = {
    1: 'Принтер в автомате', 2: 'Только БСО', 5: 'Расчёты только в интернете',
    6: 'Подакцизные товары', 8: 'Маркированные товары', 9: 'Расчёты за услуги',
    10: 'Азартные игры', 11: 'Лотереи', 12: 'Ломбардная деятельность', 13: 'Страховая деятельность',
    14: 'Торговый автомат', 15: 'Общественное питание', 16: 'Оптовая торговля с организациями и ИП',
}
QUICK_TAX_BITS = {
    0: 'ОСН', 1: 'УСН «Доходы»', 2: 'УСН «Доходы минус расходы»',
    3: 'ЕНВД', 4: 'ЕСХН', 5: 'ПСН',
}
# Series are suggestions, not the result of checking an individual drive with FNS.
QUICK_FN_SERIES = {
    '73844408': 'ФН-1.2 исполнение Ав15-4', '73844409': 'ФН-1.2 исполнение Ав15-4',
    '73804407': 'ФН-1.2 исполнение Ин15-4', '73804409': 'ФН-1.2 исполнение Ин15-4',
    '73854408': 'ФН-1.2 исполнение Ав36-4', '73814407': 'ФН-1.2 исполнение Ин36-4',
    '73814408': 'ФН-1.2 исполнение Ин36-4', '73864408': 'ФН-1.2 исполнение Пр15-4',
    '73824409': 'ФН-1.2 исполнение Эв15-4',
}


def quick_native_value(native: dict[str, Any], *keys: str) -> Any:
    return next((native[key] for key in keys if native.get(key) not in (None, '')), None)


def quick_native_int(value: Any) -> int | None:
    if type(value) is int and 0 <= value < 2 ** 32:
        return value
    if isinstance(value, str) and re.fullmatch(r'[0-9]{1,10}', value):
        return quick_native_int(int(value))
    return None


def quick_mask_labels(mask: int, labels: dict[int, str]) -> list[str]:
    return [labels.get(bit, f'Бит {bit}') for bit in range(32) if mask & (1 << bit)]


def quick_report_data(row: dict[str, Any], fiscal: dict[str, Any], rid: int) -> dict[str, Any]:
    def field(*keys: str) -> str:
        value = quick_native_value(fiscal, *keys)
        return str(value).strip() if type(value) in (str, int) else ''

    fn = field('fiscalDriveNumber', '1041') or str(row.get('fs_number') or '')
    rnm = ''.join(str(row.get('kkm_reg_id') or '').split())
    ffd = field('fiscalDocumentFormatVer', '1209')
    model = field('fiscalDriveModel', 'fiscalDriveModelName', 'fnModel', 'fnModelName')
    if model and not re.search(r'[А-Яа-яA-Za-z]', model):
        model = ''
    match = re.search(r'«([^«»]*ФН[^«»]*)»', model)
    if match:
        model = match.group(1)
    model_source = 'В отчёте' if model else ''
    if not model and re.fullmatch(r'[0-9]{16}', fn):
        model = QUICK_FN_SERIES.get(fn[:8], '')
        if model:
            model_source = 'Подсказка по серии. Сверьте с паспортом ФН.'

    mask = quick_native_int(quick_native_value(fiscal, 'correctionKktReasonCode', '1205'))
    legacy = quick_native_value(fiscal, 'correctionReasonCode', '1101')
    codes = legacy if isinstance(legacy, list) else [legacy]
    reasons = quick_mask_labels(mask, QUICK_REASON_BITS) if mask else list(dict.fromkeys(
        QUICK_REASON_CODES[code] for value in codes if (code := quick_native_int(value)) in QUICK_REASON_CODES
    ))
    usage = quick_native_int(quick_native_value(fiscal, 'usageConditionSigns', '1290'))
    taxation = quick_native_int(quick_native_value(fiscal, 'taxationType', '1062'))
    flags = {}
    if usage is not None:
        flags.update({label: bool(usage & (1 << bit)) for bit, label in QUICK_USAGE_BITS.items()})
        flags.update({label: True for label in quick_mask_labels(usage, QUICK_USAGE_BITS) if label not in flags})
    for key, tag, label in (
        ('autoMode', '1001', 'Автоматический режим'), ('offlineMode', '1002', 'Автономный режим'),
        ('encryptionSign', '1056', 'Шифрование'), ('internetSign', '1108', 'Расчёты только в интернете'),
        ('serviceSign', '1109', 'Расчёты за услуги'), ('bsoSign', '1110', 'Только БСО'),
        ('lotterySign', '1126', 'Лотереи'), ('gamblingSign', '1193', 'Азартные игры'),
        ('excisableSign', '1207', 'Подакцизные товары'), ('printInMachineSign', '1221', 'Принтер в автомате'),
        ('paymentAgentSign', '1057', 'Платёжный агент'),
    ):
        value = quick_native_value(fiscal, key, tag)
        if value in (0, 1, '0', '1'):
            flags[label] = value in (1, '1')
    day, _, clock = str(row.get('date') or '').partition(' ')
    return {
        'rid': rid, 'kind': row['document_key'], 'sort': str(row.get('date_sort') or ''),
        'date': day, 'time': clock[:5],
        'fd': field('fiscalDocumentNumber', '1040') or str(row.get('fd') or ''),
        'fpd': field('fiscalSign', '1077') or str(row.get('fpd') or ''),
        'fn': fn, 'model': model, 'model_source': model_source,
        'rnm': rnm,
        'serial': str(row.get('kkm_factory_number') or ''),
        'kkt_model': field('kktModelName', 'kktModel'),
        'name': str(row.get('kkm_internal_name') or ''),
        'inn': field('userInn', '1018'), 'user': field('user', '1048'),
        'address': field('retailPlaceAddress', 'retailAddress', '1009'),
        'place': field('retailPlace', '1187'), 'ofd': field('ofdName', '1046'),
        'ofd_inn': field('ofdInn', '1017'), 'machine': field('machineNumber', '1036'),
        'ffd': {'1': '1.0', '2': '1.05', '3': '1.1', '4': '1.2'}.get(ffd, ffd),
        'kkt_version': field('kktVersion', '1188'),
        'taxation': ', '.join(quick_mask_labels(taxation, QUICK_TAX_BITS)) if taxation else '',
        'flags': flags, 'reasons': reasons,
    }


def quick_registration_operations(reports: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_kkt: dict[tuple, list[dict[str, Any]]] = {}
    for report in reports:
        # RНМ is the shared fiscal identifier. A serial on its own may collide
        # across models, so do not pair unrelated documents on it.
        rnm = report['rnm']
        identity = ('rnm', rnm) if re.fullmatch(r'[0-9]{16}', rnm) and rnm != '0' * 16 else ('unlinked', report['rid'])
        by_kkt.setdefault(identity, []).append(report)

    operations = []
    for group in by_kkt.values():
        previous = None
        pending_close = []
        paired = set()
        for report in sorted(group, key=lambda item: (item['sort'], item['kind'] != 'close', item['rid'])):
            kind = report['kind']
            if kind == 'close':
                pending_close.append(report)
                continue
            reasons = list(report['reasons'])
            notes = []
            closure = None
            # Only consider closures since the preceding registration report on this KKT.
            candidates = [close for close in pending_close
                if report['fn'] and close['fn'] and close['fn'] != report['fn']
                and close['sort'] and report['sort'] and close['sort'] <= report['sort']
                and (not previous or not previous['fn']
                     or close['fn'] == previous['fn'] != report['fn'])
                and all(not close[key] or not report[key] or close[key] == report[key]
                        for key in ('inn', 'serial'))]
            if kind == 'registration':
                title = 'Регистрация ККТ'
                if report['fd'] == '1' and len(candidates) == 1:
                    candidate = candidates[0]
                    try:
                        gap = datetime.fromisoformat(report['sort']) - datetime.fromisoformat(candidate['sort'])
                    except (ValueError, TypeError):
                        gap = None
                    if gap is not None and timedelta(0) < gap <= timedelta(days=1):
                        closure = candidate
                        paired.add(closure['rid'])
                        title = 'Возможная замена ФН'
                        notes.append('ККТ передала отчёт о регистрации как первый ФД на новом ФН. Проверьте вид операции в ФНС.')
            else:
                previous_fn_changed = bool(previous and previous['fn'] and report['fn']
                                           and previous['fn'] != report['fn'])
                explicit_replacement = 'Замена ФН' in reasons
                inferred_replacement = not reasons and report['fd'] == '1' and (
                    len(candidates) == 1 or previous_fn_changed)
                if explicit_replacement or inferred_replacement:
                    title = 'Замена ФН' if explicit_replacement else 'Возможная замена ФН'
                    if inferred_replacement:
                        notes.append('Проверьте причину по отчёту ККТ. Это первый ФД на другом накопителе.')
                    if len(candidates) == 1:
                        closure = candidates[0]
                        paired.add(closure['rid'])
                    elif candidates:
                        notes.append('Найдено несколько отчётов о закрытии ФН. Сверьте нужный отчёт вручную.')
                    else:
                        notes.append('В выборке нет отчёта о закрытии прежнего ФН. Отметку о неисправности в ФНС проверьте отдельно.')
                else:
                    changed = []
                    if previous and previous['fn'] == report['fn'] and report['sort'] > previous['sort']:
                        for key, label in (('address', 'Изменился адрес расчётов'), ('place', 'Изменилось место расчётов')):
                            old, new = previous[key], report[key]
                            if old and new and ' '.join(old.casefold().split()) != ' '.join(new.casefold().split()):
                                changed.append(label)
                    if changed:
                        notes.append('Сравнение с предыдущим отчётом по этому ФН. ' + '. '.join(changed) + '.')
                    title = reasons[0] if reasons else ('Возможная смена адреса или места' if changed else 'Уточнить причину перерегистрации')
                    if not reasons and not changed:
                        notes.append('Причину нельзя определить по этой выборке. Сверьте адрес, место расчётов и признаки применения ККТ с карточкой в ФНС.')
            operations.append({'report': report, 'close': closure, 'title': title,
                               'reasons': reasons, 'notes': notes})
            previous = report
            pending_close.clear()
        for report in group:
            if report['kind'] == 'close' and report['rid'] not in paired:
                operations.append({
                    'report': report, 'close': None, 'title': 'Закрытие ФН',
                    'reasons': [], 'notes': ['Есть отчёт о закрытии ФН. Проверьте, есть ли отдельный отчёт об изменении параметров регистрации. По одному закрытию нельзя определить действие в ФНС.'],
                })
    return sorted(operations, key=lambda item: (item['report']['sort'], item['report']['rid']), reverse=True)


@lru_cache(maxsize=1)
def quick_operations_for_store(store_id: str) -> list[dict[str, Any]]:
    rows = DiskRows(store_id)
    reports = []
    with closing(rows.connect()) as connection:
        legacy = 'raw' in {row[1] for row in connection.execute('PRAGMA table_info(documents)')}
        columns = 'compact,raw' if legacy else 'compact,raw_file,raw_offset,raw_size'
        records = connection.execute(
            f'SELECT {columns},rid FROM documents WHERE document_key IN (?,?,?)',
            QUICK_REPORT_TYPES,
        )
        for *record, rid in records:
            raw = export_raw_document(record, legacy)
            compact = json.loads(record[0])
            fiscal = ya_fiscal_document(raw)
            reports.append(quick_report_data(compact, fiscal, rid))
    return quick_registration_operations(reports)


@app.get('/api/quick-rereg')
async def quick_reregistration(
    store_id: str = Query(pattern=r'^[0-9a-f]{32}$'),
    page: int = Query(default=1, ge=1),
    term: str = Query(default='', max_length=400),
) -> dict[str, Any]:
    async with LOCAL_PAGE_LOCK:
        if not LAST_RESPONSE or LAST_RESPONSE.get('store_id') != store_id:
            raise HTTPException(404, 'Результат уже заменён. Восстановите последний поиск.')
        try:
            operations = await asyncio.to_thread(quick_operations_for_store, store_id)
        except (OSError, sqlite3.Error, ValueError) as error:
            raise HTTPException(409, 'Не удалось прочитать отчёты из сохранённой выборки.') from error
        if not LAST_RESPONSE or LAST_RESPONSE.get('store_id') != store_id:
            quick_operations_for_store.cache_clear()
            raise HTTPException(404, 'Результат уже заменён. Восстановите последний поиск.')
    found = operations
    needle = clean_text(term)
    if needle:
        found = [item for item in operations if needle in ' '.join(
            [item['title']] + [item['report'][key] for key in ('name', 'rnm', 'serial', 'fn', 'address', 'place')]
            + [item['close']['fn'] if item['close'] else '']
        ).casefold()]
    page_size = 50
    page = min(page, max(1, (len(found) + page_size - 1) // page_size))
    start = (page - 1) * page_size
    return {'operations': found[start:start + page_size], 'page': page, 'page_size': page_size,
            'total': len(found), 'total_operations': len(operations)}


@app.get("/api/document")
async def document_detail(store_id: str, row_id: int | None = None, doc: str | None = None, enrich: bool = False) -> dict[str, Any]:
    try:
        rows = DiskRows(store_id)
        if not rows.path.is_file():
            raise HTTPException(status_code=404, detail="Результат уже заменён")
        row = await asyncio.to_thread(rows.detail, rid=row_id, document_key=doc)
        if row is None:
            raise HTTPException(status_code=404, detail="Фискальный документ не найден")
        row.setdefault('full_service_data', isinstance(row.get('raw', {}).get('document', {}).get('requestmessage'), dict))
        if enrich and not isinstance(row.get('raw', {}).get('document', {}).get('requestmessage'), dict):
            try:
                raw = row['raw']
                profile = get_active_profile()
                if not profile:
                    raise ValueError('Для полного ответа выберите API-токен исходного запроса')
                token = str(profile['api_key'])
                if raw.get('responseMeta', {}).get('api_token_key') != hashlib.sha256(token.encode()).hexdigest():
                    raise ValueError('Для полного ответа выберите тот же API-токен, с которым выполнен поиск')
                async with create_http_client(limits=httpx.Limits(max_connections=1),
                        timeout=httpx.Timeout(connect=8, read=30, write=15, pool=10)) as client:
                    full = await ya_full_document(client, token, str(row['fs_number']), raw['document'], 1)
                if parse_api_datetime(ya_fiscal_document(full).get('dateTime')) != parse_api_datetime(ya_fiscal_document(raw['document']).get('dateTime')):
                    raise ValueError('Дата полного документа не совпала с сохранённым документом')
                expanded = normalize_result(full, raw.get('responseMeta', {}),
                    {'kkm': raw.get('kkm', {}), 'drive': raw.get('fiscalDrive', {}), 'fs_number': row['fs_number']})
                if expanded['document_key'] != row['document_key']:
                    raise ValueError('Тип полного документа не совпал с сохранённым документом')
                row = {**row, **expanded}
            except httpx.HTTPStatusError as error:
                row['detail_warning'] = f'Не загружен полный ответ ЯОФД: HTTP {error.response.status_code}. Показаны сохранённые реквизиты.'
            except Exception as error:
                row['detail_warning'] = 'Не загружен полный ответ ЯОФД: ' + safe_error_text(error) + '. Показаны сохранённые реквизиты.'
        # JavaScript numbers cannot exactly represent some native 16-digit fsId values.

        # Keep raw unchanged on disk/export; send exact JSON text for view/copy and
        # string representations of wide integers only for the detail display.
        def display_value(value: Any) -> Any:
            if type(value) is int and abs(value) > 9007199254740991:
                return str(value)
            if isinstance(value, dict):
                return {key: display_value(item) for key, item in value.items()}
            if isinstance(value, list):
                return [display_value(item) for item in value]
            return value
        raw = row.get('raw', {})
        return {**row, 'raw_json': json.dumps(raw, ensure_ascii=False, indent=2),
                'raw_display': display_value(raw)}
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@app.get('/api/document/original')
async def original_document_link(store_id: str, row_id: int) -> dict[str, str]:
    # Resolve through the immutable saved record, never client-supplied fiscal IDs.
    row = await document_detail(store_id, row_id=row_id)
    try:
        return {'url': await ya_original_link(row)}
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except httpx.HTTPStatusError as error:
        raise HTTPException(status_code=502, detail=f'ОФД-Я вернул HTTP {error.response.status_code}. Повторите открытие позже.') from error
    except Exception as error:
        LOGGER.warning('Оригинал ФД: %s', type(error).__name__)
        raise HTTPException(status_code=502, detail='Не удалось получить оригинал у ОФД-Я. Проверьте соединение и повторите открытие.') from error


@app.get('/original', response_class=HTMLResponse)
async def original_document_page(store_id: str, row_id: int) -> HTMLResponse:
    # Reject unsupported saved types locally, before any provider request.
    row = await document_detail(store_id, row_id=row_id)
    try:
        ya_require_receipt_original(row)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    # Immediate new-tab feedback; no popup opening after an asynchronous request.
    endpoint = '/api/document/original?' + urlencode({'store_id': store_id, 'row_id': row_id})
    page = '''<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="no-referrer"><title>Оригинал документа · ОФД-Я</title>
<link rel="icon" href="/favicon.ico"><style>
@font-face{font-family:OFD;src:url('/static/fonts/NotoSans-Variable.ttf')}
*{box-sizing:border-box}body{margin:0;background:#edf2f4;color:#2b2d42;font:15px OFD,'Segoe UI',sans-serif;line-height:1.6}
main{max-width:600px;margin:12vh auto;padding:32px;background:white;border:1px solid #d6dce4;border-radius:28px}
.brand{color:#d90429;font-weight:600}h1{font-size:24px}p{color:#596579}button{font:inherit;color:#d90429;background:white;border:1px solid #d90429;border-radius:20px;padding:9px 18px;cursor:pointer}
button:hover{background:#d90429;color:white}button:disabled{color:#596579;border-color:#8d99ae;cursor:wait}
a{color:#596579;margin-left:16px}@media(max-width:660px){main{margin:8vh 16px;padding:24px}}
</style><main><span class="brand">ОФД › Я</span><h1>Оригинал документа</h1>
<p id="status" role="status">Получаем ссылку на оригинал у ОФД-Я…</p>
<p>Сохранённая карточка доступна в предыдущей вкладке.</p><button id="retry" disabled>Получение ссылки…</button><a href="/">Основное окно</a>
<noscript>Для автоматического перехода включите JavaScript.</noscript></main><script>
const button=document.getElementById('retry'),statusNode=document.getElementById('status');
async function load(){button.disabled=true;button.textContent='Получение ссылки…';statusNode.textContent='Получаем ссылку на оригинал у ОФД-Я…';
const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),35000);
try{const response=await fetch(__ENDPOINT__,{cache:'no-store',signal:controller.signal}),data=await response.json();
if(!response.ok)throw new Error(data.detail||'Не удалось открыть оригинал');
statusNode.textContent='Открываем документ на сайте ОФД-Я…';window.location.replace(data.url);
}catch(error){statusNode.textContent=error.name==='AbortError'?'ОФД-Я не успел ответить. Повторите открытие позже.':error.message;
button.disabled=false;button.textContent='Повторить'}finally{clearTimeout(timer)}}
button.addEventListener('click',load);load();</script></html>'''
    return HTMLResponse(page.replace('__ENDPOINT__', json.dumps(endpoint)),
        headers={'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer',
                 'X-Content-Type-Options': 'nosniff'})


@app.post("/api/export.{format_name}")
async def export_result(format_name: Literal["csv", "json"], request: Request) -> StreamingResponse:
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 16 * 1024 * 1024:
            raise HTTPException(status_code=400, detail="Слишком большой набор фильтров")
        body.extend(chunk)
    try:
        filters = parse_qs(body.decode("utf-8"))["filters"][0]
        query = LocalFilterRequest.model_validate_json(filters)
        # Validate before the download headers are sent.
        with closing(local_connection(query)):
            pass
    except (ValueError, KeyError) as error:
        raise HTTPException(status_code=400, detail="Не удалось прочитать фильтры выгрузки") from error
    period = (LAST_RESPONSE or {}).get("period") or {}
    dates = [str(period.get(key) or "") for key in ("from", "to")]
    filename = "ofd_ya_" + ("_".join(dates) if all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", date) for date in dates) else "last_result") + "." + format_name
    return StreamingResponse(stream_export(query, format_name), media_type="text/csv" if format_name == "csv" else "application/json", headers={"Content-Disposition": 'attachment; filename="' + filename + '"', "X-Content-Type-Options": "nosniff"})


@app.get("/api/keys")
async def api_keys() -> dict[str, Any]:
    return list_profiles()


@app.post("/api/keys/add")
async def api_keys_add(request: ApiKeyAddRequest) -> dict[str, Any]:
    try:
        api_key = normalize_api_token(request.api_key)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error

    limits = httpx.Limits(max_connections=10, max_keepalive_connections=5)
    timeout = httpx.Timeout(connect=8, read=30, write=15, pool=10)

    # /inn both checks the opaque token and returns every delegated organisation.
    try:
        async with create_http_client(limits=limits, timeout=timeout) as client:
            organisations = await get_organisations(client, api_key)
    except (YaAuthError, ValueError) as error:
        LOGGER.warning('Проверка API-токена: %s', safe_error_text(error))
        raise HTTPException(status_code=400, detail=str(error)) from error
    except httpx.HTTPStatusError as error:
        status = error.response.status_code
        LOGGER.warning("ЯОФД отклонил API-токен: HTTP %s", status)
        if status in (400, 401, 403):
            detail = "ЯОФД не принял API-токен. Проверь, что ключ скопирован полностью и относится к API ЯОФД."
        else:
            detail = f"ЯОФД вернул HTTP {status} при проверке API-токена. Попробуй ещё раз."
        raise HTTPException(status_code=400, detail=detail) from error
    except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError) as error:
        LOGGER.warning("Сетевая ошибка проверки API-токена: %s", safe_error_text(error))
        raise HTTPException(
            status_code=400,
            detail="Не удалось подключиться к API ЯОФД. Проверь интернет и повтори попытку.",
        ) from error
    except Exception as error:
        LOGGER.error("Ошибка проверки API-токена: %s", type(error).__name__)
        raise HTTPException(
            status_code=400,
            detail="Не удалось проверить API-токен. Подробности записаны в журнал приложения.",
        ) from error

    org_name = str((organisations[0] if organisations else {}).get("organizationName") or "API-токен ЯОФД")
    profile = add_or_select_profile(api_key, org_name)
    TOKEN_CACHE.pop(str(profile["id"]), None)
    return {"profile": profile, **list_profiles()}


@app.post("/api/keys/select")
async def api_keys_select(request: ApiKeySelectRequest) -> dict[str, Any]:
    try:
        profile = select_profile(request.profile_id)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    return {"profile": profile, **list_profiles()}


@app.get("/api/keys/{profile_id}/reveal")
async def api_keys_reveal(profile_id: str) -> dict[str, str]:
    try:
        api_key = get_profile_secret(profile_id)
    except ValueError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    # Endpoint доступен только локальному UI приложения. Значение не логировать.
    return {"api_key": api_key}


@app.delete("/api/keys/{profile_id}")
async def api_keys_delete(profile_id: str) -> dict[str, Any]:
    delete_profile(profile_id)
    TOKEN_CACHE.pop(profile_id, None)
    return list_profiles()


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return HTML.replace("__SAVED_THEME__", get_runtime_settings()["theme"], 1)


class ThemeRequest(BaseModel):
    theme: Literal["light", "dark"]


@app.get("/api/theme")
def read_theme() -> dict[str, str]:
    return {"theme": get_runtime_settings()["theme"]}


@app.post("/api/theme")
def save_theme(request: ThemeRequest) -> dict[str, str]:
    settings = set_runtime_setting("theme", request.theme)
    return {"theme": settings["theme"]}


@app.get("/api/status")
async def status() -> dict[str, Any]:
    waiting = None
    if YA_ACTIVE_REQUEST:
        waiting = {key: value for key, value in YA_ACTIVE_REQUEST.items() if key != 'started'}
        waiting['elapsed'] = round(time.monotonic() - YA_ACTIVE_REQUEST['started'], 1)
    result = LAST_RESPONSE or {}
    return {**STATE, 'api_wait': waiting, 'api_transport': ya_transport_stats(),
            'store_id': result.get('store_id'), 'published_batch_id': (result.get('batch') or {}).get('id'),
            'theme': get_runtime_settings()['theme']}


class LoadSettingsRequest(BaseModel):
    profile: str | None = None
    values: dict[str, Any] | None = None
    log_limit_mb: int | None = Field(default=None, strict=True)
    model_config = {"extra": "forbid"}


def load_settings_payload() -> dict[str, Any]:
    return {"profile": get_load_profile(), "profiles": LOAD_PROFILES,
            "labels": MANUAL_SETTING_LABELS, "ranges": MANUAL_SETTING_RANGES,
            "storage_modes": STORAGE_MODE_NAMES, "log_limit_mb": get_runtime_settings()["log_limit_mb"],
            "log_limits_mb": [1, 5, 10, 25, 50]}


@app.get("/api/load-settings")
def load_settings() -> dict[str, Any]:
    return load_settings_payload()


@app.post("/api/load-settings")
def save_load_settings(request: LoadSettingsRequest) -> dict[str, Any]:
    try:
        if request.log_limit_mb is not None and request.profile is None and request.values is None:
            set_runtime_setting("log_limit_mb", request.log_limit_mb)
        elif request.profile is not None and request.values is None and request.log_limit_mb is None:
            set_runtime_setting("load_profile", request.profile)
        elif request.profile is None and request.values is not None and request.log_limit_mb is None:
            set_manual_settings(request.values)
        else:
            raise ValueError("Выбери пресет или сохрани ручные значения")
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return load_settings_payload()


class HistoryClearRequest(BaseModel):
    confirmed: bool = Field(default=False, strict=True)
    model_config = {"extra": "forbid"}


@app.get("/api/history")
def history_info() -> dict[str, Any]:
    return history_storage_info()


@app.post("/api/history/clear")
async def history_clear(request: HistoryClearRequest) -> dict[str, Any]:
    global HISTORY_CLEARING, ACTIVE_SEARCH_TASK, ACTIVE_REQUEST
    if not request.confirmed:
        raise HTTPException(status_code=400, detail="Подтверди удаление истории запросов")
    if HISTORY_CLEARING:
        raise HTTPException(status_code=409, detail="История уже очищается")
    HISTORY_CLEARING = True
    try:
        task = ACTIVE_SEARCH_TASK
        if task is not None and not task.done():
            set_state(stage="Очистка истории", message="Останавливаю активный запрос и удаляю результаты…")
            task.cancel("history_clear")
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                if not task.done():
                    raise
        async with SEARCH_LOCK:
            ACTIVE_SEARCH_TASK = None
            ACTIVE_REQUEST = None
            try:
                info = await finish_storage_work(clear_all_search_results)
            except (OSError, ValueError, sqlite3.Error) as error:
                raise HTTPException(status_code=409, detail=f"Не удалось полностью очистить историю: {error}") from error
    finally:
        HISTORY_CLEARING = False
    info["clearing"] = False
    HISTORY_LAST_INFO["clearing"] = False
    info["message"] = ("Все результаты запросов удалены, включая текущий." if not info["pending_deletions"] else
                       "Все результаты удалены из истории. Файлы открытых карточек или экспорта удалятся после их закрытия.")
    LOGGER.info("История запросов очищена полностью, включая текущий результат")
    return info


@app.get("/api/session")
async def session() -> dict[str, Any]:
    """Состояние UI, независимое от жизненного цикла вкладки браузера."""
    return {
        "status": dict(STATE),
        "request": ACTIVE_REQUEST,
        "result": (result_for_ui(LAST_RESPONSE, LAST_SEARCH.get('failed_tasks') or [])
                   if LAST_RESPONSE is not None else None),
        "load_profile": get_load_profile(),
    }


async def publish_search_result(operation, *args, keep_previous: str | None = None) -> None:
    global LAST_RESPONSE
    previous_search = LAST_SEARCH.copy()
    try:
        payload = await operation(*args)
        retry_context = LAST_SEARCH.copy()
    finally:
        LAST_SEARCH.update(previous_search)

    saved = False
    previous_store_id = (LAST_RESPONSE or {}).get("store_id")

    def persist() -> None:
        nonlocal saved
        saved = persist_search_state(payload, retry_context)

    try:
        await finish_storage_work(persist)
    finally:
        if saved:
            LAST_SEARCH.update(retry_context)
            LAST_RESPONSE = payload
    if not saved:
        raise ValueError("Не удалось сохранить результат. Предыдущий результат доступен.")
    history_id = previous_store_id if keep_previous is None else keep_previous
    await finish_storage_work(cleanup_result_stores, history_id, publish_current=True)


def batch_snapshot(batch: dict[str, Any], *, completed: int | None = None) -> dict[str, Any]:
    return {"id": batch["id"], "stages": [
        {**stage, "phase": "completed"} if stage["id"] == completed else dict(stage)
        for stage in batch["stages"]
    ]}


async def perform_batch_search(request: SearchRequest, stages: list[SearchRequest], batch: dict[str, Any]) -> None:
    # Keep one history slot for the preceding query, independent of stage count.
    preceding_store_id = (LAST_RESPONSE or {}).get('store_id') or ''
    previous = None

    for stage, stage_request in zip(batch["stages"], stages):
        if stage["phase"] == "skipped":
            continue
        stage["phase"] = "running"
        set_state(stage="Подготовка этапа", done=0, total=0, found=0, errors=0, message="")

        async def run_stage() -> dict[str, Any]:
            payload = await perform_search(stage_request, batch_request=request, previous=previous)
            return {**payload, "batch": batch_snapshot(batch, completed=stage["id"])}

        try:
            await publish_search_result(run_stage, keep_previous=preceding_store_id)
        except (Exception, asyncio.CancelledError) as error:
            saved = (LAST_RESPONSE or {}).get("batch") or {}
            if saved.get("id") == batch["id"] and saved["stages"][stage["id"] - 1]["phase"] == "completed":
                stage["phase"] = "completed"
            else:
                stage["phase"] = "cancelled" if isinstance(error, asyncio.CancelledError) else "failed"
            raise
        else:
            stage["phase"] = "completed"
            previous = LAST_SEARCH.copy()

    if previous is not None:
        set_completed_search_state(LAST_RESPONSE, previous["failed_tasks"], 'Есть непроверенные запросы')
        if any(stage["phase"] == "skipped" for stage in batch["stages"]):
            set_state(message="Запрос завершён. Некоторые этапы пропущены.")


async def finish_batch_state(batch: dict[str, Any]) -> None:
    global LAST_RESPONSE
    for stage in batch["stages"]:
        if stage["phase"] == "pending":
            stage["phase"] = "cancelled"
    saved = (LAST_RESPONSE or {}).get("batch") or {}
    if saved.get("id") != batch["id"] or saved == batch:
        return
    payload = {**LAST_RESPONSE, "batch": batch_snapshot(batch)}
    if await finish_storage_work(persist_search_state, payload, LAST_SEARCH.copy()):
        LAST_RESPONSE = payload


async def _run_search_background(request: SearchRequest, stages: list[SearchRequest] | None = None,
                                 batch: dict[str, Any] | None = None) -> None:
    global ACTIVE_SEARCH_TASK, ACTIVE_REQUEST
    try:
        async with SEARCH_LOCK:
            set_state(
                running=True,
                stage="Подготовка",
                done=0,
                total=0,
                found=0,
                errors=0,
                message="",
                cancelled=False,
                error="",
            )
            try:
                if batch is None:
                    await publish_search_result(perform_search, request)
                else:
                    await perform_batch_search(request, stages, batch)
            except asyncio.CancelledError:
                set_state(
                    stage="Остановлено",
                    message="Запрос остановлен пользователем",
                    cancelled=True,
                    error="",
                )
            except ValueError as error:
                set_state(stage="Ошибка", message=str(error), error=str(error))
            except httpx.HTTPStatusError as error:
                message = f"ЯОФД вернул HTTP {error.response.status_code}: {error.request.url.path}"
                set_state(stage="Ошибка", message=message, error=message)
                LOGGER.exception("Ошибка HTTP при поиске документов")
            except Exception as error:
                message = safe_error_text(error)
                set_state(stage="Ошибка", message=message, error=message)
                LOGGER.exception("Ошибка фонового поиска документов")
            finally:
                try:
                    await finish_storage_work(close_search_store)
                    if batch is not None:
                        await finish_batch_state(batch)
                finally:
                    STATE["running"] = False
    finally:
        ACTIVE_REQUEST = None
        ACTIVE_SEARCH_TASK = None


@app.post("/api/search")
async def search(request: SearchRequest) -> dict[str, Any]:
    global ACTIVE_SEARCH_TASK, ACTIVE_REQUEST
    if HISTORY_CLEARING:
        raise HTTPException(status_code=409, detail="Дождись завершения очистки истории")
    if ACTIVE_SEARCH_TASK is not None and not ACTIVE_SEARCH_TASK.done():
        raise HTTPException(status_code=409, detail="Поиск уже выполняется")
    if SEARCH_LOCK.locked():
        raise HTTPException(status_code=409, detail="Поиск уже выполняется")

    try:
        stages = split_search_request(request)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    batch = None
    if len(stages) > 1:
        batch = {"id": uuid.uuid4().hex, "stages": [
            {"id": number, "from": stage.date_from, "to": stage.date_to, "phase": "pending"}
            for number, stage in enumerate(stages, start=1)
        ]}
    ACTIVE_REQUEST = request.model_dump()
    set_state(
        running=True,
        stage="Запуск",
        done=0,
        total=0,
        found=0,
        errors=0,
        message="",
        cancelled=False,
        error="",
        batch=batch,
    )
    ACTIVE_SEARCH_TASK = asyncio.create_task(
        _run_search_background(request, stages, batch),
        name="ofd-search",
    )
    return {"started": True, "message": "Запрос запущен", "batch": batch}


@app.post("/api/search/{batch_id}/skip/{stage_id}")
async def skip_search_stage(batch_id: str, stage_id: int) -> dict[str, Any]:
    batch = STATE.get("batch")
    if not STATE["running"] or STATE.get("cancelled") or not batch or batch["id"] != batch_id:
        raise HTTPException(status_code=409, detail="Этот запрос уже завершён или остановлен")
    if not 1 <= stage_id <= len(batch["stages"]):
        raise HTTPException(status_code=404, detail="Этап не найден")
    stage = batch["stages"][stage_id - 1]
    if stage["phase"] not in ("pending", "skipped"):
        raise HTTPException(status_code=409, detail="Можно пропустить только этап, который ещё не начался")
    stage["phase"] = "skipped"
    return batch


@app.post('/api/quick-rereg/search')
async def quick_reregistration_search(request: SearchRequest) -> dict[str, Any]:
    return await search(request.model_copy(update={
        'document_types': list(QUICK_REPORT_TYPES), 'irkkt_statuses': [],
        'shift_num': '', 'load_fns_data': False,
        'query_conditions': [c for c in request.query_conditions if c.type not in QUICK_DOCUMENT_CONDITIONS],
    }))


@app.post("/api/stop-search")
async def stop_search() -> dict[str, Any]:
    task = ACTIVE_SEARCH_TASK
    if task is None or task.done():
        return {"stopping": False, "message": "Активного запроса нет"}
    if not STATE.get("cancelled"):
        set_state(stage="Остановка", message="Останавливаю запрос…", cancelled=True)
        task.cancel("user_stop")
    return {"stopping": True, "message": "Остановка запроса запрошена"}


async def _run_retry_background() -> None:
    global ACTIVE_SEARCH_TASK, ACTIVE_REQUEST
    try:
        async with SEARCH_LOCK:
            set_state(
                running=True,
                stage="Повтор",
                done=0,
                total=0,
                found=0,
                errors=0,
                message="",
                cancelled=False,
                error="",
            )
            try:
                await publish_search_result(retry_last_failed)
            except asyncio.CancelledError:
                set_state(
                    stage="Остановлено",
                    message="Повторный запрос остановлен пользователем",
                    cancelled=True,
                    error="",
                )
            except ValueError as error:
                set_state(stage="Ошибка", message=str(error), error=str(error))
            except Exception as error:
                message = safe_error_text(error)
                set_state(stage="Ошибка", message=message, error=message)
                LOGGER.exception("Ошибка фонового повтора запросов")
            finally:
                try:
                    await finish_storage_work(close_search_store)
                finally:
                    STATE["running"] = False
    finally:
        ACTIVE_REQUEST = None
        ACTIVE_SEARCH_TASK = None


@app.post("/api/retry-failed")
async def retry_failed() -> dict[str, Any]:
    global ACTIVE_SEARCH_TASK, ACTIVE_REQUEST
    if HISTORY_CLEARING:
        raise HTTPException(status_code=409, detail="Дождись завершения очистки истории")
    if ACTIVE_SEARCH_TASK is not None and not ACTIVE_SEARCH_TASK.done():
        raise HTTPException(status_code=409, detail="Другой запрос уже выполняется")
    if SEARCH_LOCK.locked():
        raise HTTPException(status_code=409, detail="Другой запрос уже выполняется")
    if not (LAST_SEARCH.get("meta") or {}):
        raise HTTPException(status_code=400, detail="Сначала выполни обычный запрос")
    failed_tasks, _ = retry_task_selection()
    if not failed_tasks:
        raise HTTPException(status_code=400, detail="Неудачных запросов для повторения нет")

    ACTIVE_REQUEST = dict((LAST_SEARCH.get("meta") or {}).get("request") or {})
    set_state(
        running=True,
        stage="Повтор",
        done=0,
        total=0,
        found=0,
        errors=0,
        message="",
        cancelled=False,
        error="",
        batch=None,
    )
    ACTIVE_SEARCH_TASK = asyncio.create_task(
        _run_retry_background(),
        name="ofd-retry",
    )
    return {"started": True, "message": "Повтор запущен"}


HTML = r"""
<!doctype html>
<html lang="ru" data-theme="__SAVED_THEME__">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="description" content="Поиск, просмотр и выгрузка фискальных документов через API ОФД-Я.">
<title>ofd-ya-fiscal-docs · ОФД-Я · __APP_VERSION__</title>
<link rel="icon" href="/favicon.ico">
<style>
/* Hallmark · ОФД-Я · app screen · palette and interaction polish */
#loadManualFields{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(235px,100%),1fr));gap:16px;margin-top:18px}
#loadSettingsModal .field label{display:block;margin-bottom:8px}
#loadSettingsModal input{width:100%;box-sizing:border-box}
.load-preset-controls{display:grid;gap:18px;margin-bottom:14px}
.load-preset-controls>.btn{justify-self:start}
.settings-button{display:inline-flex;align-items:center;gap:8px}
.settings-section{padding:10px 0 22px}.settings-section+.settings-section{padding-top:22px;border-top:1px solid var(--surface-2)}
.settings-section h3{margin:0 0 14px;color:var(--blue-deep)}.settings-section h4{margin:20px 0 0}


@font-face{font-family:'Noto Sans OFD';src:url('/static/fonts/NotoSans-Variable.ttf') format('truetype');font-weight:100 900;font-style:normal;font-display:swap}
:root{
  color-scheme:light;
  --brand-red:#b91b2b;
  --brand-dark-red:#86162d;
  --brand-red-secondary:var(--brand-red);
  --brand-cream:#eef3fb;
  --brand-navy:#19243a;
  --brand-sky:#566d91;
  --font-ui:'Noto Sans OFD','Segoe UI',Arial,sans-serif;
  --font-heading:var(--font-ui);
  --font-mono:Consolas,'Courier New',monospace;
  --bg:#edf1f7;
  --bg-soft:#f7f9fd;
  --panel:var(--bg-soft);
  --card:#ffffff;
  --surface:#f0f4fa;
  --surface-2:#e3eaf5;
  --surface-3:#d3deef;
  --text:var(--brand-navy);
  --muted:#4e5e75;
  --blue-deep:var(--brand-navy);
  --blue:#274c9b;
  --border:#c1cde0;
  --control-border:#879ab8;
  --blue-2:var(--brand-sky);
  --blue-soft:#aabbd6;
  --blue-pale:#e5edfc;
  --green:#206849;
  --green-soft:#e9f7f0;
  --amber:#7f530b;
  --amber-soft:#fff4db;
  --red:var(--brand-red);
  --red-soft:#fff0f2;
  --red-hover:#ffe2e7;
  --shadow:0 2px 6px rgba(25,36,58,.06);
  --shadow-soft:0 1px 2px rgba(25,36,58,.08);
  --overlay:rgba(25,36,58,.40);
  --shadow-tooltip:0 8px 20px rgba(25,36,58,.22);
  --code-text:#e5edfc;
  --code-bg:#19243a;
  --on-brand:#ffffff;
  --radius-xl:18px;
  --radius-lg:14px;
  --radius-md:10px;
  --radius-sm:8px;
}
:root[data-theme=dark]{
  color-scheme:dark;
  --brand-red:#b91b2b;
  --brand-dark-red:#9e1d36;
  --brand-red-secondary:#ff9ba5;
  --brand-cream:#24334c;
  --brand-navy:#e8eef9;
  --brand-sky:#aebfda;
  --bg:#111824;
  --bg-soft:#171f2d;
  --card:#1c2636;
  --surface:#232e40;
  --surface-2:#2b384d;
  --surface-3:#364661;
  --muted:#b3c1d6;
  --blue:#a6c4ff;
  --border:#394960;
  --control-border:#6c829f;
  --blue-soft:#7085a8;
  --blue-pale:#2a3d60;
  --green:#9fdfbf;
  --green-soft:#1d382e;
  --amber:#f9d087;
  --amber-soft:#44351f;
  --red:#ff9ba5;
  --red-soft:#482630;
  --red-hover:#60303c;
  --shadow:0 2px 6px rgba(0,0,0,.24);
  --shadow-soft:0 1px 2px rgba(0,0,0,.30);
  --overlay:rgba(5,9,16,.72);
  --shadow-tooltip:0 8px 20px rgba(0,0,0,.38);
  --code-bg:#101827;
}
.theme-changing :where(body, body *, body *::before, body *::after){
  transition:background-color .24s ease,color .24s ease,border-color .24s ease,box-shadow .24s ease;
}
#themeToggle{min-width:48px;height:38px;display:inline-grid;place-items:center;padding:0;box-shadow:none}
#themeToggle svg{width:18px;height:18px}
#themeToggle .theme-sun,[data-theme=dark] #themeToggle .theme-moon{display:none}
[data-theme=dark] #themeToggle .theme-sun{display:block}
:root[data-theme=dark] .key-help a{color:var(--red)}
:root[data-theme=dark] .token-add{color:var(--red)}
*{box-sizing:border-box}
html,body{min-height:100%;overflow-x:clip}
body{
  margin:0;
  font-family:var(--font-ui);
  background:var(--bg);
  color:var(--text);
  font-size:14px;
  line-height:1.35;
}
.topbar{
  height:62px;
  background:var(--card);
  display:flex;
  align-items:center;
  padding:0 26px;
  gap:18px;
  position:sticky;
  top:0;
  z-index:30;
  box-shadow:var(--shadow-soft);
}
.brand{font-size:18px;font-weight:600;letter-spacing:.2px}
.brand span{color:var(--blue)}
.page{padding:20px;max-width:1920px;margin:auto}
.panel,.results,.stat,.statusbar,.completeness,.modal-box{
  background:var(--card);
  border-radius:var(--radius-xl);
  box-shadow:var(--shadow);
}
.panel{
  margin-bottom:16px;
  overflow:visible;
  border:1px solid var(--border);
}
.results,.statusbar,.completeness,.modal-box{border-radius:var(--radius-xl)}
#resultPanel{background:var(--bg-soft)}
.panel-main{
  display:grid;
  grid-template-columns:240px 180px minmax(180px,1fr) 72px 180px;
  gap:12px 16px;
  align-items:end;
  padding:16px 20px 18px;
}
.panel-main>.panel-name{grid-column:1;grid-row:1}
.panel-main>.field:nth-child(2){grid-column:2;grid-row:1}
.panel-main>.field:nth-child(3){grid-column:3;grid-row:1;max-width:180px}
.panel-main>.token-field{grid-column:1/4;grid-row:2}
.panel-main>.action-field:not(.main-action){grid-column:4;grid-row:2}
.panel-main>.main-action{grid-column:5;grid-row:2}
.panel-name{
  display:flex;
  flex-direction:column;
  justify-content:center;
  align-self:center;
  gap:4px;
  min-height:42px;
  padding:0 6px 0 2px;
}
.panel-name b{display:block;font-size:19px;line-height:1.15}
.panel-name small{display:none}
.field{display:flex;flex-direction:column;justify-content:flex-start;gap:7px;min-width:0;position:relative}
.field label,.label-row label{display:block;color:var(--muted);font-size:12px;margin:0 0 0 6px;font-weight:600;line-height:1.2;min-height:22px;display:flex;align-items:flex-end}
.label-row{display:flex;align-items:flex-end;gap:8px;min-height:22px;padding-right:4px}
.action-field label{visibility:hidden}
.action-field .btn{width:100%}
.input,.select,.tokenbox,.btn,.detail,.stat,.type-pill,.failure-row,.page-size select{
  border:0;
  outline:none;
  border-radius:var(--radius-md);
  box-shadow:var(--shadow-soft);
}
.input,.select{
  width:100%;
  height:50px;
  background:var(--surface);
  color:var(--text);
  padding:0 16px;
  font:inherit;
}
.select{
  appearance:none;
  -webkit-appearance:none;
  -moz-appearance:none;
  padding-right:48px;
  background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='14' height='14' viewBox='0 0 14 14'%3E%3Cpath d='M3.5 5.25 7 8.75l3.5-3.5' fill='none' stroke='%236b8397' stroke-width='1.8' stroke-linecap='round' stroke-linejoin='round'/%3E%3C/svg%3E");
  background-repeat:no-repeat;
  background-position:right 16px center;
  background-size:14px 14px;
}
.input::placeholder{color:var(--muted)}
.input,.select,.tokenbox{border:1px solid var(--control-border);box-shadow:none}
.input:focus,.select:focus,.tokenbox:focus-within{
  background-color:var(--card);
}
.date-row{display:grid;grid-template-columns:1fr 104px;gap:8px}
.btn{
  height:50px;
  background:var(--surface);
  color:var(--blue-deep);
  padding:0 18px;
  cursor:pointer;
  font-weight:600;
  white-space:nowrap;
  transition:transform .12s ease,filter .12s ease,background .12s ease;
}
.btn:hover{filter:brightness(.985);transform:translateY(-1px)}
.btn:not(.primary):not(.warn):not(.stop-search):hover{background:var(--surface-2)}
.btn:active{transform:translateY(0)}
.btn.primary{background:var(--brand-red);color:var(--on-brand);border:1px solid var(--brand-red);box-shadow:none}
.btn.warn{background:var(--amber-soft);color:var(--amber)}
.btn.stop-search{background:var(--red-soft);color:var(--red);min-width:88px;box-shadow:none}
.btn.stop-search:hover{background:var(--red-hover)}
.btn.icon{width:72px;padding:0;font-size:20px;background:var(--surface-2);color:var(--blue-deep)}
.btn.mini{height:36px;padding:0 14px;font-size:12px;font-weight:600;background:var(--surface-2)}
.btn:disabled{opacity:.58;cursor:not-allowed;transform:none}
.btn.primary:disabled{background:var(--surface);border-color:var(--border);color:var(--muted)}
.gear.open{background:var(--blue-pale);color:var(--blue);box-shadow:inset 0 0 0 1px var(--blue)}
.tokenbox{
  min-height:50px;
  background:var(--surface);
  display:flex;
  align-items:center;
  gap:8px;
  padding:7px 9px 7px 12px;
  border-radius:var(--radius-md);
}
.token-list{display:flex;gap:7px;flex-wrap:wrap;max-width:56%}
.token{
  display:inline-flex;
  align-items:center;
  gap:7px;
  background:var(--blue-pale);
  color:var(--blue-deep);
  border-radius:999px;
  padding:6px 7px 6px 12px;
  font-size:12px;
  max-width:220px;
  box-shadow:var(--shadow-soft);
}
.token span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.token button{
  border:0;
  background:var(--surface-3);
  color:var(--blue-deep);
  width:22px;
  height:22px;
  border-radius:999px;
  padding:0;
  cursor:pointer;
  font-size:14px;
}
.token-input{
  border:0;
  outline:0;
  min-width:0;
  width:100%;
  height:100%;
  min-height:30px;
  font:inherit;
  background:transparent;
  color:var(--text);
}
.token-entry{display:grid;grid-template-columns:minmax(0,1fr);align-items:center;flex:1;min-width:0}
.token-entry>.token-input,.token-entry>.token-hint{grid-area:1/1}
.token-entry>.token-input::placeholder{color:transparent}
.token-hint{padding:5px 2px;color:var(--muted);font-size:14px;line-height:1.45;white-space:normal;overflow-wrap:anywhere;pointer-events:none}
.token-input:not(:placeholder-shown)+.token-hint{visibility:hidden}
.token-add:hover{background:var(--brand-red);color:var(--card);border-color:var(--brand-red)}
.token-add{
  height:38px;
  min-width:38px;
  border:1px solid var(--border);
  background:var(--card);
  color:var(--brand-red);
  cursor:pointer;
  font-size:18px;
  border-radius:999px;
  box-shadow:var(--shadow-soft);
}
.inline-help{
  position:relative;
  z-index:12;
  border:2px solid var(--control-border);
  background:var(--card);
  color:var(--blue);
  width:28px;
  height:28px;
  min-width:28px;
  border-radius:999px;
  display:inline-flex;
  align-items:center;
  justify-content:center;
  font-size:14px;
  font-weight:600;
  cursor:help;
  box-shadow:0 5px 14px var(--blue-pale);
}
.inline-help:hover,.inline-help:focus-visible{background:var(--panel);border-color:var(--blue)}
.inline-help[data-tip]::after,.ui-tooltip[data-tip]::after{
  content:attr(data-tip);
  position:absolute;
  right:-2px;
  top:calc(100% + 10px);
  width:min(360px,42vw);
  background:var(--brand-navy);
  color:var(--card);
  padding:12px 14px;
  border-radius:18px;
  font-size:13px;
  line-height:1.4;
  font-weight:600;
  text-align:left;
  box-shadow:var(--shadow-tooltip);
  opacity:0;
  transform:translateY(6px);
  transition:opacity .08s ease, transform .08s ease;
  pointer-events:none;
  white-space:normal;
  z-index:9999;
}
.inline-help[data-tip]:hover::after,.inline-help[data-tip]:focus-visible::after,.ui-tooltip[data-tip]:hover::after,.ui-tooltip[data-tip]:focus-visible::after{
  opacity:1;
  transform:translateY(0);
}
.inline-help.inside{margin-right:2px;flex:0 0 auto}
.control-with-help{position:relative}
.control-with-help .select{padding-right:86px}
.control-with-help .inline-help{
  position:absolute;
  right:42px;
  top:50%;
  transform:translateY(-50%);
  margin:0;
}
.advanced{
  display:block;
  max-height:0;
  opacity:0;
  overflow:hidden;
  background:var(--panel);
  visibility:hidden;
  padding:0 20px;
}
.advanced.open{max-height:none;opacity:1;padding-bottom:20px;visibility:visible;overflow:visible}
.advanced-grid{
  display:grid;
  grid-template-columns:repeat(4,minmax(180px,1fr));
  gap:16px;
  padding-top:10px;
  align-items:start;
}
.advanced-block{
  margin-top:18px;
  padding:20px;
  background:var(--surface);
  border-radius:var(--radius-lg);
  box-shadow:var(--shadow-soft);
}
.advanced-title{font-size:13px;font-weight:600;margin-bottom:12px;color:var(--blue-deep)}
.checks{display:flex;flex-wrap:wrap;gap:10px 12px;align-items:center}
.check{
  display:inline-flex;
  align-items:center;
  gap:8px;
  padding:10px 14px;
  border-radius:999px;
  background:var(--card);
  box-shadow:var(--shadow-soft);
}
.check input{margin:0;accent-color:var(--blue)}
.preset-row{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:10px}
.heavy-note{margin-top:10px;color:var(--amber);font-size:11px}
.advanced-footer{
  display:flex;
  justify-content:space-between;
  align-items:center;
  margin-top:14px;
  gap:12px;
  flex-wrap:wrap;
  padding:16px 18px 0;
}
.active-filters{
  font-size:12px;
  color:var(--muted);
  min-height:18px;
  padding:10px 14px;
  background:var(--card);
  border-radius:999px;
  box-shadow:var(--shadow-soft);
}
.statusbar{
  display:none;
  padding:16px 20px;
  align-items:center;
  gap:14px;
  margin-bottom:12px;
}
.statusbar.show{display:flex}
.search-error{margin:0 0 16px;padding:18px 22px;background:var(--red-soft);border:1px solid var(--brand-red);border-radius:var(--radius-xl);color:var(--text)}
.search-error[hidden]{display:none}.search-error-main{display:flex;align-items:center;justify-content:space-between;gap:18px}.search-error b{color:var(--brand-red)}.search-error p{margin:6px 0;color:var(--muted);line-height:1.6}.search-error details{margin-top:10px}.search-error summary{cursor:pointer;color:var(--muted);font-size:12px}.search-error pre{margin-top:10px;white-space:pre-wrap;max-height:180px}
@media(max-width:620px){.search-error-main{align-items:flex-start;flex-direction:column}}

.spinner{width:18px;height:18px;border:3px solid var(--blue-soft);border-top-color:var(--blue);border-radius:50%;animation:spin .8s linear infinite}
.statusbar:not(.running) :is(.spinner,.stop-search){display:none}
@keyframes spin{to{transform:rotate(360deg)}}
.progress{height:10px;background:var(--surface);border-radius:999px;overflow:hidden;flex:1;box-shadow:var(--shadow-soft)}
.progress>div{height:100%;background:linear-gradient(90deg,var(--blue-2),var(--blue));width:0;border-radius:999px}
.status-text{min-width:380px;font-weight:600}
.completeness{
  display:none;
  padding:16px 20px;
  align-items:center;
  justify-content:space-between;
  gap:14px;
  margin-bottom:12px;
}
.completeness.show{display:flex}
.completeness.ok{background:var(--green-soft);color:var(--green)}
.completeness.warn{background:var(--amber-soft);color:var(--amber)}
.completeness.bad{background:var(--red-soft);color:var(--red)}
.complete-main b{display:block;margin-bottom:3px;font-size:15px}
.complete-sub{font-size:12px;opacity:.9}
.summary{display:grid;grid-template-columns:repeat(8,minmax(105px,1fr));gap:12px;margin-bottom:12px}
.stat{
  padding:11px 12px;
  background:var(--card);
  border:1px solid var(--border);
  text-align:center;
}
.stat b{display:block;font-size:20px;margin-top:3px;color:var(--blue-deep);font-variant-numeric:tabular-nums}
.stat small{color:var(--muted);font-weight:600}
.type-summary{display:flex;gap:8px;flex-wrap:wrap;margin:0 0 12px}
.type-pill{font-size:12px;background:var(--card);border-radius:999px;padding:8px 12px;color:var(--muted)}
.results{overflow:hidden}
.table-meta{
  padding:12px 16px;
  color:var(--muted);
  display:flex;
  justify-content:space-between;
  gap:12px;
  align-items:center;
  background:var(--card);
}
.export-actions{display:flex;align-items:center;gap:8px}
.export-btn{height:38px;border:0;border-radius:999px;background:var(--surface-2);color:var(--blue-deep);padding:0 13px 0 15px;display:inline-flex;align-items:center;gap:8px;font:inherit;font-size:12px;font-weight:600;cursor:pointer;box-shadow:var(--shadow-soft);transition:background .12s ease,transform .12s ease,color .12s ease}
.export-btn:hover{background:var(--blue-pale);color:var(--blue);transform:translateY(-1px)}
.export-btn:active{transform:translateY(0)}
.export-btn svg{width:16px;height:16px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.table-wrap{overflow:auto;max-height:64vh}
table{border-collapse:separate;border-spacing:0 8px;width:100%;min-width:1850px;padding:0 10px 8px}
th,td{padding:12px 10px;text-align:left;white-space:nowrap}
th{
  background:var(--surface-2);
  position:sticky;
  inset-block-start:0;
  z-index:4;
  font-weight:600;
  color:var(--text);
  cursor:pointer;
  user-select:none;
  box-shadow:var(--shadow-soft);
}
thead th:first-child{border-top-left-radius:18px;border-bottom-left-radius:18px}
thead th:last-child{border-top-right-radius:18px;border-bottom-right-radius:18px}
th:hover{color:var(--blue-deep)}
tbody tr{cursor:pointer;transition:transform .1s ease,filter .1s ease}
tbody tr td{background:var(--bg-soft)}
tbody tr td:first-child{border-top-left-radius:22px;border-bottom-left-radius:22px}
tbody tr td:last-child{border-top-right-radius:22px;border-bottom-right-radius:22px}
tbody tr:hover{transform:translateY(-1px)}
tbody tr:hover td{background:var(--surface)}
tbody tr.last-viewed td{background:var(--blue-pale)}
tbody tr.last-viewed td:first-child{font-weight:700;color:var(--blue)}
tbody tr.last-viewed:hover td{background:var(--surface-3)}
.muted{color:var(--muted)}
.type{font-weight:600}
:is(.type,.type-pill,.check.document-type,#detailsModal){--type-color:var(--type-light,var(--muted))}
[data-theme=dark] :is(.type,.type-pill,.check.document-type,#detailsModal){--type-color:var(--type-dark,var(--muted))}
.type,.type-pill,.detail-type-chip{color:var(--type-color);background-color:color-mix(in srgb,var(--type-color) 11%,transparent)}
.type{display:inline-block;padding:5px 9px;border-radius:999px}
.check.document-type{color:var(--type-color)}
.check.document-type input{accent-color:var(--type-color)}
.status-ok{color:var(--green);font-weight:600}
.status-error{color:var(--red);font-weight:600}
.empty{padding:58px 20px;text-align:center;color:var(--muted)}
.pager{display:flex;align-items:center;justify-content:center;gap:10px;padding:12px 16px 16px;flex-wrap:wrap}
.pager button{border:0;background:var(--surface);color:var(--blue-deep);cursor:pointer;padding:10px 14px;border-radius:999px;box-shadow:var(--shadow-soft);font-weight:600}
.pager button:disabled{color:var(--muted);cursor:default;box-shadow:none;background:var(--surface)}
.page-size{margin-left:auto;display:flex;align-items:center;gap:8px;color:var(--muted);font-weight:600}
.page-size select{height:40px;background-color:var(--surface);padding:0 40px 0 12px;background-position:right 14px center}
.modal{display:none;position:fixed;inset:0;background:var(--overlay);z-index:100;align-items:center;justify-content:center;padding:20px}
.modal.show{display:flex}
.modal-box{width:min(1240px,100%);max-width:100%;max-height:92vh;overflow:hidden;background:var(--card);border-radius:var(--radius-xl);box-shadow:var(--shadow);display:flex;flex-direction:column}
.modal-title{
  padding:20px 24px 8px;
  display:flex;
  align-items:center;
  justify-content:space-between;
  font-size:18px;
  font-weight:600;
  color:var(--blue-deep);
  flex:0 0 auto;
}
.detail-title-wrap{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.detail-title-actions{display:flex;align-items:center;gap:8px;margin-left:auto;flex-wrap:wrap}
.detail-open-local{width:36px;padding:0!important;justify-content:center}
a.btn{text-decoration:none;display:inline-flex;align-items:center;justify-content:center}
.detail-open-tab[hidden]{display:none}
.detail-open-tab{display:inline-flex;align-items:center;gap:7px;height:40px;padding:0 13px;background:var(--surface-2)}
.detail-open-tab svg{width:16px;height:16px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.detail-type-chip{display:inline-flex;align-items:center;gap:7px;padding:7px 12px;border-radius:999px;font-size:12px;font-weight:600}
.detail-type-chip:before{content:'';width:8px;height:8px;border-radius:50%;background:var(--type-color)}
.close-x{border:0;background:var(--surface);width:44px;height:44px;border-radius:999px;font-size:22px;cursor:pointer;color:var(--muted);box-shadow:var(--shadow-soft)}
.modal-body{padding:8px 14px 20px 20px;margin-right:6px;overflow-y:auto;overflow-x:hidden;max-height:calc(92vh - 72px);scrollbar-gutter:stable;overscroll-behavior:contain}
.modal-body::-webkit-scrollbar{width:10px}
.modal-body::-webkit-scrollbar-track{background:transparent}
.modal-body::-webkit-scrollbar-thumb{background:var(--blue-soft);border:2px solid var(--card);border-radius:999px}
.modal-body::-webkit-scrollbar-thumb:hover{background:var(--brand-sky)}
.details-grid{display:flex;flex-direction:column;gap:12px;margin-bottom:13px}
.detail-section{background:linear-gradient(180deg,var(--surface) 0%,var(--surface-2) 100%);padding:12px 14px 14px;border-radius:26px}
.detail-section-title{display:flex;align-items:center;gap:8px;color:var(--blue-deep);font-size:14px;font-weight:600;margin:0 0 10px 2px}
.detail-section-title .section-dot{width:26px;height:26px;border-radius:999px;background:var(--card);display:flex;align-items:center;justify-content:center;color:var(--blue)}
.detail-section-grid{display:grid;grid-template-columns:repeat(12,minmax(0,1fr));gap:10px}
.detail{position:relative;grid-column:span 3;padding:11px 13px;min-height:64px;overflow:hidden;background:var(--card);border-radius:19px;transition:background .12s ease,transform .12s ease,box-shadow .12s ease}
.detail.wide{grid-column:span 4}
.detail.xwide{grid-column:span 6}
.detail.full{grid-column:1/-1}
.detail small{display:block;color:var(--muted);margin-bottom:5px;font-weight:600}
.detail-value{overflow-wrap:anywhere;word-break:break-word;line-height:1.35}
.detail.copyable{cursor:pointer;user-select:none}
.detail.copyable:hover,.detail-subfield.copyable:hover{background:var(--card);box-shadow:0 7px 18px var(--surface-2)}
.detail.copyable:active,.detail-subfield.copyable:active{transform:scale(.992)}
.detail.copied,.detail-subfield.copied{background:var(--green-soft)!important;box-shadow:none!important}
.detail.copied:after,.detail-subfield.copied:after{content:'Скопировано';position:absolute;right:10px;top:8px;font-size:10px;font-weight:600;color:var(--green);background:var(--card);padding:3px 7px;border-radius:999px}
.detail-copy{position:absolute;right:10px;top:50%;transform:translateY(-50%);width:32px;height:32px;border:0;border-radius:999px;background:var(--surface-2);color:var(--blue);cursor:pointer;display:flex;align-items:center;justify-content:center;transition:background .12s ease,color .12s ease,transform .12s ease}
.detail-copy:hover{background:var(--blue-pale);color:var(--blue-deep);transform:translateY(-50%) scale(1.04)}
.detail-copy svg{width:16px;height:16px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.detail-copy.copied{background:var(--green-soft);color:var(--green)}
.detail-datetime{grid-column:span 4;padding:11px 12px;overflow:visible}
.detail-datetime-title{display:block;color:var(--muted);margin-bottom:7px;font-weight:600;font-size:11px}
.detail-datetime-fields{display:grid;grid-template-columns:1.35fr .8fr;gap:7px}
.detail-subfield{position:relative;min-height:46px;padding:7px 10px;background:var(--card);border-radius:15px;display:flex;flex-direction:column;justify-content:center;transition:background .12s ease,transform .12s ease,box-shadow .12s ease}
.detail-subfield small{margin:0 0 2px;color:var(--muted);font-size:11px;font-weight:600}
.detail-address{padding-right:52px}
.raw-details{margin-top:13px;background:var(--surface);border-radius:22px;overflow:hidden;box-shadow:var(--shadow-soft)}
.extra-details .details-grid{padding:0 12px 12px;margin:0}
.extra-details .detail-section{box-shadow:none}
.raw-details summary{list-style:none;cursor:pointer;padding:14px 16px;display:flex;align-items:center;justify-content:space-between;font-weight:600;color:var(--blue-deep);user-select:none}
.raw-details summary::-webkit-details-marker{display:none}
.raw-details summary:after{content:'⌄';font-size:18px;transition:transform .15s ease}
.raw-details[open] summary:after{transform:rotate(180deg)}
.raw-content{padding:0 12px 12px}
.raw-actions{display:flex;justify-content:flex-end;margin:0 0 8px}
pre{margin:0;background:var(--code-bg);color:var(--code-text);border-radius:18px;padding:16px;overflow:auto;max-height:420px;font-family:var(--font-mono);font-size:12px}
button,input,select,textarea{font-family:inherit}
b,strong{font-weight:600}
body{font-weight:400;font-synthesis:none}
.brand,.panel-name b,th,.advanced-title,.modal-title,.receipt-heading,.receipt-section-title{font-family:var(--font-heading);font-weight:600}
#detailsModal .modal-box{width:min(880px,97vw);border:1px solid var(--border)}
.receipt{max-width:700px;width:100%;margin:12px auto 0;padding:20px 24px;color:var(--text);font-family:var(--font-ui);font-size:17px;line-height:1.5}
.receipt-heading{margin:0 0 20px;text-align:center;font-size:24px;line-height:1.3;font-weight:600;text-transform:uppercase;color:var(--type-color);overflow-wrap:anywhere}
.receipt-section{padding:12px 0;border-top:1px dashed var(--border)}
.receipt-section-title{text-align:center;margin:0 0 7px;font-size:16px;font-weight:600;color:var(--muted)}
.receipt-row{position:relative;display:grid;grid-template-columns:minmax(0,44%) minmax(0,1fr);gap:12px;padding:7px 2px;font-size:17px;line-height:1.5;border-radius:4px;overflow-wrap:anywhere}
.receipt-label{color:var(--muted)}.receipt-value{text-align:right;min-width:0;font-size:21px;font-variant-numeric:tabular-nums}
.receipt-row.copyable{cursor:pointer}.receipt-row.copyable:hover{background:var(--surface)}
.receipt-row.copied{background:var(--green-soft)}.receipt-total,.receipt-total .receipt-value{font-size:25px;font-weight:600}
.receipt-address,.receipt-address *{user-select:text;cursor:text}
.receipt-extra{max-width:700px;width:100%;margin:auto;padding:0 12px 12px}
.csv-note{font-size:13px;color:var(--muted);margin:12px 0;line-height:1.5}
.csv-report{max-height:260px;overflow:auto;white-space:pre-wrap;background:var(--surface);padding:14px;border-radius:18px;font-size:13px;overflow-wrap:anywhere}
.csv-controls{display:flex;gap:12px;flex-wrap:wrap;margin:14px 0;align-items:center}
@media(max-width:620px){
  .receipt{padding:12px 4px}.receipt-heading{font-size:22px}
  .receipt-row{grid-template-columns:minmax(0,40%) minmax(0,1fr);gap:8px;font-size:15px}
  .receipt-value{font-size:17px}.receipt-total,.receipt-total .receipt-value{font-size:21px}
  #detailsModal .modal-title{flex-wrap:wrap;gap:8px;padding:16px 18px 8px}
  #detailsModal .detail-title-wrap{flex:1 1 100%;min-width:0}
  #detailsModal .detail-title-actions{margin-left:0;width:100%;justify-content:space-between}
  #detailsModal .close-x{flex-shrink:0}
}
.copy-toast{position:fixed;left:50%;bottom:28px;transform:translate(-50%,16px);z-index:250;background:var(--brand-navy);color:var(--card);padding:9px 15px;border-radius:999px;font-size:12px;font-weight:600;opacity:0;pointer-events:none;transition:opacity .14s ease,transform .14s ease;box-shadow:0 10px 30px var(--overlay)}
.copy-toast.show{opacity:1;transform:translate(-50%,0)}
@media(max-width:900px){.detail,.detail.wide,.detail.xwide,.detail-datetime{grid-column:span 6}.detail-section-grid{grid-template-columns:repeat(12,minmax(0,1fr))}}
@media(max-width:620px){.detail,.detail.wide,.detail.xwide,.detail-datetime{grid-column:1/-1}}
.failure-list{max-height:440px;overflow:auto;background:var(--bg-soft);border-radius:var(--radius-lg);padding:10px}
.failure-row{padding:11px 12px;background:var(--card);margin-bottom:8px}
.failure-row:last-child{margin-bottom:0}
.failure-row code{font-family:var(--font-mono);font-size:12px}
#failedDetailsBtn,#catalogRetryBtn,#retryBtn{margin-left:8px}

.topbar-actions{margin-left:auto;display:flex;align-items:center;gap:10px}
.version-button{display:inline-flex;align-items:center;gap:6px;text-decoration:none}.version-chip.version-button.update-available{background:var(--red);color:var(--card)}.version-alert{font-size:14px;line-height:1;font-weight:800}
.version-chip{font-size:11px;color:var(--muted);background:var(--surface);padding:7px 10px;border-radius:999px;font-weight:600}
.reset-group{display:inline-flex;align-items:center;gap:8px}.reset-caption{color:var(--muted);font-size:12px;font-weight:600}
.ui-tooltip{position:relative;z-index:12}.reset-arrow{font-size:18px;font-weight:800;font-synthesis:weight;line-height:1}
.reset-control{display:inline-flex;flex-shrink:0;border:1px solid var(--blue-pale);border-radius:999px;background:var(--surface-2)}
.reset-control button{display:inline-flex;align-items:center;gap:5px;border:0;background:transparent;color:var(--blue-deep);padding:9px 12px;font-size:12px;font-weight:600;cursor:pointer;white-space:nowrap}
.reset-control button+button{border-left:1px solid var(--blue-pale)}
.reset-control button:first-child{border-radius:999px 0 0 999px}.reset-control button:last-child{border-radius:0 999px 999px 0}
.reset-control button:hover,.reset-control button:focus-visible{background:var(--blue-pale)}
.reset-control #resetEverythingBtn{background:var(--blue-pale)}
.filter-csv-actions{display:flex;align-items:center;flex-wrap:wrap;gap:8px;margin-top:16px}
#emptyText{display:block}
.empty .restore-result{margin:12px auto 0}
.api-key-btn{border:0;background:var(--surface-2);color:var(--blue-deep);border-radius:999px;height:38px;padding:0 14px;font-weight:600;cursor:pointer;box-shadow:var(--shadow-soft);max-width:360px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.api-key-btn.active{display:block;max-width:min(19rem,100%);overflow:hidden;text-overflow:ellipsis;background:var(--blue-pale);color:var(--brand-navy);border:1px solid var(--border)}
.key-list{display:flex;flex-direction:column;gap:10px;margin:10px 0 16px}
.key-row{display:flex;align-items:center;gap:12px;background:var(--surface);padding:12px 14px;border-radius:22px}
.key-main{flex:1;min-width:0}.key-main b{display:block;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.key-main small{color:var(--muted)}
.key-secret-line{display:flex;align-items:center;gap:7px;margin-top:3px;min-height:24px}
.key-secret-value{font-family:var(--font-mono);font-size:12px;color:var(--muted);word-break:break-all}
.key-reveal{width:28px;height:28px;min-width:28px;border:0;border-radius:999px;background:var(--surface-2);color:var(--blue);cursor:pointer;display:flex;align-items:center;justify-content:center}
.key-reveal:hover{background:var(--blue-pale)}
.key-reveal svg{width:16px;height:16px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.key-actions{display:flex;gap:8px;align-items:center}
.key-empty{padding:16px;background:var(--surface);border-radius:22px;color:var(--muted);text-align:center}
.key-add-grid{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:10px;align-items:end}
.key-note{margin-top:10px;color:var(--muted);font-size:12px}
.key-error{display:none;margin-top:10px;background:var(--red-soft);color:var(--red);padding:10px 12px;border-radius:18px;font-weight:600}.key-error.show{display:block}
.secret-wrap{position:relative}
.secret-wrap .input{padding-right:52px}
.secret-toggle{position:absolute;right:8px;top:50%;transform:translateY(-50%);width:36px;height:36px;border:0;border-radius:999px;background:var(--surface-2);color:var(--blue);cursor:pointer;display:flex;align-items:center;justify-content:center;box-shadow:var(--shadow-soft)}
.secret-toggle:hover{background:var(--blue-pale)}
.secret-toggle svg{width:19px;height:19px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.secret-toggle .eye-off{display:none}
.secret-toggle.visible .eye-on{display:none}
.secret-toggle.visible .eye-off{display:block}

@media(max-width:1450px){
  .panel-main{grid-template-columns:230px 160px minmax(160px,1fr) 64px 160px;column-gap:12px}
  .panel-main>.field:nth-child(3){max-width:160px}
  .panel-main>.action-field .btn.icon{width:100%}
  .advanced-grid{grid-template-columns:repeat(3,1fr)}
  .summary{grid-template-columns:repeat(4,1fr)}
}
@media(max-width:1040px){
  .page{padding:12px}
  .panel-main{grid-template-columns:1fr 1fr}
  .panel-main>.panel-name{grid-column:1/-1;grid-row:auto}
  .panel-main>.field:nth-child(2){grid-column:1;grid-row:auto}
  .panel-main>.field:nth-child(3){grid-column:2;grid-row:auto;max-width:none}
  .panel-main>.token-field{grid-column:1/-1;grid-row:auto}
  .panel-main>.action-field:not(.main-action){grid-column:1;grid-row:auto}
  .panel-main>.main-action{grid-column:2;grid-row:auto}
  .advanced-grid,.details-grid{grid-template-columns:1fr 1fr}
  .summary{grid-template-columns:repeat(2,1fr)}
  .status-text{min-width:0}
  .token-list{max-width:100%}
  .completeness,.statusbar,.advanced-footer,.table-meta{flex-direction:column;align-items:flex-start}
  .page-size{margin-left:0}
}
@media(max-width:640px){
  .detail-datetime{grid-column:span 1}
  .detail-datetime-fields{grid-template-columns:1fr}
  .topbar{padding:0 14px;height:auto;min-height:62px;flex-wrap:wrap;padding-top:10px;padding-bottom:10px}
  .advanced-grid,.details-grid{grid-template-columns:1fr}
  .summary{gap:8px;grid-template-columns:repeat(2,minmax(0,1fr))}
}


.btn.icon,.token-add,.token button,.inline-help,.close-x,.pager button{font-weight:800;font-synthesis:weight}
.btn.icon,.token button,.close-x{color:var(--blue-deep)}
.btn.icon.open{color:var(--blue)}
.inline-help{color:var(--blue)}
.token-add{color:var(--brand-red)}
.token-add:hover,:root[data-theme=dark] .token-add:hover{color:var(--on-brand)}
.pager button:not(:disabled){color:var(--blue-deep)}
#prevPage::after,#nextPage::after{content:'';display:block;width:7px;height:7px;border-block-start:2px solid;border-inline-end:2px solid;transform:rotate(45deg)}
#prevPage::after{transform:rotate(-135deg)}
#firstPage::after,#lastPage::after{content:'';display:block;width:9px;height:9px;border-block-start:3px double;border-inline-end:3px double;transform:rotate(45deg)}
#firstPage::after{transform:rotate(-135deg)}
.raw-details summary:after{color:var(--blue-deep);font-weight:800;font-synthesis:weight}
.export-btn svg,.detail-open-tab svg,.key-reveal svg,.secret-toggle svg{stroke-width:2.2}
.btn.mini[href]{text-decoration:none;display:inline-flex;align-items:center;justify-content:center}
.topbar{height:auto;min-height:62px;padding-top:8px;padding-bottom:8px;flex-wrap:wrap}.topbar-actions{flex-wrap:wrap}
@media(min-width:1850px){
  .panel-main{grid-template-columns:220px 160px 160px minmax(0,1fr) 64px 160px;column-gap:12px}
  .panel-main>.token-field{grid-column:4;grid-row:1}
  .panel-main>.action-field:not(.main-action){grid-column:5;grid-row:1}
  .panel-main>.main-action{grid-column:6;grid-row:1}
  .panel-main>.action-field .btn.icon{width:100%}
}


/* YaOFD visual identity and local-result interactions. */
.topbar{border-bottom:1px solid var(--border)}
.brand{display:flex;align-items:center;gap:7px;color:var(--brand-navy);white-space:nowrap}
.brand .brand-arrow{color:var(--brand-sky);font-size:25px}
.brand .brand-ya{display:inline-flex;align-items:center;justify-content:center;background:var(--brand-red);color:var(--on-brand);width:30px;height:32px;border-radius:5px;font-size:25px;font-weight:700}
.brand .brand-title{color:var(--brand-navy);font-size:16px;margin-left:4px}
.btn.primary:not(:disabled):hover,.btn.primary:not(:disabled):active{background:var(--brand-dark-red);color:var(--on-brand)}
#applyResultBtn{background:var(--blue-pale);color:var(--blue);border-color:var(--blue)}
#applyResultBtn:not(:disabled):hover{background:var(--blue);color:var(--card)}
.api-key-btn.active:hover{background:var(--surface-2);border-color:var(--brand-sky)}
.progress>div{background:var(--blue)}
.key-help{margin:12px 0 16px;padding:12px 14px;background:var(--brand-cream);border-radius:18px;color:var(--brand-navy);font-size:12px;line-height:1.6}
.key-help a{color:var(--brand-dark-red)}
.key-length{margin:8px 0 0;font-size:12px;color:var(--muted)}
.key-length.invalid{color:var(--brand-red-secondary)}
.key-secret-line{overflow-wrap:anywhere}
:where(button,a,input,select,summary,[tabindex]):focus-visible{outline:2px solid var(--blue);outline-offset:3px}
.input:focus-visible,.select:focus-visible{outline:2px solid var(--blue);outline-offset:2px}
.tokenbox:focus-within{outline:2px solid var(--blue);outline-offset:2px}
.token-input:focus-visible{outline:none}
th:focus-visible,tbody tr:focus-visible{outline:2px solid var(--blue);outline-offset:-2px}
th[aria-sort=ascending]::after{content:' ↑';color:var(--blue)}
th[aria-sort=descending]::after{content:' ↓';color:var(--blue)}
input[type=checkbox],input[type=radio]{accent-color:var(--blue)}
::selection{background:var(--blue-pale);color:var(--text)}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important;scroll-behavior:auto!important}}
@media(max-width:640px){
  .topbar{position:static;gap:8px}
  .topbar-actions{margin-left:0;gap:8px}
  .panel-main{padding:12px;gap:8px}
  .brand .brand-title{font-size:14px}
  .key-add-grid{grid-template-columns:minmax(0,1fr)}
  .key-add-grid>.btn{width:100%;white-space:normal;height:auto;min-height:44px;padding:8px 12px}
  .key-row{flex-wrap:wrap}
}
.quick-mode [data-standard],.quick-mode .reset-group,.quick-mode .summary,
.quick-mode #typeSummary,.quick-mode #memoryWarning,.quick-mode #catalogRetryBtn{display:none!important}
.quick-mode #completeness.ok{display:none}
.batch-progress{margin-bottom:12px;padding:12px 16px}
.batch-progress summary{cursor:pointer;color:var(--blue-deep);padding:4px 0}
.batch-stages{padding:0;margin:8px 0 0;list-style:none;max-height:270px;overflow:auto}
.batch-stage{display:grid;grid-template-columns:1fr minmax(7rem,auto) auto;align-items:center;gap:8px 12px;min-height:44px;padding:4px 8px;border-top:1px solid var(--border)}
.batch-stage .btn{grid-column:3;height:32px}
.batch-phase{color:var(--muted)}
.batch-stage[data-phase=completed] .batch-phase{color:var(--green)}
.batch-stage[data-phase=running] .batch-phase{color:var(--blue)}
.batch-stage[data-phase=failed] .batch-phase{color:var(--red)}
@media(max-width:560px){
  .batch-stage{grid-template-columns:1fr auto}
  .batch-stage .btn{grid-column:2;grid-row:1/3}
}
#quickModeBtn{min-height:38px;white-space:nowrap;box-shadow:none}
#quickModeBtn[aria-pressed=true]{background:var(--blue);color:var(--card)}
.quick-form,.quick-results{padding:20px}
.quick-form h1,.quick-results h2,.quick-card h3{margin:0;color:var(--text);line-height:1.25}
.quick-form h1{font-size:21px}
.quick-results h2{font-size:17px}
.quick-form p,.quick-meta{margin:6px 0 0;color:var(--muted)}
.quick-fields{display:grid;grid-template-columns:repeat(2,minmax(125px,165px)) minmax(0,1fr) auto;gap:12px;align-items:end;margin-top:12px}
.quick-smart-field .token-input{flex:1;min-width:105px}
.quick-filter-tools{display:flex;flex-wrap:wrap;gap:8px 16px;align-items:flex-start;margin-top:12px}
.quick-more{flex:1}
.quick-more summary{width:fit-content;color:var(--blue);cursor:pointer;padding:8px 0}
.quick-more-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px 12px}
.quick-results-head,.quick-pager{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:8px 16px}
.quick-results-head .input{width:min(340px,100%);height:40px}
.quick-list{display:grid;margin-top:12px}
.quick-operation{font:inherit;text-align:start;border:0;border-top:1px solid var(--border);padding:12px 8px;display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.15fr) minmax(0,178px);gap:8px 16px;align-items:center;color:var(--text);background:var(--card);cursor:pointer}
.quick-operation:last-child{border-bottom:1px solid var(--border)}
.quick-operation:hover{background:var(--blue-pale)}
.quick-operation:focus-visible{outline-offset:-2px}
.quick-operation span{min-width:0;overflow-wrap:anywhere}
.quick-operation small{display:block;color:var(--muted);margin-top:4px;line-height:1.4}
.quick-operation-date{text-align:end;font-variant-numeric:tabular-nums}
.quick-pager{justify-content:flex-end;margin-top:12px}
.quick-pager[hidden]{display:none}
#quickCardModal .modal-box{width:800px}
.quick-card{display:grid;gap:14px}
.quick-card h3{font-size:16px;margin-bottom:10px}
.quick-block{padding:14px;background:var(--surface);border:1px solid var(--border);border-radius:var(--radius-lg)}
.quick-card-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
.quick-value{text-align:start;min-width:0;overflow-wrap:anywhere;padding:8px 10px;border:1px solid var(--border);border-radius:var(--radius-sm);background:var(--card);color:var(--text);font:inherit}
button.quick-value{cursor:pointer}
button.quick-value:hover{background:var(--blue-pale)}
.quick-value small{display:block;color:var(--muted);margin-bottom:3px}
.quick-note{margin:0;padding:10px 12px;background:var(--amber-soft);color:var(--amber);border-radius:var(--radius-sm)}
.quick-flag-list{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:4px 12px;list-style:none;padding:0;margin:0}
.quick-flag-list li{display:flex;justify-content:space-between;gap:8px;border-top:1px solid var(--border);padding-top:4px}
.quick-raw{margin:0}
.quick-raw .raw-content{padding:0 12px 12px}
@media(max-width:880px){
  .quick-fields{grid-template-columns:repeat(2,minmax(0,1fr))}
  .quick-smart-field,.quick-fields button[type=submit]{grid-column:1/-1}
}
@media(max-width:560px){
  .quick-form,.quick-results{padding:12px}
  .quick-more-grid,.quick-card-grid,.quick-flag-list{grid-template-columns:minmax(0,1fr)}
  .quick-operation{grid-template-columns:minmax(0,1fr) auto}
  .quick-operation-action{grid-row:2;grid-column:1/-1}
}
</style>
</head>
<body>
<div class="topbar"><div class="brand" aria-label="ОФД-Я — Фискальные документы">ОФД<span class="brand-arrow" aria-hidden="true">›</span><span class="brand-ya">Я</span><span class="brand-title">Фискальные документы</span></div><div class="topbar-actions"><a id="versionBtn" class="version-chip version-button ui-tooltip" href="__RELEASE_LINK__" target="_blank" rel="noopener" data-tip="Релизы ЯОФД / документация API">v__APP_VERSION__<span id="versionAlert" class="version-alert" style="display:none">!</span></a><button type="button" class="btn mini" id="quickModeBtn" aria-label="Быстрый перерег" aria-pressed="false">Быстрый перерег</button><div class="reset-group"><span class="reset-caption">Сброс</span><div class="reset-control" role="group" aria-label="Сброс фильтров и результата"><button id="resetAllFiltersBtn" class="ui-tooltip" type="button" data-tip="Сбросить фильтры" aria-label="Сбросить фильтры"><span class="reset-arrow" aria-hidden="true">↻</span>Фильтры</button><button id="resetEverythingBtn" class="ui-tooltip" type="button" data-tip="Сбросить фильтры и результат" aria-label="Сбросить фильтры и результат"><span class="reset-arrow" aria-hidden="true">↻</span>Всё</button><button id="resetLoadedResultBtn" class="ui-tooltip" type="button" data-tip="Сбросить результат" aria-label="Сбросить результат"><span class="reset-arrow" aria-hidden="true">↻</span>Результат</button></div></div><button id="themeToggle" class="btn mini ui-tooltip" type="button" role="switch" aria-label="Тёмная тема" aria-checked="false" data-tip="Переключить тему"><svg class="theme-moon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M20.5 15.4A9.1 9.1 0 0 1 8.6 3.5a9.1 9.1 0 1 0 11.9 11.9Z"/></svg><svg class="theme-sun" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M2 12h2m16 0h2M4.9 4.9l1.4 1.4m11.4 11.4 1.4 1.4m0-14.2-1.4 1.4M6.3 17.7l-1.4 1.4"/></svg></button><button id="settingsBtn" class="api-key-btn settings-button" type="button" aria-label="Открыть настройки"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="m9 3 1-1h4l1 1 .5 2 2 1 2-.5 2 3-.5 2-1.5 1v2l1.5 1 .5 2-2 3-2-.5-2 1-.5 2-1 1h-4l-1-1-.5-2-2-1-2 .5-2-3 .5-2L4 14v-2l-1.5-1L2 9l2-3 2 .5 2-1L9 3Z"/><circle cx="12" cy="12" r="3"/></svg>Настройки</button><button id="apiKeyBtn" class="api-key-btn">API-токен</button></div></div>
<div class="page">

  <form id="quickSearchForm" class="panel quick-form" hidden>
    <h1 id="quickHeading" tabindex="-1">Быстрый перерег</h1>
    <p>Отчёты о регистрации, изменении параметров регистрации и закрытии ФН.</p>
    <div class="quick-fields">
      <div class="field"><label for="quickFrom">Период с</label><input id="quickFrom" class="input" type="date" required></div>
      <div class="field"><label for="quickTo">Период по</label><input id="quickTo" class="input" type="date" required></div>
      <div class="field quick-smart-field"><label for="quickTokenInput">РНМ, ЗН ККТ или ФН, название, адрес</label><div class="tokenbox"><div id="quickTokens" class="token-list"></div><input id="quickTokenInput" class="token-input" placeholder="Несколько значений через «;»"><button type="button" class="token-add" id="quickTokenAdd" aria-label="Добавить условие">+</button></div></div>
      <button id="quickSubmit" class="btn primary" type="submit">Запросить отчёты</button>
    </div>
    <div class="quick-filter-tools">
      <details class="quick-more"><summary>Подробный поиск по ККТ</summary><div class="quick-more-grid">
        <div class="field"><label for="quickRnm">РНМ</label><input id="quickRnm" class="input" inputmode="numeric"></div>
        <div class="field"><label for="quickKkt">ЗН ККТ</label><input id="quickKkt" class="input"></div>
        <div class="field"><label for="quickFn">ЗН ФН</label><input id="quickFn" class="input" inputmode="numeric"></div>
        <div class="field"><label for="quickName">Имя в ОФД</label><input id="quickName" class="input"></div>
        <div class="field"><label for="quickPlace">Место расчётов</label><input id="quickPlace" class="input"></div>
        <div class="field"><label for="quickAddress">Адрес</label><input id="quickAddress" class="input"></div>
      </div></details>
      <button type="button" class="btn mini" data-csv-target="quick">Умный CSV-фильтр</button>
    </div>
  </form>

  <section class="panel" id="apiPanel" data-standard>
    <div class="panel-main">
      <div class="panel-name"><b>Настройки запроса по API</b></div>
      <div class="field"><label for="dateFrom">Период с</label><input id="dateFrom" type="date" class="input"></div>
      <div class="field"><label for="dateTo">Период по</label><input id="dateTo" type="date" class="input"></div>
      <div class="field token-field"><label>Фильтр значений при запросе по API</label><div class="tokenbox"><div id="apiTokens" class="token-list"></div><div class="token-entry"><input id="apiTokenInput" class="token-input" aria-label="Фильтр запроса к API" placeholder="РНМ, ЗН ККТ/ФН, название или адрес. Разделитель «;». Нажмите Enter" title="РНМ, ЗН ККТ/ФН, название или адрес. Разделитель «;». Нажмите Enter"><span class="token-hint" aria-hidden="true">РНМ, ЗН ККТ/ФН, название или адрес. Разделитель «;». Нажмите Enter</span></div><button class="inline-help inside" type="button" data-tip="Можно добавить несколько значений. Например, если ввести три РНМ, программа будет искать документы только по этим трём кассам. Допускаются РНМ, ЗН ККТ, ЗН ФН, название и адрес; для ФД, ФПД и точного типа идентификатора используй Умный CSV-фильтр. Вводи значения через ; и нажимай Enter: условия работают по ИЛИ, запятые сохраняются. Верхняя панель задаёт условия нового запроса к ОФД.">!</button><button id="apiTokenAdd" class="token-add" title="Добавить условие">+</button></div></div>
      <div class="field action-field"><label>&nbsp;</label><button id="apiAdvancedBtn" aria-controls="apiAdvanced" aria-expanded="false" class="btn icon gear" title="Расширенные настройки">⚙&#xfe0e;</button></div>
      <div class="field action-field main-action"><label>&nbsp;</label><button id="searchBtn" class="btn primary">Запросить</button></div>
    </div>
    <div id="apiAdvanced" class="advanced">
      <div class="advanced-grid">
        <div class="field"><label>Время с</label><input id="timeFrom" type="time" class="input" value="00:00"></div>
        <div class="field"><label>Время по</label><input id="timeTo" type="time" class="input" value="23:59"></div>
        <div class="field"><label>РНМ (точный поиск только по регистрационному номеру)</label><input id="qRnm" class="input" placeholder="целиком или часть"></div>
        <div class="field"><label>ЗН ККТ (точный поиск только по заводскому номеру)</label><input id="qKkt" class="input" placeholder="целиком или часть"></div>
        <div class="field"><label>ЗН ФН (точный поиск только по заводскому номеру ФН)</label><input id="qFn" class="input" placeholder="целиком или часть"></div>
        <div class="field"><label>Внутреннее имя в ОФД (точный поиск по наименованию ККТ в ОФД)</label><input id="qInternal" class="input" placeholder="АЗС №…, касса …"></div>
        <div class="field"><label>Место установки (точный поиск по наименованию места установки из данных регистрации ККТ)</label><input id="qRetail" class="input" placeholder="название или часть"></div>
        <div class="field"><label>Адрес установки (точный поиск по адресу места установки ККТ)</label><input id="qAddress" class="input" placeholder="адрес или часть"></div>
        <div class="field"><label>Номер смены</label><input id="qShift" class="input" inputmode="numeric" placeholder="например 415"></div>
      </div>
      <div class="advanced-block">
        <div class="advanced-title">Типы фискальных документов</div>
        <div class="preset-row"><button class="btn mini" id="apiCoreTypes">Для действий в ЛК ФНС</button><button class="btn mini" id="apiAllTypes">Выбрать все</button><button class="btn mini" id="apiNoTypes">Снять все</button></div>
        <div class="checks" id="apiTypeChecks">
          <label class="check"><input class="apiDocType" type="checkbox" value="registration" checked> Регистрация</label>
          <label class="check"><input class="apiDocType" type="checkbox" value="reregistration" checked> Перерегистрация</label>
          <label class="check"><input class="apiDocType" type="checkbox" value="close" checked> Закрытие ФН</label>
          <label class="check"><input class="apiDocType" type="checkbox" value="ticket"> Кассовый чек</label>
          <label class="check"><input class="apiDocType" type="checkbox" value="open_shift"> Открытие смены</label>
          <label class="check"><input class="apiDocType" type="checkbox" value="close_shift"> Закрытие смены</label>
          <label class="check"><input class="apiDocType" type="checkbox" value="receipt_correction"> Чек коррекции</label>
          <label class="check"><input class="apiDocType" type="checkbox" value="bso"> БСО</label>
          <label class="check"><input class="apiDocType" type="checkbox" value="bso_correction"> БСО коррекции</label>
        </div>
        <div class="heavy-note">ЯОФД возвращает регистрацию, перерегистрацию и закрытие ФН отдельным методом. Программа проверяет все известные исторические ФН. Обычный поиск получает реквизиты ФД. Полный ответ догружается при раскрытии служебных данных или полного JSON в карточке. Для пакетного экспорта и локального фильтра по ФНС включите загрузку ответов ФНС/ФЛК; при выборе статуса ФНС она включается автоматически.</div>
      </div>
      <div class="advanced-block">
        <div class="advanced-title">Статус документа в ФНС</div><label class="check"><input id="qFullData" type="checkbox">загрузить ответы ФНС/ФЛК и служебные данные (дольше)</label>
        <div class="checks">
          <label class="check"><input class="apiStatus" type="checkbox" value="FNS_RESPONSE"> Получен ответ ФНС</label>
          <label class="check"><input class="apiStatus" type="checkbox" value="FNS_ERROR"> Ошибка в ответе ФНС</label>
          <label class="check"><input class="apiStatus" type="checkbox" value="FLC_ERROR"> Ошибки ФЛК</label>
          <label class="check"><input class="apiStatus" type="checkbox" value="FNS_NO_RESPONSE"> Ответ ФНС отсутствует</label>
        </div>
      </div>
      <div class="filter-csv-actions"><button class="btn mini" type="button" data-csv-target="api">Умный CSV-фильтр</button><a class="btn mini" href="/static/docs/csv_filter_guide.pdf" target="_blank" rel="noopener">Инструкция</a><a class="btn mini" href="/static/docs/csv_filter_template.csv" download="csv_filter_template.csv">Шаблон CSV</a></div>
      <div class="advanced-block"><div class="field"><label for="qApiParallelism">Обмен с API ЯОФД</label><select id="qApiParallelism" class="select"><option value="16" selected>Авто (до 16 запросов)</option><option value="8">До 8 запросов одновременно</option><option value="4">До 4 запросов одновременно</option><option value="2">До 2 запросов одновременно</option><option value="1">Последовательно (1 запрос)</option></select></div><p class="muted">Авто начинает с 4 запросов и ускоряется после успешных ответов. При занятости сервера снижает нагрузку и делает паузу; временные сбои повторяются. Отказ доступа проверяется один раз на ФН за попытку поиска, все непроверенные периоды остаются в результате. Профиль нагрузки в настройках регулирует обработку и хранение данных отдельно.</p></div>
      <div class="advanced-footer"><div id="apiFilterSummary" class="active-filters">Основные типы • весь день</div><label class="check"><input id="qRefresh" type="checkbox"> обновить каталог ККТ перед запросом</label><label class="check"><input id="qLoadNames" type="checkbox">загрузить названия касс из личного кабинета (дольше)</label></div>
    </div>
  </section>

  <div id="statusbar" class="statusbar"><div class="spinner"></div><div class="status-text" id="statusText">Подготовка…</div><div class="progress"><div id="progressBar"></div></div><button id="stopSearchBtn" class="btn stop-search" type="button">Остановить запрос</button></div>
  <details id="batchProgress" class="panel batch-progress" hidden open>
    <summary><strong>Этапы запроса</strong> <span id="batchSummary" class="muted" role="status"></span></summary>
    <ul id="batchStages" class="batch-stages" aria-label="Периоды запроса"></ul>
    <p id="batchActionError" class="muted" role="alert" hidden></p>
  </details>
  <section id="searchError" class="search-error" role="alert" hidden><div class="search-error-main"><div><b id="searchErrorTitle">Запрос не выполнен</b><p id="searchErrorText"></p></div><button id="repeatSearchError" class="btn mini" type="button">Повторить запрос</button></div><details><summary>Подробности для диагностики</summary><pre id="searchErrorDetails"></pre></details></section>
  <div id="memoryWarning" class="heavy-note" style="display:none;margin:10px 12px">Большая выборка, возможна высокая нагрузка на ПК. Документы сохраняются на диске и показываются страницами.</div>
  <div id="completeness" class="completeness"><div class="complete-main"><b id="completeTitle"></b><div id="completeSub" class="complete-sub"></div></div><div><button id="failedDetailsBtn" class="btn" style="display:none">Что не проверено</button> <button id="catalogRetryBtn" class="btn warn" style="display:none">Обновить ККТ и повторить</button> <button id="retryBtn" class="btn warn" style="display:none">Повторить неудачные</button></div></div>

  <div class="summary">
    <div class="stat"><small>Загружено ФД</small><b id="sLoaded">0</b></div>
    <div class="stat"><small>Показано</small><b id="sShown">0</b></div>
    <div class="stat"><small id="sKktLabel">ККТ в парке</small><b id="sKkt">Нет данных</b></div>
    <div class="stat"><small id="sMatchedKktLabel">ККТ в API-запросе</small><b id="sMatchedKkt">Нет данных</b></div>
    <div class="stat"><small>Проверено запросов</small><b id="sChecked">Нет данных</b></div>
    <div class="stat"><small id="sFailedLabel">Не выполнено проверок</small><b id="sFailed">Нет данных</b></div>
    <div class="stat"><small>Неоднозначных ФН</small><b id="sUncertain">Нет данных</b></div>
    <div class="stat"><small>Время API</small><b id="sTime">Нет данных</b></div>
  </div>
  <div id="typeSummary" class="type-summary"></div>

  <section class="panel" id="resultPanel" data-standard>
    <div class="panel-main">
      <div class="panel-name"><b>Поиск и фильтры по результатам запроса</b></div>
      <div class="field"><label for="rDateFrom">Период с</label><input id="rDateFrom" type="date" class="input"></div>
      <div class="field"><label for="rDateTo">Период по</label><input id="rDateTo" type="date" class="input"></div>
      <div class="field token-field"><label>Поиск по результатам</label><div class="tokenbox"><div id="resultTokens" class="token-list"></div><div class="token-entry"><input id="resultTokenInput" class="token-input" aria-label="Фильтр загруженного результата" placeholder="РНМ, ЗН ККТ/ФН, ФД/ФПД, название или адрес. Разделитель «;». Нажмите Enter" title="РНМ, ЗН ККТ/ФН, ФД/ФПД, название или адрес. Разделитель «;». Нажмите Enter"><span class="token-hint" aria-hidden="true">РНМ, ЗН ККТ/ФН, ФД/ФПД, название или адрес. Разделитель «;». Нажмите Enter</span></div><button class="inline-help inside" type="button" data-tip="Можно добавить несколько значений. Например, если ввести три РНМ, программа покажет загруженные документы только по этим трём кассам. Допускаются РНМ, ЗН ККТ, ЗН ФН, ФД, ФПД, название и адрес; для точного типа идентификатора используй Умный CSV-фильтр. Вводи значения через ; и нажимай Enter: условия работают по ИЛИ, запятые сохраняются. Нижняя панель фильтрует уже загруженные документы без нового запроса к ОФД.">!</button><button id="resultTokenAdd" class="token-add" title="Добавить условие">+</button></div></div>
      <div class="field action-field"><label>&nbsp;</label><button id="resultAdvancedBtn" aria-controls="resultAdvanced" aria-expanded="false" class="btn icon gear" title="Расширенные фильтры">⚙&#xfe0e;</button></div>
      <div class="field action-field main-action"><label>&nbsp;</label><button id="applyResultBtn" class="btn primary">Применить</button></div>
    </div>
    <div id="resultAdvanced" class="advanced">
      <div class="advanced-grid">
        <div class="field"><label>Время с</label><input id="rTimeFrom" type="time" class="input" value="00:00"></div>
        <div class="field"><label>Время по</label><input id="rTimeTo" type="time" class="input" value="23:59"></div>
        <div class="field"><label>РНМ (точный поиск только по регистрационному номеру)</label><input id="rRnm" class="input" placeholder="целиком или часть"></div>
        <div class="field"><label>ЗН ККТ (точный поиск только по заводскому номеру)</label><input id="rKkt" class="input" placeholder="целиком или часть"></div>
        <div class="field"><label>ЗН ФН (точный поиск только по заводскому номеру ФН)</label><input id="rFn" class="input" placeholder="целиком или часть"></div>
        <div class="field"><label>ФД</label><input id="rFd" class="input" placeholder="номер или часть"></div>
        <div class="field"><label>ФПД</label><input id="rFpd" class="input" placeholder="значение или часть"></div>
        <div class="field"><label>Номер смены</label><input id="rShift" class="input" placeholder="например 415"></div>
        <div class="field"><label>Внутреннее имя в ОФД (точный поиск по наименованию ККТ в ОФД)</label><input id="rInternal" class="input" placeholder="название или часть"></div>
        <div class="field"><label>Место установки (точный поиск по наименованию места установки из данных регистрации ККТ)</label><input id="rRetail" class="input" placeholder="название или часть"></div>
        <div class="field"><label>Адрес установки (точный поиск по адресу места установки ККТ)</label><input id="rAddress" class="input" placeholder="адрес или часть"></div>
        <div class="field"><label>Статус ФЛК / описание ФНС</label><input id="rStatus" class="input" placeholder="OK, ошибка, текст…"></div>
      </div>
      <div class="advanced-block"><div class="advanced-title">Типы документов в уже загруженной выборке</div><div class="preset-row"><button class="btn mini" id="resultCoreTypes">Для действий в ЛК ФНС</button><button class="btn mini" id="resultAllTypes">Выбрать все</button><button class="btn mini" id="resultNoTypes">Снять все</button></div><div class="checks" id="resultTypeChecks">
        <label class="check"><input class="resultDocType" type="checkbox" value="registration" checked> Регистрация</label>
        <label class="check"><input class="resultDocType" type="checkbox" value="reregistration" checked> Перерегистрация</label>
        <label class="check"><input class="resultDocType" type="checkbox" value="close" checked> Закрытие ФН</label>
        <label class="check"><input class="resultDocType" type="checkbox" value="ticket" checked> Кассовый чек</label>
        <label class="check"><input class="resultDocType" type="checkbox" value="open_shift" checked> Открытие смены</label>
        <label class="check"><input class="resultDocType" type="checkbox" value="close_shift" checked> Закрытие смены</label>
        <label class="check"><input class="resultDocType" type="checkbox" value="receipt_correction" checked> Чек коррекции</label>
        <label class="check"><input class="resultDocType" type="checkbox" value="bso" checked> БСО</label>
        <label class="check"><input class="resultDocType" type="checkbox" value="bso_correction" checked> БСО коррекции</label>
      </div></div>
      <div class="filter-csv-actions"><button class="btn mini" type="button" data-csv-target="result">Умный CSV-фильтр</button><a class="btn mini" href="/static/docs/csv_filter_guide.pdf" target="_blank" rel="noopener">Инструкция</a><a class="btn mini" href="/static/docs/csv_filter_template.csv" download="csv_filter_template.csv">Шаблон CSV</a></div>
      <div class="advanced-footer"><div id="resultFilterSummary" class="active-filters">Показываются все загруженные документы</div><button id="resetResultFilters" class="btn">Сбросить локальные фильтры</button></div>
    </div>
  </section>

  <section id="quickResults" class="panel quick-results" aria-labelledby="quickResultsHeading" hidden>
    <div class="quick-results-head">
      <div><h2 id="quickResultsHeading">Операции по ККТ</h2><p id="quickResultMeta" class="quick-meta" role="status"></p></div>
      <input id="quickLocalSearch" class="input" type="search" aria-label="Поиск по найденным операциям" placeholder="Поиск по найденным операциям" maxlength="400">
    </div>
    <div id="quickList" class="quick-list"></div>
    <div id="quickPager" class="quick-pager" hidden><button id="quickPrev" class="btn mini" type="button">Назад</button><span id="quickPage"></span><button id="quickNext" class="btn mini" type="button">Далее</button></div>
  </section>
  <div class="results" data-standard>
    <div class="table-meta"><span id="tableInfo">Документов нет</span><div class="export-actions"><button id="csvBtn" class="export-btn" type="button"><span>CSV</span><svg viewBox="0 0 20 20" aria-hidden="true"><path d="M10 2.5v9"></path><path d="m6.5 8.5 3.5 3.5 3.5-3.5"></path><path d="M4 15.5h12"></path></svg></button><button id="jsonBtn" class="export-btn" type="button"><span>JSON</span><svg viewBox="0 0 20 20" aria-hidden="true"><path d="M10 2.5v9"></path><path d="m6.5 8.5 3.5 3.5 3.5-3.5"></path><path d="M4 15.5h12"></path></svg></button></div></div>
    <div class="table-wrap"><table><thead><tr>
      <th data-sort="date_sort">Дата и время ФД</th><th data-sort="kkm_internal_name">Внутреннее имя в ОФД</th><th data-sort="kkm_reg_id">РНМ</th><th data-sort="type">Тип ФД</th><th data-sort="shift">Смена</th><th data-sort="fd">ФД</th><th data-sort="amount">Сумма, ₽</th><th data-sort="fpd">ФПД</th><th data-sort="fs_number">ЗН ФН</th><th data-sort="kkm_factory_number">ЗН ККТ</th><th data-sort="fns_flc_status">Статус ФНС</th><th data-sort="inserted_at_sort">Поступил в ОФД</th><th data-sort="address">Адрес</th>
    </tr></thead><tbody id="rows"></tbody></table><div id="empty" class="empty"><span id="emptyText">Сначала выполни запрос в ЯОФД.</span><button id="restoreLastResultBtn" class="btn mini restore-result" type="button" style="display:none">Восстановить последний результат</button></div></div>
    <div class="pager"><button id="firstPage" title="Первая страница" aria-label="Первая страница"></button><button id="prevPage" title="Предыдущая страница" aria-label="Предыдущая страница"></button><span id="pageText">Страница 0 из 0</span><button id="nextPage" title="Следующая страница" aria-label="Следующая страница"></button><button id="lastPage" title="Последняя страница" aria-label="Последняя страница"></button><div class="page-size">Показывать по <select id="pageSize" class="select" style="width:92px;height:38px"><option>20</option><option selected>50</option><option>100</option><option>200</option><option value="all">1000</option></select></div></div>
  </div>
</div>

<div id="keyModal" class="modal"><div class="modal-box" style="width:min(760px,96vw)"><div class="modal-title">API-токен ЯОФД <button class="close-x" title="Закрыть" aria-label="Закрыть" data-close="keyModal">×</button></div><div class="modal-body"><div id="keyList" class="key-list"></div><div class="key-help"><b>Личный кабинет ОФД-Я → Профиль → API → сгенерировать токен.</b><br>Вставьте токен целиком, без префикса Bearer или Ofdapitoken. Программа проверит токен по списку доступных ИНН.<br><a href="https://ofd-ya.ru/docs/API_OFD_YA.pdf" target="_blank" rel="noopener">Официальная документация API</a></div><div class="key-add-grid"><div class="field"><label for="newApiKey">Добавить новый API-токен</label><div class="secret-wrap"><input id="newApiKey" class="input" type="password" autocomplete="off" autocapitalize="off" spellcheck="false" aria-describedby="apiTokenLength" placeholder="Токен из Профиль → API"><button id="toggleApiKey" class="secret-toggle" type="button" title="Показать / скрыть API-токен" aria-label="Показать или скрыть API-токен"><svg class="eye-on" viewBox="0 0 24 24"><path d="M2.5 12s3.5-6 9.5-6 9.5 6 9.5 6-3.5 6-9.5 6-9.5-6-9.5-6Z"/><circle cx="12" cy="12" r="2.8"/></svg><svg class="eye-off" viewBox="0 0 24 24"><path d="m3 3 18 18"/><path d="M10.6 6.2A10.9 10.9 0 0 1 12 6c6 0 9.5 6 9.5 6a15.5 15.5 0 0 1-3.1 3.7"/><path d="M6.4 6.4C3.9 8.2 2.5 12 2.5 12s3.5 6 9.5 6c1.2 0 2.3-.2 3.3-.6"/></svg></button></div></div><button id="addApiKeyBtn" class="btn primary">Проверить и сохранить</button></div><div id="apiTokenLength" class="key-length" aria-live="polite">Введено символов: 0</div><div id="keyError" class="key-error" role="alert"></div><div class="key-note">Ключ проверяется через API ЯОФД и сохраняется только на этом компьютере. В Windows он хранится в зашифрованном виде через DPAPI.</div></div></div></div>
<style>#openOriginalReceipt[hidden]{display:none!important}</style>
<div id="detailsModal" class="modal"><div class="modal-box"><div class="modal-title"><div class="detail-title-wrap"><span>Фискальный документ</span><span id="detailTypeChip" class="detail-type-chip">ФД</span></div><div class="detail-title-actions"><a id="openOriginalReceipt" class="btn mini primary detail-open-tab" target="_blank" rel="noopener noreferrer" hidden>Открыть оригинал чека</a><button id="openDetailTab" class="btn mini detail-open-tab detail-open-local" type="button" title="Карточка ФД в новой вкладке" aria-label="Карточка ФД в новой вкладке"><svg viewBox="0 0 20 20" aria-hidden="true"><path d="M11 3h6v6"></path><path d="M17 3 9.5 10.5"></path><path d="M15 11.5V16a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1V6a1 1 0 0 1 1-1h4.5"></path></svg></button><button class="close-x" title="Закрыть" aria-label="Закрыть" data-close="detailsModal">×</button></div></div><div class="modal-body"><div id="detailsGrid" class="details-grid"></div><details id="extraDetails" class="raw-details extra-details"><summary>Дополнительные данные ФД</summary><div id="extraDetailsGrid" class="details-grid"></div></details><details class="raw-details"><summary>Полный ответ API</summary><div class="raw-content"><div class="raw-actions"><button id="copyJson" class="btn mini">Копировать JSON</button></div><pre id="rawJson"></pre></div></details></div></div></div><div id="copyToast" class="copy-toast">Скопировано</div>
<div id="failuresModal" class="modal"><div class="modal-box"><div class="modal-title"><span id="failuresTitle">Что не удалось проверить</span> <button class="close-x" title="Закрыть" aria-label="Закрыть" data-close="failuresModal">×</button></div><div class="modal-body"><div id="failureSummary" style="margin-bottom:10px"></div><div id="failureList" class="failure-list"></div></div></div></div>

<div class="modal" id="loadSettingsModal">
<div class="modal-box" style="width:min(860px,97vw)">
<div class="modal-title"><b>Настройки</b><button class="close-x" data-close="loadSettingsModal" aria-label="Закрыть">×</button></div>
<div class="modal-body">
<section class="settings-section" id="settingsLoad"><h3>Нагрузка</h3>
<p id="loadProfileName" class="csv-note"></p>
<div class="load-preset-controls"><div class="field"><label for="loadPreset">Профиль</label><select class="select" id="loadPreset"></select></div>
<button type="button" id="loadPresetApply" class="btn mini" disabled>Применить профиль</button>
</div>
<p class="csv-note">«Максимальный» может заметно увеличить расход памяти. Выбор профиля заменяет ручные значения.</p>
<h4>Ручные параметры</h4>
<form id="loadSettingsForm"><div id="loadManualFields" class="advanced-grid"></div>
<p class="csv-note">Режим хранения относится к промежуточным ответам ОФД. Сохранённые документы всегда на диске. Если лимит промежуточной памяти исчерпан, ответы продолжают записываться на диск. Лимит не ограничивает общую память программы.</p>
<p class="csv-note">Предел нагрузки ограничивает одновременную обработку заданий. Число одновременных запросов к ЯОФД задаётся отдельно в расширенном фильтре запроса. Новые настройки действуют со следующего поиска или добора.</p>
<p id="loadSettingsMessage" role="status" class="csv-note"></p>
<button class="btn" type="submit" disabled>Сохранить ручные настройки</button></form></section>
<section class="settings-section" id="settingsHistory"><h3>Хранение истории</h3>
<p id="historyStorageInfo" role="status">Загрузка…</p>
<p class="csv-note">Автоматически хранятся текущий и предыдущий результаты запросов. Если вместе они занимают больше 5 ГБ, предыдущий удаляется. Текущий результат сохраняется полностью даже при объёме больше 5 ГБ. Кнопка ниже удаляет все результаты, включая текущий, и останавливает активный запрос.</p>
<button class="btn" id="clearHistoryBtn" type="button" disabled>Удалить все результаты запросов</button>
<p id="historySettingsMessage" role="status" class="csv-note"></p></section>
<section class="settings-section" id="settingsLogging"><h3>Логирование</h3>
<form id="logSettingsForm"><div class="field"><label for="logLimitMb">Лимит размера журнала на файл</label><select id="logLimitMb" class="select"></select></div>
<p class="csv-note">Сохраняются текущий журнал и два предыдущих. Новый лимит применяется к ним сразу.</p>
<button class="btn" type="submit" disabled>Сохранить лимит журнала</button><p id="logSettingsMessage" role="status" class="csv-note"></p></form></section>
</div></div></div>
<div id="csvImportModal" class="modal"><div class="modal-box" style="width:min(760px,96vw)"><div class="modal-title">Умный CSV-фильтр <button class="close-x" title="Закрыть" aria-label="Закрыть" data-close="csvImportModal">×</button></div><div class="modal-body">
<p id="csvDestination" class="csv-note"></p>
<p class="csv-note">Три колонки: type, completeness, data. Типы: РНМ, ЗН ККТ, ЗН ФН, ФД, ФПД, Смена, Название, Место установки, Адрес. Полнота: full / полное или partial / частичное. Разделитель колонок — ; или запятая; значения с разделителем заключай в кавычки. Ведущие нули сохраняются, значения не преобразуются в числа.</p>
<div class="csv-controls"><input id="csvFile" type="file" accept=".csv,text/csv"><button id="csvApplyBtn" class="btn primary" type="button" disabled>Добавить условия</button></div>
<div id="csvReport" class="csv-report" role="status">Выбери CSV-файл. Импорт не запускает запрос к ОФД.</div>
</div></div></div>
<div id="quickCardModal" class="modal">
  <div class="modal-box">
    <div class="modal-title"><b id="quickCardTitle"></b><button type="button" class="close-x" data-close="quickCardModal" aria-label="Закрыть">×</button></div>
    <div class="modal-body"><div id="quickCardBody" class="quick-card"></div></div>
  </div>
</div>
<script>
const $=id=>document.getElementById(id);
const TYPE_LABELS={registration:'Регистрация',reregistration:'Перерегистрация',close:'Закрытие ФН',ticket:'Кассовый чек',open_shift:'Открытие смены',close_shift:'Закрытие смены',receipt_correction:'Чек коррекции',bso:'БСО',bso_correction:'БСО коррекции'};
const CORE_TYPES=new Set(['registration','reregistration','close']);
const HEAVY_TYPES=new Set(['ticket','open_shift','close_shift','receipt_correction','bso','bso_correction']);
let apiTerms=[],resultTerms=[],allRows=[],filteredRows=[],lastResponse=null,currentPage=1,sortState={key:'date_sort',dir:'desc'},statusTimer=null,currentRaw=null,currentRawText='',currentDetailRow=null,currentDetailValues=[],requestedDetailOpened=false,keyState={active_id:null,profiles:[]},revealedKeys={};
let resultResetEpoch=0,filterResetEpoch=0,resultHidden=false,lastViewedDocument=null;
let totalRows=0,filteredCount=0,filteredTypeCounts={},pageRowLimit=1000,effectivePageSize=50,localPageGeneration=0,localPageController=null,detailLoadGeneration=0,detailController=null,currentDetailStoreId=null;
try{resultHidden=sessionStorage.getItem('yaofd:resultHidden')==='1'}catch(e){}
function setResultHidden(hidden){resultHidden=hidden;try{if(hidden)sessionStorage.setItem('yaofd:resultHidden','1');else sessionStorage.removeItem('yaofd:resultHidden')}catch(e){}}
function keyEyeIcon(visible){return visible?'<svg aria-hidden="true" viewBox="0 0 24 24"><path d="m3 3 18 18"/><path d="M10.6 6.2A10.9 10.9 0 0 1 12 6c6 0 9.5 6 9.5 6a15.5 15.5 0 0 1-3.1 3.7"/><path d="M6.4 6.4C3.9 8.2 2.5 12 2.5 12s3.5 6 9.5 6c1.2 0 2.3-.2 3.3-.6"/></svg>':'<svg aria-hidden="true" viewBox="0 0 24 24"><path d="M2.5 12s3.5-6 9.5-6 9.5 6 9.5 6-3.5 6-9.5 6-9.5-6-9.5-6Z"/><circle cx="12" cy="12" r="2.8"/></svg>'}
function esc(v){return String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function lc(v){return String(v??'').trim().toLowerCase()}
function contains(v,n){return !n||lc(v).includes(lc(n))}

// One shared palette for table, counts, checkbox labels and receipt.
const TYPE_COLORS={
  registration:'#2b2d42',reregistration:'#596579',close:'#a30320',
  ticket:'#27694f',open_shift:'#346c8c',close_shift:'#284452',
  receipt_correction:'#a04718',bso:'#806000',bso_correction:'#d90429',unknown:'#586975'
};
const DARK_TYPE_COLORS={
  registration:'#c6cef2',reregistration:'#b9c9de',close:'#ffa2af',
  ticket:'#9fdfbf',open_shift:'#a6d9fc',close_shift:'#b7dbe0',
  receipt_correction:'#ffc2a3',bso:'#f5d686',bso_correction:'#ff9ba5',unknown:'#bdcddd'
};
const CONDITION_LABELS={rnm:'РНМ',kkt:'ЗН ККТ',fn:'ЗН ФН',fd:'ФД',fpd:'ФПД',shift:'Смена',internal:'Название',retail:'Место установки',address:'Адрес'};
const DOCUMENT_QUERY_TYPES=new Set(['fd','fpd','shift']);
const CONDITION_ROW_FIELDS={rnm:'kkm_reg_id',kkt:'kkm_factory_number',fn:'fs_number',fd:'fd',fpd:'fpd',shift:'shift',internal:'kkm_internal_name',retail:'retail_place',address:'address'};
let apiConditions=[],resultConditions=[],csvPreview=null,csvReadGeneration=0,csvTargetPanel='';
function typeStyle(key){
  return '--type-light:'+(TYPE_COLORS[key]||TYPE_COLORS.unknown)+';--type-dark:'+(DARK_TYPE_COLORS[key]||DARK_TYPE_COLORS.unknown);
}
function conditionIdentity(c){return [c.type,c.completeness,c.type==='fpd'?c.data:lc(c.data)].join('\u0000')}
function typedConditionMatches(value,c){
  if(value==null)return false;
  const actual=c.type==='fpd'?String(value).trim():lc(value),wanted=c.type==='fpd'?c.data:lc(c.data);
  return c.completeness==='full'?actual===wanted:actual.includes(wanted);
}
function splitTerms(value){return String(value).split(';').map(x=>x.trim()).filter(Boolean)}
function normalizedCsvWord(value){return lc(value).replace(/[ _-]+/g,' ')}
function csvCondition(type,completeness,data){
  const types={'рнм':'rnm','rnm':'rnm','зн ккт':'kkt','kkt':'kkt','зн фн':'fn','fn':'fn','фд':'fd','fd':'fd','фпд':'fpd','fpd':'fpd','смена':'shift','shift':'shift','название':'internal','наименование':'internal','внутреннее имя':'internal','внутреннее имя в офд':'internal','internal':'internal','место установки':'retail','retail':'retail','адрес':'address','address':'address'};
  const modes={'полное':'full','полное значение':'full','полный':'full','full':'full','exact':'full','частичное':'partial','частичное значение':'partial','частичный':'partial','partial':'partial','fragment':'partial'};
  const typeKey=normalizedCsvWord(type),modeKey=normalizedCsvWord(completeness);
  const kind=Object.hasOwn(types,typeKey)?types[typeKey]:null,mode=Object.hasOwn(modes,modeKey)?modes[modeKey]:null,value=String(data??'').trim();
  if(!kind)return {error:'type — неизвестный тип идентификатора: '+String(type)};
  if(!mode)return {error:'completeness — укажи полное/full или частичное/partial'};
  if(!value)return {error:'data — пустое значение'};
  return {condition:{type:kind,completeness:mode,data:value}};
}
function parseCsvRows(text,delimiter){
  // Quoted separators, escaped quotes and multiline values; line = physical CSV line.
  const rows=[];let cells=[],field='',quoted=false,closed=false,line=1,start=1,error='';
  const pushField=()=>{cells.push(field);field='';closed=false};
  const pushRow=()=>{pushField();if(cells.length>1||cells.some(x=>x.trim())||error)rows.push({line:start,cells,error});cells=[];error='';start=line+1};
  for(let i=0;i<text.length;i++){
    const ch=text[i];
    if(quoted){
      if(ch==='"'){if(text[i+1]==='"'){field+='"';i++}else{quoted=false;closed=true}}
      else{field+=ch;if(ch==='\n')line++;else if(ch==='\r'&&text[i+1]!=='\n')line++}
      continue;
    }
    if(ch===delimiter){pushField();continue}
    if(ch==='\r'||ch==='\n'){pushRow();if(ch==='\r'&&text[i+1]==='\n')i++;line++;continue}
    if(ch==='"'){
      if(!field.trim()&&!closed){field='';quoted=true}
      else{error='кавычка внутри незаключённого в кавычки значения';field+=ch}
      continue;
    }
    if(closed){if(ch.trim())error='текст после закрывающей кавычки';else continue}
    field+=ch;
  }
  if(quoted)error='незакрытая кавычка';
  if(field||cells.length||error)pushRow();
  return rows;
}
function parseConditionsCsv(input){
  const text=String(input).replace(/^\uFEFF/,'');
  const attempts=[';',','].map(d=>parseCsvRows(text,d));
  const validHeader=rows=>rows.length&&!rows[0].error&&rows[0].cells.length===3&&['type','completeness','data'].every(k=>rows[0].cells.map(lc).includes(k));
  const rows=attempts.find(validHeader);
  if(!rows)return {conditions:[],errors:['Строка 1: ожидается заголовок type;completeness;data (или колонки через запятую).'],duplicates:0,total:0};
  const header=rows[0].cells.map(lc),conditions=[],errors=[],seen=new Set();let duplicates=0;
  if(rows.length>10001)return {conditions:[],errors:['Файл содержит более 10 000 строк. Раздели его на несколько файлов.'],duplicates:0,total:rows.length-1};
  for(const row of rows.slice(1)){
    if(row.error||row.cells.length!==3){errors.push('Строка '+row.line+': '+(row.error||'ожидаются ровно три колонки'));continue}
    const get=k=>row.cells[header.indexOf(k)],parsed=csvCondition(get('type'),get('completeness'),get('data'));
    if(parsed.error){errors.push('Строка '+row.line+': '+parsed.error);continue}
    const id=conditionIdentity(parsed.condition);
    if(seen.has(id)){duplicates++;continue}
    seen.add(id);conditions.push(parsed.condition);
  }
  return {conditions,errors,duplicates,total:rows.length-1};
}
function showCsvReport(message){$('csvReport').textContent=message}
let loadSettingsData=null,historyRefreshTimer=null;
function applyLoadSettingsView(data){
  loadSettingsData=data;const p=data.profile;
  $('loadProfileName').textContent=p.name+(p.manual_modified?' — изменён вручную':' — значения пресета');
  $('loadPreset').innerHTML=Object.entries(data.profiles).map(([key,value])=>`<option value="${esc(key)}">${esc(value.name)}</option>`).join('');$('loadPreset').value=p.key;
  $('loadManualFields').innerHTML=Object.entries(data.labels).map(([key,label])=>{
    const id='load_'+key;
    const input=key==='storage_mode'?`<select class="select" id="${id}" name="${key}">${Object.entries(data.storage_modes).map(([value,title])=>`<option value="${value}" ${p[key]===value?'selected':''}>${esc(title)}</option>`).join('')}</select>`:`<input class="input" id="${id}" name="${key}" type="number" required min="${data.ranges[key][0]}" max="${data.ranges[key][1]}" step="1" value="${p[key]}">`;
    return `<div class="field"><label for="${id}">${esc(label)}</label>${input}</div>`;
  }).join('');
  $('logLimitMb').innerHTML=data.log_limits_mb.map(value=>`<option value="${value}">${value} МБ</option>`).join('');$('logLimitMb').value=String(data.log_limit_mb);
  $('loadPresetApply').disabled=false;
  document.querySelectorAll('#loadSettingsForm button[type="submit"],#logSettingsForm button[type="submit"]').forEach(button=>button.disabled=false);
  pageRowLimit=p.page_rows;configurePageSizeOptions();
}
async function openLoadSettings(field='all'){
  openModal('loadSettingsModal');$('loadSettingsMessage').textContent='Загрузка…';
  clearInterval(historyRefreshTimer);refreshHistoryInfo();historyRefreshTimer=setInterval(refreshHistoryInfo,4000);
  try{const response=await fetch('/api/load-settings');if(!response.ok)throw new Error('Не удалось загрузить настройки');applyLoadSettingsView(await response.json());$('loadSettingsMessage').textContent='';if(field!=='all'&&$('loadSettingsModal').classList.contains('show'))document.getElementById('load_'+field)?.focus()}catch(e){$('loadSettingsMessage').textContent=e.message}
}
async function saveLoadSettings(payload){
  $('loadSettingsMessage').textContent='Сохранение…';
  try{const response=await fetch('/api/load-settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});const data=await response.json();if(!response.ok)throw new Error(typeof data.detail==='string'?data.detail:'Проверь введённые значения');applyLoadSettingsView(data);$('loadSettingsMessage').textContent='Сохранено. Активный поиск продолжает работу с прежними настройками.'}catch(e){$('loadSettingsMessage').textContent=e.message}
}
$('loadSettingsForm').onsubmit=e=>{e.preventDefault();const values={};for(const key of Object.keys(loadSettingsData.labels)){const value=$('load_'+key).value;values[key]=key==='storage_mode'?value:Number(value)}saveLoadSettings({values})};
$('loadPresetApply').onclick=()=>saveLoadSettings({profile:$('loadPreset').value});
function applyHistoryInfo(data){
  applyHistoryRevision(data.history_revision);
  const size=data.used_bytes>0&&data.used_gb<0.001?'<0,001':Number(data.used_gb).toLocaleString('ru-RU',{maximumFractionDigits:3});
  $('historyStorageInfo').textContent='Сейчас занято: '+size+' ГБ, результатов запросов: '+data.snapshots;
  historyBusy=!!data.clearing;$('clearHistoryBtn').disabled=historyBusy||historyClearing;
  if(data.clearing)$('historySettingsMessage').textContent='Удаление всех результатов запросов…';
  else if(data.busy)$('historySettingsMessage').textContent='При очистке активный запрос будет остановлен, его промежуточные данные будут удалены.';
  else if(data.pending_deletions)$('historySettingsMessage').textContent='Удаление части файлов отложено. Заверши просмотр или экспорт либо повтори очистку.';
  else if(!historyClearing)$('historySettingsMessage').textContent='';
}
let historyClearing=false,historyBusy=true;
async function refreshHistoryInfo(){
  if(!$('loadSettingsModal').classList.contains('show'))return;
  try{const response=await fetch('/api/history',{cache:'no-store'});const data=await response.json();if(!response.ok)throw new Error(data.detail||'Не удалось прочитать размер истории');applyHistoryInfo(data)}catch(e){$('historySettingsMessage').textContent=e.message;$('clearHistoryBtn').disabled=true}
}
$('clearHistoryBtn').onclick=async()=>{
  if(historyClearing||!confirm('Удалить все результаты запросов?\n\nТекущий результат тоже будет удалён. Активный запрос будет остановлен. Восстановить удалённые результаты нельзя.'))return;
  historyClearing=true;$('clearHistoryBtn').disabled=true;$('historySettingsMessage').textContent='Удаление истории…';
  try{const response=await fetch('/api/history/clear',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({confirmed:true})});const data=await response.json();if(!response.ok)throw new Error(data.detail||'Не удалось очистить историю');applyHistoryInfo(data);$('historySettingsMessage').textContent=data.message}catch(e){$('historySettingsMessage').textContent=e.message}finally{historyClearing=false;$('clearHistoryBtn').disabled=historyBusy}
};
$('settingsBtn').onclick=()=>openLoadSettings();
$('logSettingsForm').onsubmit=async e=>{
  e.preventDefault();$('logSettingsMessage').textContent='Сохранение…';
  try{const response=await fetch('/api/load-settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({log_limit_mb:Number($('logLimitMb').value)})});const data=await response.json();if(!response.ok)throw new Error(typeof data.detail==='string'?data.detail:'Проверь значение лимита');loadSettingsData.log_limit_mb=data.log_limit_mb;$('logLimitMb').value=String(data.log_limit_mb);$('logSettingsMessage').textContent='Лимит журнала сохранён.'}catch(e){$('logSettingsMessage').textContent=e.message}
};
function refreshCsvApply(){$('csvApplyBtn').disabled=!csvPreview?.conditions.length||!csvTargetPanel}
async function readCsvFile(){
  const generation=++csvReadGeneration,file=$('csvFile').files?.[0];csvPreview=null;refreshCsvApply();
  if(!file)return;
  if(file.size>2*1024*1024){showCsvReport('Файл больше 2 МБ. Раздели его на несколько файлов.');return}
  showCsvReport('Читаю файл…');
  try{
    const bytes=await file.arrayBuffer();let text,encoding='UTF-8';
    try{text=new TextDecoder('utf-8',{fatal:true}).decode(bytes)}catch(e){text=new TextDecoder('windows-1251',{fatal:true}).decode(bytes);encoding='Windows-1251'}
    if(generation!==csvReadGeneration)return;
    csvPreview=parseConditionsCsv(text);
    showCsvReport('Кодировка: '+encoding+'. Строк: '+csvPreview.total+'. Допустимых условий: '+csvPreview.conditions.length+'. Дублей: '+csvPreview.duplicates+'. Пропущено с ошибками: '+csvPreview.errors.length+'.\n'+csvPreview.errors.join('\n'));
    refreshCsvApply();
  }catch(e){if(generation===csvReadGeneration)showCsvReport('Не удалось прочитать файл: '+e.message)}
}
function importCsvConditions(){
  const target=csvTargetPanel;
  if(!['api','result','quick'].includes(target)||!csvPreview?.conditions.length){showCsvReport('Открой CSV-фильтр нужной панели и выбери корректный файл.');return}
  if(target==='quick'&&csvPreview.conditions.some(c=>DOCUMENT_QUERY_TYPES.has(c.type))){
    showCsvReport('Для поиска отчётов используйте условия по ККТ. Уберите из CSV колонки условий ФД, ФПД или смены.');return;
  }
  if(target==='quick'){
    const seen=new Set(quickConditions.map(conditionIdentity));
    for(const c of csvPreview.conditions){
      const id=conditionIdentity(c);
      if(!seen.has(id)){quickConditions.push(c);seen.add(id)}
    }
    renderQuickTokens();closeModal('csvImportModal');return;
  }
  const destination=target==='api'?apiConditions:resultConditions,seen=new Set(destination.map(conditionIdentity));let added=0,duplicates=csvPreview.duplicates;
  for(const c of csvPreview.conditions){const id=conditionIdentity(c);if(seen.has(id)){duplicates++;continue}destination.push({...c});seen.add(id);added++}
  renderTokens(target);
  // Import never calls 1-OFD. The API panel runs only on Запросить; result filtering uses localhost.
  if(target==='api')updateApiSummary();else applyClientFilters();
  showCsvReport('Назначение: '+(target==='api'?'верхняя панель (запрос ещё не запущен)':'нижняя панель (без обращения к ОФД)')+'.\nДобавлено: '+added+'. Дублей: '+duplicates+'. Пропущено с ошибками: '+csvPreview.errors.length+'.\n'+csvPreview.errors.join('\n'));
  csvPreview=null;refreshCsvApply();
}

function compactOrganizationName(value){
  const name=String(value??'').trim();
  const forms=[
    ['федеральное государственное унитарное предприятие','ФГУП'],
    ['общество с ограниченной ответственностью','ООО'],
    ['общество с дополнительной ответственностью','ОДО'],
    ['публичное акционерное общество','ПАО'],
    ['непубличное акционерное общество','НАО'],
    ['открытое акционерное общество','ОАО'],
    ['закрытое акционерное общество','ЗАО'],
    ['акционерное общество','АО'],
    ['индивидуальный предприниматель','ИП'],
    ['государственное унитарное предприятие','ГУП'],
    ['муниципальное унитарное предприятие','МУП'],
    ['автономная некоммерческая организация','АНО']
  ];
  for(const [full,short] of forms){
    // Match only a whole legal form at the beginning, including multiple spaces.
    const pattern=new RegExp('^'+full.split(' ').join('\\s+')+'(?=$|[\\s«"\'])','i');
    const match=name.match(pattern);
    if(match)return short+(name.slice(match[0].length).trim()?' '+name.slice(match[0].length).trim():'');
  }
  return name;
}
function renderKeys(){
  const list=$('keyList'),profiles=keyState.profiles||[];
  if(!profiles.length){list.innerHTML='<div class="key-empty">Сохранённых API-токенов пока нет.</div>'}
  else{list.innerHTML=profiles.map(p=>{const revealed=revealedKeys[p.id];const secret=revealed?esc(revealed):`••••${esc(p.last4||'')}`;return `<div class="key-row"><div class="key-main"><b>${esc(p.name||'API-токен')}</b><div class="key-secret-line"><span class="key-secret-value">${secret} ${p.active?'• используется сейчас':''}</span><button class="key-reveal" data-id="${esc(p.id)}" title="Показать / скрыть API-токен">${keyEyeIcon(!!revealed)}</button></div></div><div class="key-actions">${p.active?'<span class="version-chip">Активен</span>':`<button class="btn mini key-select" data-id="${esc(p.id)}">Выбрать</button>`}<button class="btn mini key-delete" data-id="${esc(p.id)}">Удалить</button></div></div>`}).join('')}
  const active=profiles.find(p=>p.active);
  $('apiKeyBtn').textContent=active?`API: ${compactOrganizationName(active.name)} ••••${active.last4}`:'API-токен';
  $('apiKeyBtn').title=active?String(active.name||'API-токен'):'API-токен';
  $('apiKeyBtn').classList.toggle('active',!!active);
}
async function loadKeys(openIfMissing=false){
  try{keyState=await fetch('/api/keys').then(r=>r.json());renderKeys();if(openIfMissing&&!(keyState.profiles||[]).some(p=>p.active))openModal('keyModal')}catch(e){}
}
async function toggleRevealKey(id){
  if(revealedKeys[id]){delete revealedKeys[id];renderKeys();return}
  try{const res=await fetch('/api/keys/'+encodeURIComponent(id)+'/reveal');const data=await res.json();if(!res.ok)throw new Error(data.detail||'Не удалось показать ключ');revealedKeys[id]=data.api_key||'';renderKeys();setTimeout(()=>{if(revealedKeys[id]){delete revealedKeys[id];renderKeys()}},30000)}
  catch(e){alert(e.message)}
}
function apiTokenInputError(token){
  if(!token)return 'Вставьте API-токен';
  if(/^(bearer\s|ofdapitoken:)/i.test(token))return 'Вставьте только значение токена, без Bearer или Ofdapitoken:';
  if(/[^\x21-\x7e]/.test(token))return 'Внутри токена есть пробел, перенос строки или недопустимый символ. Скопируйте токен целиком из Профиль → API.';
  return '';
}
function updateApiTokenLength(){
  const token=$('newApiKey').value.trim(),message=token?apiTokenInputError(token):'';
  $('apiTokenLength').textContent=`Введено символов: ${token.length}`+(message?' · '+message:'');
  $('apiTokenLength').classList.toggle('invalid',!!message);
}
$('newApiKey').addEventListener('input',updateApiTokenLength);
async function addApiKey(){
  const key=$('newApiKey').value.trim(),err=$('keyError');err.classList.remove('show');const inputError=apiTokenInputError(key);if(inputError){err.textContent=inputError;err.classList.add('show');return}
  $('addApiKeyBtn').disabled=true;$('addApiKeyBtn').textContent='Проверяю…';
  try{const res=await fetch('/api/keys/add',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({api_key:key})});const data=await res.json();if(!res.ok)throw new Error(data.detail||'Не удалось сохранить ключ');keyState=data;$('newApiKey').value='';updateApiTokenLength();$('newApiKey').type='password';$('toggleApiKey').classList.remove('visible');renderKeys();closeModal('keyModal')}
  catch(e){err.textContent=e.message;err.classList.add('show')}
  finally{$('addApiKeyBtn').disabled=false;$('addApiKeyBtn').textContent='Проверить и сохранить'}
}
async function selectKey(id){const res=await fetch('/api/keys/select',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({profile_id:id})});const data=await res.json();if(!res.ok){alert(data.detail||'Не удалось выбрать ключ');return}keyState=data;renderKeys();closeModal('keyModal')}
async function deleteKey(id){if(!confirm('Удалить сохранённый API-токен с этого компьютера?'))return;const res=await fetch('/api/keys/'+encodeURIComponent(id),{method:'DELETE'});keyState=await res.json();renderKeys()}
function hasActiveKey(){return (keyState.profiles||[]).some(p=>p.active)}
function selected(selector){return [...document.querySelectorAll(selector)].filter(x=>x.checked).map(x=>x.value)}
function configurePageSizeOptions(){
  for(const option of $('pageSize').options){option.disabled=option.value!=='all'&&Number(option.value)>pageRowLimit;if(option.value==='all')option.textContent=String(pageRowLimit)}
  if($('pageSize').value!=='all'&&Number($('pageSize').value)>pageRowLimit)$('pageSize').value='all';
}
function pageSizeValue(){const raw=$('pageSize').value;return Math.min(raw==='all'?pageRowLimit:Number(raw),pageRowLimit)}
function setChecks(selector,mode){document.querySelectorAll(selector).forEach(x=>x.checked=mode==='all'||(mode==='core'&&CORE_TYPES.has(x.value)));if(selector==='.apiDocType')updateApiSummary()}
function toggleAdvanced(panelId,btnId){const p=$(panelId),b=$(btnId),open=p.classList.toggle('open');b.classList.toggle('open',open);b.setAttribute('aria-expanded',String(open))}
function renderTokens(kind){
  const terms=kind==='api'?apiTerms:resultTerms,conditions=kind==='api'?apiConditions:resultConditions,box=$(kind==='api'?'apiTokens':'resultTokens');
  const chip=(text,index,typed)=>'<div class="token"><span title="'+esc(text)+'">'+esc(text)+'</span><button data-kind="'+kind+'" data-typed="'+typed+'" data-index="'+index+'" title="Удалить">×</button></div>';
  box.innerHTML=terms.map((t,i)=>chip(t,i,'no')).join('')+conditions.map((c,i)=>chip(CONDITION_LABELS[c.type]+' '+(c.completeness==='full'?'=':'содержит')+' '+c.data,i,'yes')).join('');
}
function addToken(kind){
  const input=$(kind==='api'?'apiTokenInput':'resultTokenInput'),terms=kind==='api'?apiTerms:resultTerms,seen=new Set(terms.map(lc));
  for(const value of splitTerms(input.value)){if(!seen.has(lc(value))){terms.push(value);seen.add(lc(value))}}
  input.value='';renderTokens(kind);if(kind==='api')updateApiSummary();else applyClientFilters();
}
document.addEventListener('click',e=>{const b=e.target.closest('.token button');if(!b)return;const typed=b.dataset.typed==='yes',arr=b.dataset.kind==='api'?(typed?apiConditions:apiTerms):(typed?resultConditions:resultTerms);arr.splice(Number(b.dataset.index),1);renderTokens(b.dataset.kind);if(b.dataset.kind==='api')updateApiSummary();else applyClientFilters()});
function bindTokenInput(kind){const input=$(kind==='api'?'apiTokenInput':'resultTokenInput');input.addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();addToken(kind)}});$(kind==='api'?'apiTokenAdd':'resultTokenAdd').onclick=()=>addToken(kind)}
function updateApiSummary(){const types=selected('.apiDocType'),statuses=selected('.apiStatus');const parts=[];parts.push(types.length===3&&types.every(x=>CORE_TYPES.has(x))?'основные типы':`${types.length} типов ФД`);parts.push(`${$('timeFrom').value||'00:00'}–${$('timeTo').value||'23:59'}`);if(apiTerms.length+apiConditions.length)parts.push(`быстрых условий: ${apiTerms.length+apiConditions.length}`);if($('qRnm').value.trim())parts.push('РНМ');if($('qKkt').value.trim())parts.push('ЗН ККТ');if($('qFn').value.trim())parts.push('ЗН ФН');if($('qInternal').value.trim()||$('qRetail').value.trim()||$('qAddress').value.trim())parts.push('имя / место / адрес');if($('qShift').value.trim())parts.push(`смена ${$('qShift').value.trim()}`);if(statuses.length)parts.push(`статусы ФНС: ${statuses.join(', ')}`);$('apiFilterSummary').textContent=parts.join(' • ')}
function apiPayload(){return{date_from:$('dateFrom').value,date_to:$('dateTo').value,time_from:$('timeFrom').value||'00:00',time_to:$('timeTo').value||'23:59',refresh_kkt:$('qRefresh').checked,load_kkt_names:$('qLoadNames').checked,load_fns_data:$('qFullData').checked,ya_api_parallelism:Number($('qApiParallelism').value),document_types:selected('.apiDocType'),query_terms:[...apiTerms],query_conditions:apiConditions.map(c=>({...c})),rnm:$('qRnm').value.trim(),kkt_factory_number:$('qKkt').value.trim(),fs_number:$('qFn').value.trim(),internal_name:$('qInternal').value.trim(),retail_place:$('qRetail').value.trim(),address:$('qAddress').value.trim(),shift_num:$('qShift').value.trim(),irkkt_statuses:selected('.apiStatus')}}
function apiIsTargeted(p){return p.rnm||p.kkt_factory_number||p.fs_number||p.internal_name||p.retail_place||p.address||(!(p.query_conditions||[]).some(c=>DOCUMENT_QUERY_TYPES.has(c.type))&&(p.query_terms.length||(p.query_conditions||[]).length))}
function clearSearchError(){$('searchError').hidden=true;$('searchErrorDetails').textContent=''}
function showSearchError(message){
  const text=String(message||'Не удалось выполнить запрос'),inventory=text.includes('Не удалось получить список ФН');
  $('searchErrorTitle').textContent=inventory?'Не удалось получить список ФН':'Запрос не выполнен';
  $('searchErrorText').textContent=inventory?'ЯОФД не вернул полный список фискальных накопителей. Документы не запрашивались. Можно повторить запрос или указать полный ФН в расширенных настройках. Ранее загруженные результаты сохранены.':'Повторите запрос после устранения ошибки. Ранее загруженные результаты сохранены.';
  $('searchErrorDetails').textContent=text;$('searchError').hidden=false;
}
function setBusyUi(busy){$('quickSubmit').disabled=busy;$('repeatSearchError').disabled=busy;$('searchBtn').disabled=busy;$('retryBtn').disabled=busy;$('stopSearchBtn').disabled=!busy;$('statusbar').classList.toggle('running',busy);if(busy)$('statusbar').classList.add('show')}
async function fetchSession(){
  const res=await fetch('/api/session',{cache:'no-store'});if(!res.ok)throw new Error('Не удалось получить состояние запроса');
  const data=await res.json();applyHistoryRevision(data.status?.history_revision);pageRowLimit=data.load_profile?.page_rows||1000;
  configurePageSizeOptions();
  return data;
}
function applyRequestToUi(p){if(!p)return;if(p.date_from)$('dateFrom').value=p.date_from;if(p.date_to)$('dateTo').value=p.date_to;$('timeFrom').value=p.time_from||'00:00';$('timeTo').value=p.time_to||'23:59';apiTerms=Array.isArray(p.query_terms)?[...p.query_terms]:[];apiConditions=Array.isArray(p.query_conditions)?p.query_conditions.map(c=>({...c})):[];renderTokens('api');$('qRnm').value=p.rnm||'';$('qKkt').value=p.kkt_factory_number||'';$('qFn').value=p.fs_number||'';$('qInternal').value=p.internal_name||'';$('qRetail').value=p.retail_place||'';$('qAddress').value=p.address||'';$('qShift').value=p.shift_num||'';$('qRefresh').checked=!!p.refresh_kkt;$('qLoadNames').checked=!!p.load_kkt_names;$('qFullData').checked=!!p.load_fns_data;$('qApiParallelism').value=String(p.ya_api_parallelism||16);const types=new Set(p.document_types||[]);document.querySelectorAll('.apiDocType').forEach(x=>x.checked=types.has(x.value));const statuses=new Set(p.irkkt_statuses||[]);document.querySelectorAll('.apiStatus').forEach(x=>x.checked=statuses.has(x.value));updateApiSummary()}
async function fetchStatus(){
  const revision=themeRevision;
  const response=await fetch('/api/status',{cache:'no-store'});
  if(!response.ok)throw new Error('Не удалось получить состояние запроса');
  const status=await response.json();
  applyHistoryRevision(status.history_revision);
  if(!themeSaving&&revision===themeRevision)applyTheme(status.theme);
  return status;
}
async function pollStatus(){try{const s=await fetchStatus();if(s.running&&s.found>=100000&&!resultHidden)$('memoryWarning').style.display='block';const pct=s.total?Math.min(100,Math.round(s.done/s.total*100)):0;$('progressBar').style.width=pct+'%';$('statusText').textContent=`${s.stage}: ${s.done}/${s.total} • найдено ${s.found} • неудачных ${s.errors}`+(s.api_wait?` • ожидание ЯОФД ${Math.floor(s.api_wait.elapsed)}/${s.api_wait.timeout} с (${s.api_wait.endpoint.split('/').pop()})`:'')+(s.running&&s.api_transport?` • API: ${s.api_transport.active}/${s.api_transport.parallelism}`+(s.api_transport.busy_responses?' • лимит снижен после «поток занят»':''):'')+(s.message?' • '+s.message:'');return s}catch(e){return null}}
let batchProgressKey='',activeBatchId=null;
function renderBatchProgress(batch,running=false){
  const panel=$('batchProgress');
  panel.hidden=!batch;
  const key=JSON.stringify([batch,running]);
  if(batchProgressKey===key)return;
  batchProgressKey=key;
  const previousId=activeBatchId;
  activeBatchId=batch?.id||null;
  if(!batch)return;
  if(previousId!==activeBatchId){panel.open=true;$('batchActionError').hidden=true}
  const stages=batch.stages,completed=stages.filter(s=>s.phase==='completed').length;
  const active=stages.find(s=>s.phase==='running');
  const skipped=stages.filter(s=>s.phase==='skipped').length;
  const summary=`· готово ${completed} из ${stages.length}`+
    (running&&active?` · загружается этап ${active.id}`:'')+(skipped?` · пропущено ${skipped}`:'');
  if($('batchSummary').textContent!==summary)$('batchSummary').textContent=summary;
  const focused=document.activeElement?.dataset.skipStage;
  const labels={pending:'Ожидает',running:'Загружается',completed:'Готово',skipped:'Пропущен',failed:'Ошибка',cancelled:'Остановлен'};
  const date=value=>value.split('-').reverse().join('.');
  $('batchStages').innerHTML=stages.map(stage=>{
    const phase=!running&&['pending','running'].includes(stage.phase)?'cancelled':stage.phase;
    const period=`${date(stage.from)} — ${date(stage.to)}`;
    return `<li class="batch-stage" data-phase="${phase}"><span>${stage.id}. ${esc(period)}</span><span class="batch-phase">${labels[phase]}</span>`+
      (running&&phase==='pending'?`<button type="button" class="btn mini" data-skip-stage="${stage.id}" aria-label="Пропустить этап ${stage.id} (${esc(period)})">Пропустить</button>`:'')+'</li>';
  }).join('');
  if(focused)($('batchStages').querySelector(`[data-skip-stage="${Number(focused)}"]`)||panel.querySelector('summary')).focus({preventScroll:true});
}
let themeRevision=0,themeSaving=false,themeTimer;
function applyTheme(theme){
  if(theme!=='light'&&theme!=='dark')return;
  const root=document.documentElement;
  $('themeToggle').setAttribute('aria-checked',String(theme==='dark'));
  if(root.dataset.theme===theme)return;
  clearTimeout(themeTimer);
  root.classList.add('theme-changing');
  // Capture the current palette before changing the custom properties.
  void getComputedStyle(document.body).backgroundColor;
  root.dataset.theme=theme;
  themeTimer=setTimeout(()=>root.classList.remove('theme-changing'),300);
}
applyTheme(document.documentElement.dataset.theme);
$('themeToggle').addEventListener('click',async()=>{
  const button=$('themeToggle'),previous=document.documentElement.dataset.theme;
  const next=previous==='dark'?'light':'dark';
  if(themeSaving)return;
  themeRevision++;themeSaving=true;
  applyTheme(next);
  try{
    const response=await fetch('/api/theme',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({theme:next})});
    if(!response.ok)throw new Error('Не удалось сохранить тему');
  }catch(error){applyTheme(previous);showCopyToast(error.message)}
  finally{themeSaving=false}
});
$('batchStages').addEventListener('click',async event=>{
  const button=event.target.closest('[data-skip-stage]');
  if(!button||!activeBatchId)return;
  const id=activeBatchId,error=$('batchActionError');
  button.disabled=true;error.hidden=true;
  try{
    const response=await fetch(`/api/search/${id}/skip/${button.dataset.skipStage}`,{method:'POST'});
    const data=await response.json();
    if(!response.ok)throw new Error(data.detail||'Не удалось пропустить этап');
    if(activeBatchId===id&&statusTimer)renderBatchProgress(data,true);
  }catch(e){if(activeBatchId===id){error.textContent=e.message;error.hidden=false}}
  finally{button.disabled=false}
});
async function watchSearch(resetLocalOnFinish=true,{resultEpoch=resultResetEpoch,filtersEpoch=filterResetEpoch,reveal=false}={}){
  if(statusTimer)clearInterval(statusTimer);setBusyUi(true);let finishing=false,polling=false;
  const tick=async()=>{
    if(finishing||polling)return;polling=true;
    try{
      const s=await pollStatus();if(!s)return;
      renderBatchProgress(s.batch||lastResponse?.batch,s.running&&!s.cancelled&&!!s.batch);
      if(s.running&&(!s.batch||s.published_batch_id!==s.batch.id||s.store_id===lastResponse?.store_id||resultEpoch!==resultResetEpoch))return;
      if(s.running){
        const session=await fetchSession();
        const data=session.result;
        if(resultEpoch===resultResetEpoch&&data?.batch?.id===s.batch.id&&data.store_id!==lastResponse?.store_id){
          const first=lastResponse?.batch?.id!==data.batch.id;
          if(reveal)setResultHidden(false);
          acceptResponse(data,first&&resetLocalOnFinish&&filtersEpoch===filterResetEpoch);
        }
        return;
      }
      finishing=true;if(statusTimer){clearInterval(statusTimer);statusTimer=null}
      try{
        const session=await fetchSession();
        if(session.result&&resultEpoch===resultResetEpoch){
          const batchResult=s.batch?.id&&session.result.batch?.id===s.batch.id;
          const newStore=lastResponse?.store_id!==session.result.store_id;
          if(reveal&&(batchResult||(!s.error&&!s.cancelled&&s.stage==='Готово')))setResultHidden(false);
          if(newStore)acceptResponse(session.result,resetLocalOnFinish&&filtersEpoch===filterResetEpoch&&
            (!batchResult||lastResponse?.batch?.id!==s.batch.id));
          else if(lastResponse){
            lastResponse=session.result;updateCompleteness(lastResponse);
          }
        }
        if(s.error)showSearchError(s.message||s.error);
      }catch(e){console.error(e)}finally{setBusyUi(false);setTimeout(()=>{if(!$('searchBtn').disabled)$('statusbar').classList.remove('show')},1200)}
    }catch(e){console.debug('Не удалось получить новый этап запроса',e)}finally{polling=false}
  };
  statusTimer=setInterval(tick,650);await tick();
}
async function doSearch(){if(!hasActiveKey()){openModal('keyModal');return}const p=apiPayload();if(!p.date_from||!p.date_to){alert('Укажи обе даты');return}if(!p.document_types.length){alert('Выбери хотя бы один тип документа');return}if(p.document_types.some(x=>HEAVY_TYPES.has(x))&&!apiIsTargeted(p)){if(!confirm('Выбраны кассовые чеки/смены по всему парку. Объём данных может быть очень большим. Продолжить?'))return}if(p.query_conditions.some(c=>DOCUMENT_QUERY_TYPES.has(c.type))&&!confirm('Условия ФД, ФПД или смены проверяются после загрузки документов: API ЯОФД не позволяет найти их по каталогу ККТ. Без расширенного отбора ККТ запрос охватит весь парк и может быть объёмным. Продолжить?'))return;const watchOptions={resultEpoch:resultResetEpoch,filtersEpoch:filterResetEpoch,reveal:true};clearSearchError();setBusyUi(true);$('statusText').textContent='Запуск…';$('progressBar').style.width='0%';try{const res=await fetch('/api/search',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(p)});const data=await res.json();if(!res.ok)throw new Error(data.detail||'Ошибка поиска');await watchSearch(true,watchOptions)}catch(e){setBusyUi(false);$('statusbar').classList.remove('show');showSearchError(e.message)}}
async function stopSearch(){const btn=$('stopSearchBtn');btn.disabled=true;$('statusText').textContent='Останавливаю запрос…';try{const res=await fetch('/api/stop-search',{method:'POST'});const data=await res.json();if(!res.ok)throw new Error(data.detail||'Не удалось остановить запрос');if(!data.stopping)$('statusText').textContent=data.message||'Активного запроса нет'}catch(e){btn.disabled=false;alert(e.message)}}
async function restoreSession(){
  const resultEpoch=resultResetEpoch,filtersEpoch=filterResetEpoch;
  try{
    const session=await fetchSession();
    if(session.result&&resultEpoch===resultResetEpoch)acceptResponse(session.result,filtersEpoch===filterResetEpoch);
    if(session.request&&filtersEpoch===filterResetEpoch)applyRequestToUi(session.request);
    const s=session.status||{};renderBatchProgress(s.batch||lastResponse?.batch,s.running&&!s.cancelled&&!!s.batch);
    if(s.error&&!s.running)showSearchError(s.message||s.error);if(s.running){$('statusText').textContent='Восстановлен активный запрос…';await watchSearch(true,{resultEpoch,filtersEpoch})}
  }catch(e){console.error('Не удалось восстановить состояние',e)}
}
async function restoreLastResult(){
  const resultEpoch=resultResetEpoch,button=$('restoreLastResultBtn');button.disabled=true;
  try{
    const session=await fetchSession();if(resultEpoch!==resultResetEpoch)return;
    if(!session.result){alert('Сохранённого результата пока нет');return}
    setResultHidden(false);acceptResponse(session.result,false);
  }catch(e){alert(e.message)}finally{button.disabled=false}
}
// Old saved results remain readable; counts describe checks, never missing documents.
function failureInfo(data){
  const c=data.completeness||{},failed=c.failed_queries||0,items=data.failed_queries||[],groups=data.access_denied_groups||[];
  const denied=data.access_denied_query_count??(data.request_failure_count!=null?failed-data.request_failure_count:items.filter(x=>x.error_code==='access_denied').length);
  const fnCount=groups.length?data.access_denied_fn_count||groups.length:(items.length>=failed?new Set(items.filter(x=>x.error_code==='access_denied'&&x.error_scope==='fn').map(x=>x.fs_number)).size:data.access_denied_fn_count||0);
  return {failed,denied,fnCount,other:data.request_failure_count??Math.max(0,failed-denied),catalog:c.catalog_failed_places||0,permissionOnly:failed>0&&denied===failed&&!(c.catalog_failed_places||0)};
}
function failureExplanation(data){
  const f=failureInfo(data),parts=[];
  if(f.denied){
    parts.push(f.fnCount?`ЯОФД отказал в чтении документов ${f.fnCount} ФН. Из-за ограничения доступа не выполнено проверок: ${f.denied}.`:`ЯОФД отказал в доступе к отдельным документам. Не выполнено проверок: ${f.denied}.`);
    parts.push('Это число проверок, а не пропущенных документов. Наличие и количество документов в недоступной части неизвестны.');
  }
  if(f.other)parts.push(`Проверок с другими ошибками: ${f.other}. Причины указаны в подробностях; можно повторить неудачные.`);
  if(f.catalog)parts.push(`Не загружено элементов каталога: ${f.catalog}. Список ФН может быть неполным.`);
  return parts.join(' ');
}
function updateCompleteness(data){
  const c=data.completeness||{},f=failureInfo(data),box=$('completeness'),retry=$('retryBtn'),catalogRetry=$('catalogRetryBtn'),details=$('failedDetailsBtn');
  box.className='completeness show';details.textContent=f.permissionOnly?'Почему нет доступа':'Что не проверено';
  if(data.batch&&c.all_planned_checks_complete&&c.registration_coverage_complete&&!c.full_coverage){
    box.classList.add('warn');$('completeTitle').textContent='Загруженная часть периода доступна';
    $('completeSub').textContent='Охват всего периода указан в списке этапов запроса.';
  }else if(c.full_coverage){
    box.classList.add('ok');$('completeTitle').textContent='Все запланированные проверки выполнены';
    $('completeSub').textContent=`Успешно ${c.successful_queries}/${c.planned_queries}. Каталог получен полностью.`;
  }else if(c.all_planned_checks_complete&&!c.registration_coverage_complete){
    box.classList.add('warn');$('completeTitle').textContent='Поиск первичной регистрации имеет ограничение';
    $('completeSub').textContent=`У ${data.registration_unverifiable_count||0} ФН нет надёжной activationDate. Запросы выполнены, но полнота первичной регистрации для этих ФН не подтверждена.`;
  }else{
    box.classList.add(f.permissionOnly?'warn':f.other?'bad':'warn');
    $('completeTitle').textContent=f.permissionOnly?(f.fnCount?`Доступ ограничен для ${f.fnCount} ФН`:'Доступ к части документов ограничен'):'Часть данных не удалось проверить';
    $('completeSub').textContent=failureExplanation(data)+' Загруженные документы доступны для просмотра и экспорта.';
  }
  retry.style.display=f.failed?'inline-block':'none';catalogRetry.style.display=f.catalog?'inline-block':'none';
  details.style.display=f.failed||f.catalog?'inline-block':'none';
  retry.title=f.permissionOnly?'Повторите после проверки или изменения прав в ЯОФД. Повтор сам по себе не предоставляет доступ.':'Повторить только неудачные проверки';
}
function acceptResponse(data,resetLocal=false){
  if(resultHidden)return;
  const previous=lastResponse;
  const appended=!!data.batch?.id&&data.batch.id===previous?.batch?.id;
  if(previous?.store_id!==data.store_id){
    lastViewedDocument=null;
    if(appended&&currentDetailStoreId===previous.store_id){
      currentDetailStoreId=data.store_id;
      const link=$('openOriginalReceipt');
      if(!link.hidden)link.href='/original?'+new URLSearchParams({store_id:data.store_id,row_id:currentDetailRow.row_id});
    }
  }
  lastResponse=data;totalRows=data.total_rows??data.rows?.length??0;
  if(!appended){allRows=[];filteredRows=[];filteredCount=0;filteredTypeCounts={}}
  $('memoryWarning').style.display=data.large_selection?'block':'none';
  if(resetLocal){
    if(data.query_filters)applyRequestToUi(data.query_filters);
    resultTerms=[];resultConditions=[];renderTokens('result');$('rDateFrom').value=data.period?.from||$('dateFrom').value;
    $('rDateTo').value=data.period?.to||$('dateTo').value;$('rTimeFrom').value=$('timeFrom').value||'00:00';$('rTimeTo').value=$('timeTo').value||'23:59';
    ['rRnm','rKkt','rFn','rFd','rFpd','rShift','rInternal','rRetail','rAddress','rStatus'].forEach(id=>$(id).value='');
    document.querySelectorAll('.resultDocType').forEach(x=>x.checked=true);
  }
  updateCompleteness(data);
  if(appended)loadLocalPage();else applyClientFilters();
  refreshQuickResult(appended);openRequestedDetail();
}
function rowSearchValues(r){return[r.date,r.inserted_at,r.type,r.raw_type,r.kkm_internal_name,r.kkm_reg_id,r.kkm_factory_number,r.fs_number,r.fd,r.fpd,r.shift,r.amount,r.fns_flc_status,r.fns_status,r.fns_description,r.retail_place,r.address].map(lc)}
function rowMatchesTerms(r){if(!resultTerms.length&&!resultConditions.length)return true;const values=rowSearchValues(r);return resultTerms.some(term=>values.some(v=>v.includes(lc(term))))||resultConditions.some(c=>typedConditionMatches(r[CONDITION_ROW_FIELDS[c.type]],c))}
function resultPeriodBounds(){const d1=$('rDateFrom').value,d2=$('rDateTo').value,t1=$('rTimeFrom').value||'00:00',t2=$('rTimeTo').value||'23:59';return{from:d1?`${d1}T${t1}:00`:'',to:d2?`${d2}T${t2}:59`:''}}
function localFilterPayload(){
  const bounds=resultPeriodBounds();
  return {store_id:lastResponse.store_id,terms:[...resultTerms],conditions:resultConditions.map(c=>({...c})),document_types:selected('.resultDocType'),date_from:bounds.from,date_to:bounds.to,
    advanced:{rnm:$('rRnm').value.trim(),kkt:$('rKkt').value.trim(),fn:$('rFn').value.trim(),fd:$('rFd').value.trim(),fpd:$('rFpd').value.trim(),shift:$('rShift').value.trim(),internal:$('rInternal').value.trim(),retail:$('rRetail').value.trim(),address:$('rAddress').value.trim(),status:$('rStatus').value.trim()},
    sort_key:sortState.key,sort_dir:sortState.dir,page:currentPage,page_size:pageSizeValue()};
}
function applyClientFilters(){currentPage=1;updateResultSummary();return loadLocalPage()}
async function loadLocalPage(){
  const generation=++localPageGeneration;localPageController?.abort();
  if(resultHidden||!lastResponse?.store_id){allRows=[];filteredRows=[];filteredCount=0;filteredTypeCounts={};render();updateStats();$('applyResultBtn').disabled=false;return}
  const storeId=lastResponse.store_id,controller=new AbortController();localPageController=controller;
  $('applyResultBtn').disabled=true;$('resultFilterSummary').textContent='Обработка локальных фильтров…';
  try{
    const res=await fetch('/api/result-page',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(localFilterPayload()),signal:controller.signal});
    const data=await res.json();if(!res.ok)throw new Error(data.detail||'Не удалось применить локальные фильтры');
    if(generation!==localPageGeneration||resultHidden||lastResponse?.store_id!==storeId)return;
    allRows=filteredRows=data.rows||[];filteredCount=data.filtered_count||0;filteredTypeCounts=data.type_counts||{};currentPage=data.page;effectivePageSize=data.page_size;
    render();updateStats();updateResultSummary();
  }catch(e){if(e.name!=='AbortError'&&generation===localPageGeneration)alert(e.message)}
  finally{if(generation===localPageGeneration){$('applyResultBtn').disabled=false;localPageController=null}}
}
function updateResultSummary(){const parts=[];if(resultTerms.length+resultConditions.length)parts.push(`условий поиска: ${resultTerms.length+resultConditions.length}`);const types=selected('.resultDocType');if(types.length<document.querySelectorAll('.resultDocType').length)parts.push(`типов: ${types.length}`);['rRnm','rKkt','rFn','rFd','rFpd','rShift','rInternal','rRetail','rAddress','rStatus'].forEach(id=>{if($(id).value.trim())parts.push($(id).previousElementSibling?.textContent||id)});$('resultFilterSummary').textContent=parts.length?parts.join(' • '):'Показываются все загруженные документы'}
function updateStats(){const data=lastResponse||{},c=data.completeness||{},fnMode=data.catalog_identity==='fn';$('sKktLabel').textContent=fnMode?'ФН в каталоге':'ККТ в парке';$('sMatchedKktLabel').textContent=fnMode?'ФН в API-запросе':'ККТ в API-запросе';$('sLoaded').textContent=totalRows;$('sShown').textContent=filteredCount;$('sKkt').textContent=(fnMode?data.fn_count:data.kkm_count)??'—';$('sMatchedKkt').textContent=(fnMode?data.matched_fn_count:data.matched_kkm_count)??'—';$('sChecked').textContent=`${c.successful_queries??0}/${c.planned_queries??0}`;const f=failureInfo(data);$('sFailedLabel').textContent=f.permissionOnly&&f.fnCount?'Ограничен доступ':'Не выполнено проверок';$('sFailed').textContent=f.permissionOnly&&f.fnCount?`${f.fnCount} ФН`:(c.failed_queries??'—');$('sFailed').title=f.failed?`Не выполнено проверок: ${f.failed}. Это не число пропущенных документов.`:'';$('sUncertain').textContent=data.uncertain_candidate_count??'—';$('sTime').textContent=(data.elapsed_seconds??'—')+' сек';$('sTime').title=data.api_transport?`HTTP-запросов: ${data.api_transport.http_calls}; одновременно: до ${data.api_transport.peak_parallelism}; ответов «поток занят»: ${data.api_transport.busy_responses}`:'';$('typeSummary').innerHTML=Object.entries(filteredTypeCounts).map(([k,v])=>`<span class="type-pill" style="${typeStyle(k)}">${esc(TYPE_LABELS[k]||'Неизвестный тип')}: <b>${v}</b></span>`).join('')}
function render(){const body=$('rows'),empty=$('empty'),size=effectivePageSize,pages=Math.max(1,Math.ceil(filteredCount/size));if(currentPage>pages)currentPage=pages;const items=filteredRows;body.innerHTML=items.map((r,i)=>`<tr tabindex="0" data-index="${i}"${lastViewedDocument&&viewedDocumentKey(r)===lastViewedDocument?' class="last-viewed" title="Последний просмотренный документ"':''}><td>${esc(r.date)}</td><td>${esc(r.kkm_internal_name)}</td><td>${esc(r.kkm_reg_id)}</td><td><span class="type ${esc(r.document_key)}" style="${typeStyle(r.document_key)}">${esc(r.type)}</span></td><td>${esc(r.shift)}</td><td>${esc(r.fd)}</td><td>${r.amount==null?'—':esc(r.amount)}</td><td>${esc(r.fpd)}</td><td>${esc(r.fs_number)}</td><td>${esc(r.kkm_factory_number)}</td><td>${esc(r.fns_flc_status??r.fns_status)}</td><td>${esc(r.inserted_at)}</td><td>${esc(r.address)}</td></tr>`).join('');[...body.querySelectorAll('tr')].forEach(tr=>{tr.onclick=()=>showDetails(filteredRows[Number(tr.dataset.index)]);bindKeyboardClick(tr)});empty.style.display=filteredCount?'none':'block';$('emptyText').textContent=totalRows?'По текущим локальным фильтрам ничего не найдено.':resultHidden?'Результат сброшен. Сохранённый поиск можно восстановить.':'Сначала выполни запрос в ЯОФД.';$('restoreLastResultBtn').style.display=resultHidden&&!totalRows?'inline-flex':'none';$('tableInfo').textContent=`Показано ${filteredCount} из ${totalRows} документов`;$('pageText').textContent=`Страница ${filteredCount?currentPage:0} из ${filteredCount?pages:0}`;$('firstPage').disabled=$('prevPage').disabled=currentPage<=1;$('nextPage').disabled=$('lastPage').disabled=currentPage>=pages||!filteredCount}
function splitDisplayDateTime(value){const s=String(value??'').trim();const m=s.match(/^(\d{2}\.\d{2}\.\d{4})(?:\s+(\d{2}:\d{2}))?$/);return m?{date:m[1],time:m[2]||''}:null}
function hasDetailValue(value){return value!=null&&(typeof value!=='string'||value.trim()!=='')&&(!Array.isArray(value)||value.length>0)&&(typeof value!=='object'||Object.keys(value).length>0)}
function displayDetailValue(value){return typeof value==='boolean'?(value?'Да':'Нет'):typeof value==='object'?JSON.stringify(value):String(value)}
function pushCopyValue(value){return currentDetailValues.push(String(value))-1}
const RECEIPT_EQUALS_FIELDS=new Set([
  'kkmRegId','registrationNumber','kkmFactoryNumber','kktNumber','fiscalDriveNumber','fsFactoryNumber',
  'fiscalDocumentNumber','fiscalSign','shiftNum','correctionNumber','number','receiptCode',
  'userInn','operatorInn','cashierInn','inn','ofdInn',
  'ffdVersion','fiscalFormatVersion','fiscalDocumentVersion',
  'totalSum','cashSum','cashTotalSum','electronicSum','ecashTotalSum','prepaidSum','creditSum','provisionSum','price','sum','ndsSum',
  'quantity','count','counter','receiptCount','itemsCount','id','retailPlaceId','_retailPlaceId'
]);
const YA_MONEY_FIELDS=new Set(['totalSum','cashSum','cashTotalSum','electronicSum','ecashTotalSum','ecashSum','prepaidSum','creditSum','provisionSum','price','sum','correctionSum','ndsSum','nds0','ndsNo',...Array.from({length:23},(_,i)=>'nds'+i),...Array.from({length:23},(_,i)=>'ndsCalculated'+i)]);
function receiptField(label,value,{address=false,total=false,fieldKey='',apiPath='',nativeMoney=true}={}){
  if(!hasDetailValue(value)||hideReceiptZero(fieldKey,value))return '';
  if(nativeMoney&&YA_MONEY_FIELDS.has(fieldKey)&&typeof value!=='boolean'&&value!==''&&Number.isFinite(Number(value)))value=(Number(value)/100).toFixed(2)+' ₽';
  const text=displayDetailValue(value),caption=String(label).trim().replace(/:+$/,'')+':';
  const prefix=!address&&RECEIPT_EQUALS_FIELDS.has(fieldKey)?'= ':'';
  // No copy index anywhere on the address row: normal selection and Ctrl+C only.
  const attrs=address?(apiPath?' title="'+esc('Поле API: '+apiPath)+'"':''):' data-copy-index="'+pushCopyValue(text)+'" tabindex="0" role="button" title="'+esc('Нажми, чтобы скопировать'+(apiPath?' • Поле API: '+apiPath:''))+'"';
  return '<div class="receipt-row '+(address?'receipt-address':'copyable')+(total?' receipt-total':'')+'"'+attrs+'><span class="receipt-label">'+esc(caption)+'</span><span class="receipt-value">'+prefix+esc(text)+'</span></div>';
}
function copyableField(label,value,fieldKey=''){return receiptField(label,value,{fieldKey})}
function addressField(label,value){return receiptField(label,value,{address:true})}
function datetimeField(title,value,dateLabel='Дата',timeLabel='Время'){
  if(!hasDetailValue(value))return '';
  const dt=splitDisplayDateTime(value);
  return dt?copyableField(dateLabel,dt.date,'date')+copyableField(timeLabel,dt.time,'time'):copyableField(title,value,'dateTime');
}
function detailSection(title,items){
  const content=items.filter(Boolean).join('');
  return content?'<section class="receipt-section">'+(title?'<h3 class="receipt-section-title">'+esc(title)+'</h3>':'')+content+'</section>':'';
}
const DETAIL_FIELD_LABELS=__RECEIPT_FIELD_LABELS__;
const ZERO_HIDDEN_FIELDS=new Set(__ZERO_HIDDEN_FIELDS__);
const RECEIPT_PAYLOAD_KEYS=new Set(['fiscalReport','fiscalReportCorrection','closeArchive','ticket','receiptCorrection','bso','bsoCorrection','openShift','closeShift']);
function isAddressKey(key){return /address|адрес/i.test(key)}
function isTechnicalKey(key){return /^(insertedAt|irkktStatus|transactionType|online)$|^fns|(^id$|Id$|_id$|^internal)/i.test(key)}
function hideReceiptZero(key,value){
  if(!ZERO_HIDDEN_FIELDS.has(key)||typeof value==='boolean')return false;
  if(typeof value==='number')return Number.isFinite(value)&&value===0;
  return typeof value==='string'&&/^[+-]?(?:\d+(?:[.,]\d*)?|[.,]\d+)(?:e[+-]?\d+)?$/i.test(value.trim())&&Number(value.trim().replace(',','.'))===0;
}
function receiptLabel(path){
  const key=path[path.length-1],item=path.indexOf('items');
  if(item>=0&&path.includes('productCodeNew')&&/^\d+$/.test(path[item+1]||'')){
    const index=path[item+1],mark=path.indexOf('gs1m');
    if(mark>=0)return 'Код маркировки позиции '+index+(mark<path.length-1?' / '+(DETAIL_FIELD_LABELS[key]||'Дополнительный реквизит'):'');
    return (DETAIL_FIELD_LABELS[key]||'Дополнительный реквизит')+' позиции '+index;
  }
  if(key==='nds0'||key==='ndsNo'||/^nds(?:Calculated)?\d+$/.test(key))return DETAIL_FIELD_LABELS[key]||'Дополнительный налоговый реквизит';
  const parts=[];
  for(let i=0;i<path.length;i++){
    const part=path[i];if(RECEIPT_PAYLOAD_KEYS.has(part))continue;
    if(part==='items'&&/^\d+$/.test(path[i+1]||'')){parts.push('Позиция '+path[++i]);continue;}
    parts.push(/^\d+$/.test(part)?part:(DETAIL_FIELD_LABELS[part]||'Дополнительный реквизит'));
  }
  return parts.join(' / ');
}
function documentReceiptRows(document,usedFields){
  const main=[],extra=[];
  const walk=(value,path,technical=false,depth=0)=>{
    if(!hasDetailValue(value))return;
    const key=path[path.length-1];
    if(typeof value==='object'&&depth<8){
      if(Array.isArray(value))value.forEach((v,i)=>walk(v,[...path,String(i+1)],technical,depth+1));
      else for(const [child,v] of Object.entries(value)){
        if(depth===0&&usedFields.has(child)&&!technical)continue;
        walk(v,[...path,child],technical||isTechnicalKey(child)||!Object.prototype.hasOwnProperty.call(DETAIL_FIELD_LABELS,child),depth+1);
      }
      return;
    }
    const fieldKey=/^\d+$/.test(key)?path[path.length-2]:key;
    (technical||typeof value==='object'?extra:main).push(receiptField(receiptLabel(path),value,{address:isAddressKey(receiptLabel(path)),fieldKey,apiPath:path.join('.')}));
  };
  for(const [key,value] of Object.entries(document||{})){
    if(usedFields.has(key))continue;
    walk(value,[key],isTechnicalKey(key)||!Object.prototype.hasOwnProperty.call(DETAIL_FIELD_LABELS,key),0);
  }
  return {main,extra};
}
function detailKey(r){return [r?.kkm_reg_id??'',r?.fs_number??'',r?.fd??'',r?.document_key??'',r?.date_sort??''].join('~')}
function viewedDocumentKey(row,storeId=lastResponse?.store_id){return storeId?storeId+':'+String(row.row_id??detailKey(row)):''}
function openCurrentDetailInNewTab(){if(!currentDetailRow)return;const url=new URL(window.location.origin+window.location.pathname);url.searchParams.set('doc',detailKey(currentDetailRow));if(currentDetailStoreId)url.searchParams.set('result',currentDetailStoreId);window.open(url.toString(),'_blank','noopener')}
function openRequestedDetail(){
  if(requestedDetailOpened||!lastResponse?.store_id)return;const params=new URLSearchParams(window.location.search),key=params.get('doc');if(!key)return;
  requestedDetailOpened=true;showDetails({_docKey:key,_storeId:params.get('result')||lastResponse.store_id}).then(opened=>{if(!opened)requestedDetailOpened=false});
}
async function showDetails(row){
  const generation=++detailLoadGeneration;detailController?.abort();const controller=new AbortController();detailController=controller;
  const storeId=row._storeId||lastResponse?.store_id,epoch=resultResetEpoch;
  try{
    if(!row.raw){
      const params=new URLSearchParams({store_id:storeId});if(row._docKey)params.set('doc',row._docKey);else params.set('row_id',String(row.row_id));
      const res=await fetch('/api/document?'+params,{cache:'no-store',signal:controller.signal});const data=await res.json();if(!res.ok)throw new Error(data.detail||'Не удалось открыть ФД');row=data;
    }
    if(generation!==detailLoadGeneration||epoch!==resultResetEpoch||resultHidden)return;
    currentDetailStoreId=storeId;
    const focusedIndex=document.activeElement?.closest('#rows tr')?.dataset.index;
    lastViewedDocument=viewedDocumentKey(row,storeId);render();
    if(focusedIndex!==undefined)$('rows').children[Number(focusedIndex)]?.focus();
    renderDetails(row);return true;
  }catch(e){if(e.name!=='AbortError'&&generation===detailLoadGeneration)alert(e.message);return false}
  finally{if(generation===detailLoadGeneration)detailController=null}
}
let detailFullAttemptedGeneration=-1;
async function loadFullDetail(){
  if(!currentDetailRow||currentDetailRow.full_service_data||detailFullAttemptedGeneration===detailLoadGeneration)return;
  const generation=detailLoadGeneration,row=currentDetailRow,storeId=currentDetailStoreId;
  detailFullAttemptedGeneration=generation;
  const controller=new AbortController();detailController?.abort();detailController=controller;
  const note=$('detailServiceNote');if(note)note.textContent='Загрузка полного ответа ЯОФД… Сохранённые реквизиты доступны.';
  const params=new URLSearchParams({store_id:storeId,row_id:String(row.row_id),enrich:'true'});
  try{
    const response=await fetch('/api/document?'+params,{cache:'no-store',signal:controller.signal}),data=await response.json();
    if(!response.ok)throw new Error(data.detail||'Не удалось загрузить полный ответ');
    if(generation!==detailLoadGeneration)return;
    const extraOpen=$('extraDetails').open,rawNode=document.querySelector('#detailsModal .raw-details:not(.extra-details)'),rawOpen=rawNode.open;
    renderDetails(data);$('extraDetails').open=extraOpen;rawNode.open=rawOpen;if(rawOpen)$('rawJson').textContent=currentRawText;
  }catch(error){if(error.name!=='AbortError'&&generation===detailLoadGeneration&&$('detailServiceNote'))$('detailServiceNote').textContent=error.message}
  finally{if(generation===detailLoadGeneration)detailController=null}
}
$('extraDetails').addEventListener('toggle',function(){if(this.open)loadFullDetail()});
document.querySelector('#detailsModal .raw-details:not(.extra-details)').addEventListener('toggle',function(){if(this.open)loadFullDetail()});
function renderDetails(r){
  currentRaw=r.raw_display||r.raw;currentRawText=r.raw_json||JSON.stringify(r.raw,null,2);currentDetailRow=r;currentDetailValues=[];
  const modal=$('detailsModal');
  modal.style.setProperty('--type-light',TYPE_COLORS[r.document_key]||TYPE_COLORS.unknown);
  modal.style.setProperty('--type-dark',DARK_TYPE_COLORS[r.document_key]||DARK_TYPE_COLORS.unknown);
  $('detailTypeChip').textContent=r.type||TYPE_LABELS[r.document_key]||'Фискальный документ';
  const original=$('openOriginalReceipt');
  original.hidden=!currentDetailStoreId||r.row_id==null||!['ticket','receipt_correction','bso','bso_correction'].includes(r.document_key);
  if(original.hidden)original.removeAttribute('href');
  else original.href='/original?'+new URLSearchParams({store_id:currentDetailStoreId,row_id:String(r.row_id)});
  original.textContent='Открыть оригинал чека';
  original.title='Электронный документ на сайте ОФД-Я. Ссылка запрашивается только при нажатии.';

  const used=new Set();
  const sourceValues={
    transactionDate:r.date,fiscalDocumentNumber:r.fd,fiscalSign:r.fpd,shiftNum:r.shift,
    kkmRegId:r.kkm_reg_id,fiscalDriveNumber:r.fs_number,fsFactoryNumber:r.fs_number,
    kkmFactoryNumber:r.kkm_factory_number,totalSum:r.amount,
    insertedAt:r.inserted_at,fnsFlcStatus:r.fns_flc_status,fnsStatus:r.fns_status,
    fnsDescription:r.fns_description,fnsConfirmation:r.fns_confirmation,
    kkmInternalName:r.kkm_internal_name
  };
  for(const [key,value] of Object.entries(sourceValues))if(hasDetailValue(value))used.add(key);
  const native=currentRaw?.document||{};used.add('dateTime');used.add('kktRegId');used.add('kktNumber');used.add('shiftNumber');used.add('retailPlace');used.add('retailAddress');used.add('retailPlaceAddress');
  const dynamic=documentReceiptRows(native.requestmessage||native,used);
  for(const key of ['meta','responsemessage'])if(native[key]){const fields=documentReceiptRows(native[key],new Set());dynamic.extra.push(...fields.main,...fields.extra)}
  const sections=[
    ...(r.detail_warning?[detailSection('Полный ответ ЯОФД',[receiptField('Состояние',r.detail_warning)])]:[]),
    detailSection('',[
      datetimeField('Дата и время ФД',r.date,'Дата ФД','Время ФД'),
      receiptField('Сумма, ₽',r.amount,{total:true,fieldKey:'totalSum',nativeMoney:false})
    ]),
    detailSection('Реквизиты',[
      copyableField('РНМ',r.kkm_reg_id,'kkmRegId'),copyableField('ЗН ККТ',r.kkm_factory_number,'kkmFactoryNumber'),
      copyableField('ЗН ФН',r.fs_number,'fiscalDriveNumber'),copyableField('ФД',r.fd,'fiscalDocumentNumber'),
      copyableField('ФПД',r.fpd,'fiscalSign'),copyableField('Смена',r.shift,'shiftNum')
    ]),
    detailSection('Адрес и место расчетов',[copyableField('Место установки',r.retail_place),addressField('Адрес',r.address)]),
    detailSection('Данные документа',dynamic.main),
    detailSection('Жизненный цикл ФН',[
      datetimeField('Активация ФН',r.activation_date,'Дата активации ФН','Время активации ФН'),
      datetimeField('Срок ФН',r.expire_date,'Дата окончания срока ФН','Время окончания срока ФН'),
      datetimeField('Закрытие архива',r.close_archive_date,'Дата закрытия архива','Время закрытия архива')
    ])
  ].filter(Boolean);
  $('detailsGrid').className='receipt';
  const title=r.type||TYPE_LABELS[r.document_key]||'Фискальный документ';
  $('detailsGrid').innerHTML='<h2 class="receipt-heading">'+esc(title)+'</h2>'+(!r.full_service_data?'<div id="detailServiceNote" class="key-help">'+esc(r.detail_warning||'Служебные сведения ФНС/ФЛК загрузятся при раскрытии дополнительных данных или полного ответа API.')+'</div>':'')+sections.join('');
  const extra=[
    datetimeField('Поступление в ОФД',r.inserted_at,'Дата поступления в ОФД','Время поступления в ОФД'),
    copyableField('Статус ФЛК ФНС',r.fns_flc_status),copyableField('Код ФНС',r.fns_status),
    copyableField('Внутреннее имя в ОФД',r.kkm_internal_name),
    copyableField('Подтверждение ФНС',r.fns_confirmation),copyableField('Описание ФНС',r.fns_description),
    copyableField('ID места установки',r.retail_place_id,'retailPlaceId'),...dynamic.extra
  ];
  // Internal IDs of catalog/response metadata are technical, never fiscal receipt rows.
  for(const [prefix,obj] of [['ККТ',r.raw?.kkm],['Ответ ОФД',r.raw?.responseMeta]]){
    for(const [key,value] of Object.entries(obj||{})){
      if(isTechnicalKey(key)&&key!=='_retailPlaceId')extra.push(receiptField(prefix+' / '+(DETAIL_FIELD_LABELS[key]||'Служебный реквизит'),value,{fieldKey:key,apiPath:prefix+'.'+key}));
    }
  }
  $('extraDetailsGrid').className='receipt-extra';
  $('extraDetailsGrid').innerHTML=detailSection('',extra);
  $('rawJson').textContent='';
  $('extraDetails').open=false;
  const rawDetails=document.querySelector('#detailsModal .raw-details:not(.extra-details)');if(rawDetails)rawDetails.open=false;
  openModal(modal.id);
}
const dialogOpeners = new Map();
function openModal(id){
  const modal=$(id);
  if(modal.classList.contains('show'))return;
  dialogOpeners.set(id,document.activeElement);
  modal.classList.add('show');
  modal.querySelector('[data-close]').focus();
}
function closeModal(id){
  const modal=$(id),wasOpen=modal.classList.contains('show');
  modal.classList.remove('show');
  if(id==='loadSettingsModal'){clearInterval(historyRefreshTimer);historyRefreshTimer=null;}
  if(id==='detailsModal'){detailLoadGeneration++;detailController?.abort();detailController=null;currentDetailStoreId=null;currentRaw=null;currentRawText='';currentDetailRow=null;currentDetailValues=[];$('rawJson').textContent='';$('detailsGrid').innerHTML='';$('extraDetailsGrid').innerHTML=''}
  if(id==='csvImportModal'){csvReadGeneration++;csvPreview=null;csvTargetPanel='';$('csvFile').value='';$('csvReport').textContent=''}
  if(id==='keyModal'){revealedKeys={};$('newApiKey').value='';updateApiTokenLength();$('newApiKey').type='password';$('toggleApiKey').classList.remove('visible');renderKeys()}
  if(wasOpen){dialogOpeners.get(id)?.focus();dialogOpeners.delete(id)}
}
document.querySelectorAll('.modal').forEach(modal=>{
  const title=modal.querySelector('.modal-title');
  title.id=modal.id+'Title';
  modal.setAttribute('role','dialog');
  modal.setAttribute('aria-modal','true');
  modal.setAttribute('aria-labelledby',title.id);
});
document.addEventListener('keydown',event=>{
  const modal=document.activeElement?.closest('.modal.show')||document.querySelector('.modal.show');
  if(!modal)return;
  if(event.key==='Escape'){
    event.preventDefault();
    closeModal(modal.id);
  }else if(event.key==='Tab'){
    const controls=[...modal.querySelectorAll('button,a[href],input,select,textarea,summary,[tabindex]')]
      .filter(el=>!el.disabled&&el.tabIndex>=0&&el.getClientRects().length);
    const first=controls[0],last=controls.at(-1),active=document.activeElement;
    if(!modal.contains(active)||(event.shiftKey?active===first:active===last)){
      event.preventDefault();
      (event.shiftKey?last:first)?.focus();
    }
  }
});
function showCopyToast(text='Скопировано'){const t=$('copyToast');t.textContent=text;t.classList.add('show');clearTimeout(showCopyToast.timer);showCopyToast.timer=setTimeout(()=>t.classList.remove('show'),900)}
async function copyText(text){try{await navigator.clipboard.writeText(String(text??''));return true}catch(e){try{const ta=document.createElement('textarea');ta.value=String(text??'');ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);ta.select();const ok=document.execCommand('copy');ta.remove();return ok}catch(_){return false}}}
async function retryFailed(){if(!lastResponse)return;const watchOptions={resultEpoch:resultResetEpoch,filtersEpoch:filterResetEpoch,reveal:true};setBusyUi(true);$('statusText').textContent='Запускаю повтор…';try{const res=await fetch('/api/retry-failed',{method:'POST'});const data=await res.json();if(!res.ok)throw new Error(data.detail||'Ошибка повторного запроса');await watchSearch(false,watchOptions)}catch(e){setBusyUi(false);$('statusbar').classList.remove('show');showSearchError(e.message)}}
function failureDate(value){const m=/^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2})?))?/.exec(value||'');return m?`${m[3]}.${m[2]}.${m[1]}${m[4]?' '+m[4]:''}`:String(value||'')}
function failureWindow(w){return `${esc(failureDate(w.date_from))} — ${esc(failureDate(w.date_to))}<br>${esc((w.types||[]).join(', '))}`}
function showFailures(){
  if(!lastResponse)return;
  const c=lastResponse.completeness||{},f=failureInfo(lastResponse),failed=lastResponse.failed_queries||[],catalog=lastResponse.catalog_failures||[],groups=lastResponse.access_denied_groups||[];
  $('failuresTitle').textContent=f.permissionOnly?'Ограничение доступа в ЯОФД':'Что не удалось проверить';
  $('failureSummary').textContent=failureExplanation(lastResponse)+(f.denied?' Токен может быть действительным и получать список ФН, но не иметь права читать документы отдельных ФН. API не сообщает точную причину ограничения. Проверьте доступ и делегированные права в личном кабинете ЯОФД; если там всё верно — обратитесь в поддержку ЯОФД. После изменения прав нажмите «Повторить неудачные».':'');
  const parts=[];
  groups.forEach(g=>parts.push(`<div class="failure-row"><b>Нет доступа к ФН ${esc(g.fs_number)}</b><br><code>РНМ ${esc(g.rnm||'—')}</code><br>${g.windows.map(failureWindow).join('<br>')}<br><span class="muted">Документы по этим проверкам не получены. Это не означает, что их нет.</span></div>`));
  failed.filter(x=>!(x.error_code==='access_denied'&&x.error_scope==='fn'&&groups.some(g=>g.fs_number===x.fs_number))).forEach(x=>parts.push(`<div class="failure-row"><b>${esc((x.types||[]).join(', '))}</b><br><code>РНМ ${esc(x.rnm||'—')} • ФН ${esc(x.fs_number)}</code><br>${failureWindow({...x,types:[]})}<br><span class="muted">${esc(x.error)}</span></div>`));
  catalog.forEach(x=>parts.push(`<div class="failure-row"><b>Элемент каталога ${esc(x.title||x.retailPlaceId)}</b><br><code>ID ${esc(x.retailPlaceId)}</code><br><span class="muted">${esc(x.error)}</span></div>`));
  if(f.failed>failed.length)parts.push('<p class="muted">В подробностях показаны первые 200 заданий. Полный список сохранён для повторной проверки.</p>');
  $('failureList').innerHTML=parts.join('')||'<div class="failure-row">Непроверенных элементов нет.</div>';openModal('failuresModal');
}
function downloadResult(format){
  if(!filteredCount||!lastResponse?.store_id){alert('Нет данных для выгрузки');return}
  let frame=$('exportFrame');if(!frame){frame=document.createElement('iframe');frame.id='exportFrame';frame.name='yaofdExport';frame.style.display='none';document.body.appendChild(frame);
    frame.onload=()=>{try{const text=frame.contentDocument?.body?.textContent||'';if(text.startsWith('{')){const error=JSON.parse(text);if(error.detail)alert(error.detail)}}catch(e){}};
  }
  const form=document.createElement('form');form.method='POST';form.action='/api/export.'+format;form.target='yaofdExport';form.acceptCharset='UTF-8';form.style.display='none';
  const input=document.createElement('input');input.type='hidden';input.name='filters';input.value=JSON.stringify(localFilterPayload());form.appendChild(input);document.body.appendChild(form);form.submit();form.remove();
}
function downloadCSV(){downloadResult('csv')}
function downloadJSON(){downloadResult('json')}
function resetLocal(){resultTerms=[];resultConditions=[];renderTokens('result');$('rDateFrom').value=lastResponse?.period?.from||$('dateFrom').value;$('rDateTo').value=lastResponse?.period?.to||$('dateTo').value;$('rTimeFrom').value=$('timeFrom').value||'00:00';$('rTimeTo').value=$('timeTo').value||'23:59';['rRnm','rKkt','rFn','rFd','rFpd','rShift','rInternal','rRetail','rAddress','rStatus'].forEach(id=>$(id).value='');document.querySelectorAll('.resultDocType').forEach(x=>x.checked=true);applyClientFilters()}
function resetAllFilters(){
  $('qApiParallelism').value='16';
  filterResetEpoch++;apiTerms=[];resultTerms=[];apiConditions=[];resultConditions=[];
  renderTokens('api');renderTokens('result');
  document.querySelectorAll('#apiPanel input,#resultPanel input').forEach(input=>{
    if(input.type==='checkbox')input.checked=input.defaultChecked;else input.value='';
  });
  closeModal('csvImportModal');refreshCsvApply();
  updateApiSummary();applyClientFilters();
}
function resetLoadedResult(){
  resultResetEpoch++;setResultHidden(true);lastViewedDocument=null;
  localPageGeneration++;localPageController?.abort();localPageController=null;lastResponse=null;allRows=[];filteredRows=[];totalRows=0;filteredCount=0;filteredTypeCounts={};currentPage=1;$('applyResultBtn').disabled=false;$('memoryWarning').style.display='none';
  closeModal('detailsModal');closeModal('failuresModal');closeModal('quickCardModal');
  $('failureList').innerHTML='';$('failureSummary').textContent='';
  $('completeness').className='completeness';$('completeTitle').textContent='';$('completeSub').textContent='';
  ['failedDetailsBtn','catalogRetryBtn','retryBtn'].forEach(id=>$(id).style.display='none');
  if(!statusTimer)renderBatchProgress(null);
  render();updateStats();updateResultSummary();refreshQuickResult();
}
let historyRevision=null,historySyncRunning=false;
function applyHistoryRevision(revision){
  if(revision==null)return;
  if(historyRevision!==null&&revision<=historyRevision)return;
  if(historyRevision!==null&&revision!==historyRevision){
    resetLoadedResult();setResultHidden(false);
    currentRaw=null;currentRawText='';currentDetailValues=[];currentDetailRow=null;
    setBusyUi(false);render();
  }
  historyRevision=revision;
}
setInterval(async()=>{
  if(historySyncRunning||statusTimer||document.hidden)return;
  historySyncRunning=true;
  try{await fetchStatus()}catch(e){console.debug('Синхронизация состояния отложена',e)}finally{historySyncRunning=false}
},2000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden)pollStatus()});
function resetEverything(){if(!confirm('Сбросить фильтры и результат?'))return;resetAllFilters();resetLoadedResult()}
function openCsvFilter(target){
  if(!['api','result','quick'].includes(target))return;
  csvReadGeneration++;csvPreview=null;csvTargetPanel=target;$('csvFile').value='';
  $('csvDestination').textContent=target==='quick'?'Условия будут добавлены в поиск отчётов по ККТ.':target==='api'?'Условия будут добавлены в фильтр запроса к API.':'Условия будут добавлены в фильтр по найденному.';
  showCsvReport('Выбери CSV-файл. Импорт не запускает запрос к ОФД.');
  refreshCsvApply();openModal('csvImportModal');
}
function initDates(){const now=new Date(),localNow=new Date(now.getTime()-now.getTimezoneOffset()*60000),today=localNow.toISOString().slice(0,10),first=`${today.slice(0,8)}01`;$('dateFrom').value=first;$('dateTo').value=today;$('rDateFrom').value=first;$('rDateTo').value=today}

async function checkVersion(attempt=0){
  try{
    const res=await fetch('/api/update-check',{cache:'no-store'});if(!res.ok)return;const data=await res.json(),button=$('versionBtn');
    button.classList.toggle('update-available',!!data.available);$('versionAlert').style.display=data.available?'inline':'none';button.dataset.tip=data.available?'Доступна новая версия':data.configured===false?'Документация ЯОФД':'Открыть GitHub';
    if(data.checking&&attempt<10)setTimeout(()=>checkVersion(attempt+1),1000);
  }catch(e){}
}
bindTokenInput('api');bindTokenInput('result');initDates();renderTokens('api');renderTokens('result');
document.querySelectorAll('.apiDocType,.resultDocType').forEach(input=>{const label=input.closest('label');label.classList.add('document-type');label.style.cssText=typeStyle(input.value)});
document.querySelector('#detailsModal .raw-details:not(.extra-details)').addEventListener('toggle',function(){ $('rawJson').textContent=this.open&&currentRaw?currentRawText:'' });
document.querySelectorAll('[data-csv-target]').forEach(button=>button.onclick=()=>openCsvFilter(button.dataset.csvTarget));
$('resetAllFiltersBtn').onclick=resetAllFilters;$('resetEverythingBtn').onclick=resetEverything;$('resetLoadedResultBtn').onclick=resetLoadedResult;$('restoreLastResultBtn').onclick=restoreLastResult;
$('csvFile').onchange=readCsvFile;$('csvApplyBtn').onclick=importCsvConditions;
$('detailsModal').addEventListener('keydown',e=>{const target=e.target.closest('[data-copy-index]');if(target&&(e.key==='Enter'||e.key===' ')){e.preventDefault();target.click()}});
$('stopSearchBtn').onclick=stopSearch;$('detailsModal').addEventListener('click',async e=>{const target=e.target.closest('[data-copy-index]');if(!target)return;const i=Number(target.dataset.copyIndex),ok=await copyText(currentDetailValues[i]??'');if(ok){target.classList.add('copied');showCopyToast();setTimeout(()=>target.classList.remove('copied'),850)}else{showCopyToast('Не удалось скопировать')}});$('openDetailTab').onclick=openCurrentDetailInNewTab;$('apiAdvancedBtn').onclick=()=>toggleAdvanced('apiAdvanced','apiAdvancedBtn');$('resultAdvancedBtn').onclick=()=>toggleAdvanced('resultAdvanced','resultAdvancedBtn');$('searchBtn').onclick=doSearch;$('repeatSearchError').onclick=()=>isQuickMode()?doQuickSearch():doSearch();$('applyResultBtn').onclick=applyClientFilters;$('retryBtn').onclick=retryFailed;$('catalogRetryBtn').onclick=()=>{if(isQuickMode()){doQuickSearch(true);return}$('qRefresh').checked=true;doSearch()};$('failedDetailsBtn').onclick=showFailures;$('csvBtn').onclick=downloadCSV;$('jsonBtn').onclick=downloadJSON;$('apiCoreTypes').onclick=()=>setChecks('.apiDocType','core');$('apiAllTypes').onclick=()=>setChecks('.apiDocType','all');$('apiNoTypes').onclick=()=>setChecks('.apiDocType','none');$('resultCoreTypes').onclick=()=>{setChecks('.resultDocType','core');applyClientFilters()};$('resultAllTypes').onclick=()=>{document.querySelectorAll('.resultDocType').forEach(x=>x.checked=true);applyClientFilters()};$('resultNoTypes').onclick=()=>{document.querySelectorAll('.resultDocType').forEach(x=>x.checked=false);applyClientFilters()};$('resetResultFilters').onclick=resetLocal;$('pageSize').onchange=()=>{currentPage=1;loadLocalPage()};$('firstPage').onclick=()=>{currentPage=1;loadLocalPage()};$('prevPage').onclick=()=>{currentPage=Math.max(1,currentPage-1);loadLocalPage()};$('nextPage').onclick=()=>{currentPage++;loadLocalPage()};$('lastPage').onclick=()=>{currentPage=Math.max(1,Math.ceil(filteredCount/effectivePageSize));loadLocalPage()};document.querySelectorAll('[data-close]').forEach(x=>x.onclick=()=>closeModal(x.dataset.close));document.querySelectorAll('.modal').forEach(m=>m.onclick=e=>{if(e.target===m)closeModal(m.id)});$('copyJson').onclick=async()=>{await navigator.clipboard.writeText(currentRawText);$('copyJson').textContent='Скопировано';setTimeout(()=>$('copyJson').textContent='Копировать JSON',900)};
function bindKeyboardClick(element){
  element.addEventListener('keydown',event=>{
    if(event.key!=='Enter'&&event.key!==' ')return;
    event.preventDefault();
    element.click();
  });
}
const sortableHeaders=document.querySelectorAll('th[data-sort]');
function updateSortIndicators(){
  sortableHeaders.forEach(th=>{
    if(th.dataset.sort===sortState.key)th.setAttribute('aria-sort',sortState.dir==='asc'?'ascending':'descending');
    else th.removeAttribute('aria-sort');
  });
}
sortableHeaders.forEach(th=>{
  th.tabIndex=0;
  bindKeyboardClick(th);
  th.onclick=()=>{
    const key=th.dataset.sort;
    sortState.dir=sortState.key===key&&sortState.dir==='asc'?'desc':'asc';
    sortState.key=key;
    updateSortIndicators();
    applyClientFilters();
  };
});
updateSortIndicators();
['timeFrom','timeTo','qRnm','qKkt','qFn','qInternal','qRetail','qAddress','qShift'].forEach(id=>$(id).addEventListener('input',updateApiSummary));document.querySelectorAll('.apiDocType,.apiStatus').forEach(x=>x.addEventListener('change',updateApiSummary));['rDateFrom','rDateTo','rTimeFrom','rTimeTo'].forEach(id=>$(id).addEventListener('change',applyClientFilters));
$('toggleApiKey').onclick=()=>{const input=$('newApiKey'),btn=$('toggleApiKey'),show=input.type==='password';input.type=show?'text':'password';btn.classList.toggle('visible',show);btn.setAttribute('aria-pressed',show?'true':'false')};
$('apiKeyBtn').onclick=()=>{openModal('keyModal');loadKeys(false)};$('addApiKeyBtn').onclick=addApiKey;$('newApiKey').addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();addApiKey()}});$('keyList').addEventListener('click',e=>{const s=e.target.closest('.key-select'),d=e.target.closest('.key-delete'),r=e.target.closest('.key-reveal');if(s)selectKey(s.dataset.id);if(d)deleteKey(d.dataset.id);if(r)toggleRevealKey(r.dataset.id)});loadKeys(true);
updateApiSummary();render();updateStats();restoreSession();checkVersion();
const QUICK_HASH='#quick-rereg';
const quickFields={rnm:'quickRnm',kkt_factory_number:'quickKkt',fs_number:'quickFn',
                   internal_name:'quickName',retail_place:'quickPlace',address:'quickAddress'};
let quickTerms=[],quickConditions=[],quickScopeStore=null,quickPage=1,quickItems=[];
let quickController=null,quickFilterTimer=null;

function isQuickMode(){return document.body.classList.contains('quick-mode')}

function renderQuickTokens(){
  const chips=[...quickTerms,...quickConditions.map(c=>CONDITION_LABELS[c.type]+' '+c.data)];
  $('quickTokens').innerHTML=chips.map((text,index)=>
    '<div class="token"><span title="'+esc(text)+'">'+esc(text)+'</span><button type="button" data-quick-chip="'+index+'" aria-label="Удалить условие">×</button></div>'
  ).join('');
}
function addQuickTokens(){
  quickTerms=[...new Set([...quickTerms,...splitTerms($('quickTokenInput').value)])];
  $('quickTokenInput').value='';
  renderQuickTokens();
}
function syncQuickScope(){
  const store=lastResponse?.store_id||'';
  if(quickScopeStore===store)return;
  quickScopeStore=store;
  const scope=lastResponse?.query_filters||apiPayload();
  $('quickFrom').value=scope.date_from||$('dateFrom').value;
  $('quickTo').value=scope.date_to||$('dateTo').value;
  for(const [key,id] of Object.entries(quickFields))$(id).value=scope[key]||'';
  quickTerms=[...(scope.query_terms||[])];
  quickConditions=(scope.query_conditions||[]).filter(c=>!DOCUMENT_QUERY_TYPES.has(c.type));
  renderQuickTokens();
}
function setQuickMode(moveFocus=false){
  const active=location.hash===QUICK_HASH;
  document.body.classList.toggle('quick-mode',active);
  $('quickModeBtn').setAttribute('aria-pressed',String(active));
  $('quickModeBtn').textContent=active?'Обычный режим':'Быстрый перерег';
  $('quickSearchForm').hidden=$('quickResults').hidden=!active;
  if(active){
    syncQuickScope();
    loadQuickOperations(1);
    if(moveFocus)$('quickHeading').focus();
  }else{
    quickController?.abort();
    if(moveFocus)$('quickModeBtn').focus();
  }
}
function refreshQuickResult(appended=false){
  if(isQuickMode()){
    if(appended)quickScopeStore=lastResponse.store_id;else syncQuickScope();
    loadQuickOperations(appended?quickPage:1,appended);
  }
}
async function doQuickSearch(refreshCatalog=false){
  if(!$('quickSearchForm').reportValidity())return;
  if(!hasActiveKey()){openModal('keyModal');return}
  const payload={
    date_from:$('quickFrom').value,date_to:$('quickTo').value,
    query_terms:[...new Set([...quickTerms,...splitTerms($('quickTokenInput').value)])],
    query_conditions:quickConditions,refresh_kkt:refreshCatalog,
    ...Object.fromEntries(Object.entries(quickFields).map(([key,id])=>[key,$(id).value.trim()])),
    ya_api_parallelism:Number($('qApiParallelism').value),
  };
  payload.load_kkt_names=Boolean(payload.internal_name);
  clearSearchError();setBusyUi(true);$('statusText').textContent='Запуск…';$('progressBar').style.width='0%';
  try{
    const response=await fetch('/api/quick-rereg/search',{method:'POST',
      headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
    const data=await response.json();
    if(!response.ok)throw new Error(typeof data.detail==='string'?data.detail:'Проверьте параметры запроса.');
    await watchSearch(true,{reveal:true});
  }catch(error){
    setBusyUi(false);$('statusbar').classList.remove('show');showSearchError(error.message);
  }
}
async function loadQuickOperations(page,keepVisible=false){
  quickController?.abort();
  const store=lastResponse?.store_id;
  const status=$('quickResultMeta');
  if(!keepVisible||!store){$('quickList').replaceChildren();$('quickPager').hidden=true;quickItems=[]}
  if(!store){
    status.textContent='Запросите отчёты по нужным кассам или периоду.';
    return;
  }
  const controller=new AbortController();quickController=controller;
  status.textContent='Читаю отчёты из последней выгрузки…';
  const filters=new URLSearchParams({store_id:store,page:String(page),term:$('quickLocalSearch').value.trim()});
  try{
    const response=await fetch('/api/quick-rereg?'+filters,{cache:'no-store',signal:controller.signal});
    const data=await response.json();
    if(!response.ok)throw new Error(typeof data.detail==='string'?data.detail:'Не удалось загрузить список.');
    if(controller.signal.aborted||store!==lastResponse?.store_id)return;
    quickPage=data.page;quickItems=data.operations;
    if(!data.total_operations){
      status.textContent='В последней выгрузке нет отчётов для перерегистрации. Запросите отчёты по выбранному периоду.';
      return;
    }
    status.textContent=data.total?'Операций найдено: '+data.total+' из '+data.total_operations:'По этому условию операций нет.';
    $('quickList').innerHTML=quickItems.map(({report:r,close,title},index)=>
      '<button class="quick-operation" type="button" data-quick-operation="'+index+'"><span><strong>'+
      esc(r.name||r.kkt_model||r.place||(r.serial?'ККТ № '+r.serial:'ККТ'))+'</strong><small>'+
      esc([r.rnm?'РНМ '+r.rnm:'',r.serial?'ЗН ККТ '+r.serial:''].filter(Boolean).join(' · ')||'РНМ не указан')+
      '</small></span><span class="quick-operation-action"><strong>'+esc(title)+'</strong><small>'+
      esc(r.address||r.place||('ФН '+r.fn))+'</small></span><span class="quick-operation-date">'+
      esc([r.date,r.time].filter(Boolean).join(' '))+'<small>'+(close?'2 документа':'1 документ')+'</small></span></button>'
    ).join('');
    const pages=Math.max(1,Math.ceil(data.total/data.page_size));
    $('quickPager').hidden=pages===1;$('quickPage').textContent='Страница '+quickPage+' из '+pages;
    $('quickPrev').disabled=quickPage===1;$('quickNext').disabled=quickPage===pages;
  }catch(error){
    if(error.name!=='AbortError'&&quickController===controller)status.textContent=error.message;
  }
}
function quickValue(label,value,note=''){
  const text=String(value??'');
  const labelHTML='<small>'+esc(label)+'</small>';
  if(!text)return '<div class="quick-value">'+labelHTML+'<span>Нет данных</span>'+(note?'<small>'+esc(note)+'</small>':'')+'</div>';
  return '<button class="quick-value" type="button" data-quick-copy="'+esc(text)+'" title="Скопировать">'+
    labelHTML+'<strong>'+esc(text)+'</strong>'+(note?'<small>'+esc(note)+'</small>':'')+'</button>';
}
function quickBlock(title,fields){
  return '<section class="quick-block"><h3>'+esc(title)+'</h3><div class="quick-card-grid">'+
    fields.map(field=>quickValue(...field)).join('')+'</div></section>';
}
function quickReportBlock(report){
  const title={registration:'Отчёт о регистрации',reregistration:'Отчёт об изменении параметров регистрации',
               close:'Отчёт о закрытии фискального накопителя'}[report.kind];
  return quickBlock(title,[['Дата получения фискального признака',report.date],['Время получения фискального признака',report.time],
    ['Номер фискального документа',report.fd],['Фискальный признак',report.fpd]]);
}
function openQuickCard(operation){
  const {report:r,close,title,reasons,notes}=operation;
  const replacement=title==='Замена ФН'||title==='Возможная замена ФН';
  const sections=[quickBlock('ККТ',[
    ['Регистрационный номер',r.rnm],['Заводской номер ККТ',r.serial],
    ...(r.kkt_model?[['Модель ККТ',r.kkt_model]]:[]),
  ])];
  if(notes.length)sections.push(...notes.map(note=>'<p class="quick-note">'+esc(note)+'</p>'));
  if(reasons.length>1)sections.push('<p class="quick-meta">'+esc(reasons.join(', '))+'</p>');
  if(close)sections.push(quickReportBlock(close));
  const modelNote=r.model_source||(r.fn?'Сверьте модель по паспорту ФН или реестру ФНС.':'');
  const fnBlock=quickBlock(replacement?'Новые сведения о фискальном накопителе':'Сведения о фискальном накопителе',
    [['Модель фискального накопителя',r.model,modelNote],['Заводской номер ФН',r.fn]]);
  sections.push(...(r.kind==='close'?[quickReportBlock(r),fnBlock]:[fnBlock,quickReportBlock(r)]));
  if(r.kind!=='close'){
    const has=(pattern)=>reasons.some(reason=>pattern.test(reason));
    const initial=r.kind==='registration'&&!replacement,unclear=!reasons.length&&!replacement;
    const settings=[];
    if(initial||unclear||has(/адрес|реквизит/))settings.push(['Адрес расчётов',r.address],['Место расчётов',r.place]);
    if(initial||has(/Смена ОФД/))settings.push(['Оператор фискальных данных',r.ofd],['ИНН ОФД',r.ofd_inn]);
    if(initial||has(/наименование пользователя|реквизит/))settings.push(['Наименование пользователя ККТ',r.user],['ИНН пользователя',r.inn]);
    if(initial||has(/налогообложения|настроек/))settings.push(['Системы налогообложения',r.taxation]);
    if(has(/номера автомата/))settings.push(['Номер автомата',r.machine]);
    if(has(/версии ФФД/))settings.push(['Версия ФФД',r.ffd]);
    if(has(/версии модели ККТ/))settings.push(['Версия ККТ',r.kkt_version]);
    if(settings.length)sections.push(quickBlock('Сведения для регистрации',settings));
    if(initial||unclear||has(/режим|БСО|настроек|Иная причина/)){
      const flags=Object.entries(r.flags).map(([label,on])=>'<li><span>'+esc(label)+'</span><b>'+(on?'Да':'Нет')+'</b></li>');
      sections.push('<section class="quick-block"><h3>Признаки применения ККТ</h3>'+
        (flags.length?'<ul class="quick-flag-list">'+flags.join('')+'</ul>':'<p class="quick-meta">В отчёте нет сведений о признаках применения.</p>')+'</section>');
    }
  }
  for(const document of [close,r].filter(Boolean)){
    const label=close?(document===close?' отчёта о закрытии':r.kind==='registration'?' отчёта о регистрации':' отчёта об изменении'):'';
    sections.push('<details class="raw-details quick-raw" data-quick-raw="'+document.rid+
      '"><summary>Полный ответ API'+label+'</summary><div class="raw-content"><p role="status"></p>'+
      '<button type="button" class="btn mini" data-quick-copy-raw hidden>Копировать JSON</button><pre></pre></div></details>');
  }
  $('quickCardTitle').textContent=title;
  $('quickCardBody').innerHTML=sections.join('');
  const {store_id:store,batch}=lastResponse;
  for(const details of $('quickCardBody').querySelectorAll('[data-quick-raw]')){
    details.addEventListener('toggle',async()=>{
      if(!details.open||details.dataset.loaded)return;
      details.dataset.loaded='1';
      const progress=details.querySelector('p');
      progress.textContent='Загрузка…';
      try{
        const currentStore=batch?.id&&lastResponse?.batch?.id===batch.id?lastResponse.store_id:store;
        const params=new URLSearchParams({store_id:currentStore,row_id:details.dataset.quickRaw,enrich:'true'});
        const response=await fetch('/api/document?'+params,{cache:'no-store'});
        const data=await response.json();
        if(!response.ok)throw new Error('Не удалось получить ответ API. Откройте блок повторно.');
        details.querySelector('pre').textContent=data.raw_json||'';
        details.querySelector('button').hidden=!data.raw_json;
        progress.textContent=data.detail_warning||'';
      }catch(error){progress.textContent=error.message;delete details.dataset.loaded}
    });
  }
  openModal('quickCardModal');
}
$('quickModeBtn').addEventListener('click',()=>{
  history.pushState(null,'',location.pathname+location.search+(isQuickMode()?'':QUICK_HASH));
  setQuickMode(true);
});
window.addEventListener('hashchange',()=>setQuickMode());
$('quickSearchForm').addEventListener('submit',event=>{event.preventDefault();doQuickSearch()});
$('quickTokenAdd').addEventListener('click',addQuickTokens);
$('quickTokenInput').addEventListener('keydown',event=>{if(event.key==='Enter'){event.preventDefault();addQuickTokens()}});
$('quickTokens').addEventListener('click',event=>{
  const button=event.target.closest('[data-quick-chip]');
  if(!button)return;
  const index=Number(button.dataset.quickChip);
  if(index<quickTerms.length)quickTerms.splice(index,1);
  else quickConditions.splice(index-quickTerms.length,1);
  renderQuickTokens();
});
$('quickLocalSearch').addEventListener('input',()=>{
  clearTimeout(quickFilterTimer);quickFilterTimer=setTimeout(()=>loadQuickOperations(1),200);
});
$('quickPrev').addEventListener('click',()=>loadQuickOperations(quickPage-1));
$('quickNext').addEventListener('click',()=>loadQuickOperations(quickPage+1));
$('quickList').addEventListener('click',event=>{
  const button=event.target.closest('[data-quick-operation]');
  if(button){button.focus({preventScroll:true});openQuickCard(quickItems[Number(button.dataset.quickOperation)])}
});
$('quickCardBody').addEventListener('click',async event=>{
  const button=event.target.closest('[data-quick-copy],[data-quick-copy-raw]');
  if(!button)return;
  const text=button.dataset.quickCopy??button.closest('details').querySelector('pre').textContent;
  showCopyToast(await copyText(text)?'Скопировано':'Не удалось скопировать');
});
setQuickMode();
const settingsParams=new URLSearchParams(location.search),requestedLoadSettings=settingsParams.get('load-settings'),requestedSettings=settingsParams.get('settings');
if(requestedLoadSettings!==null||requestedSettings!==null)openLoadSettings(requestedLoadSettings||'all').then(()=>{if(requestedSettings==='history')$('settingsHistory').scrollIntoView({block:'start'})});
</script>
</body>
</html>

""".replace("__APP_VERSION__", VERSION).replace("__RELEASE_LINK__", "https://github.com/" + RELEASE_REPOSITORY if RELEASE_REPOSITORY else "https://ofd-ya.ru/docs/API_OFD_YA.pdf").replace("__RECEIPT_FIELD_LABELS__", json.dumps(RECEIPT_FIELD_LABELS, ensure_ascii=False)).replace("__ZERO_HIDDEN_FIELDS__", json.dumps(sorted(ZERO_HIDDEN_RECEIPT_FIELDS)))
