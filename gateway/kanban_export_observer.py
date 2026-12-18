"""Default-off observer: export the default board's active tasks as one local datagram per notifier tick.

``hermes_cli.kanban_db_notify.count_notify_subs`` calls ``preflight`` before it opens the board and
``observe`` on that same read-only connection after a successful count. The observer opens no
database, writes no file and never retries: whatever is missing, ambiguous, malformed or slow skips
this tick's export and leaves the notifier untouched.

Native task ids leave the process only as keyed HMAC-SHA256 pseudonyms, and logs carry fixed tokens
only. Standard library at import time, so the module can be exercised on its own.
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import json
import logging
import os
import re
import socket
import sqlite3
import stat
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

HERMES_EXPORT_MAX_BYTES = 32_768
HERMES_EXPORT_MAX_TASKS = 128
OBSERVER_DEADLINE_SECONDS = 0.100
OBSERVER_PROGRESS_STEPS = 1_000
MAX_RAW_ID_BYTES = 64  # real task ids are 10 to 14 ASCII bytes
MAX_RAW_STATUS_BYTES = 32  # the longest real status is 9 ASCII bytes

_KEY_BYTES = 32
_MAX_SOCKET_PATH_BYTES = 107  # sockaddr_un.sun_path, less its NUL
_MAX_SAFE_INTEGER = 2**53 - 1
_MAX_INSTANT_MS = 253_402_300_799_999  # 9999-12-31T23:59:59.999Z
_HEARTBEAT_MS_FLOOR = 100_000_000_000  # smaller epochs are seconds
_PROC_SELF_FD = "/proc/self/fd"
_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")
_LIVE_STATUSES = frozenset({"triage", "todo", "ready", "running", "blocked", "review"})
_TERMINAL_STATUSES = frozenset({"done", "archived", "canceled", "cancelled"})
# Any of these can point the default slug at a different file.
_BOARD_OVERRIDE_VARS = ("HERMES_KANBAN_DB", "HERMES_KANBAN_BOARD", "HERMES_KANBAN_HOME", "HERMES_DATA_DIR_SUFFIX")

_HOST_RE = re.compile(r"\A[A-Za-z0-9._-]{1,64}\Z", re.ASCII)
_INSTANT_RE = re.compile(r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z\Z", re.ASCII)
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)

# length() of TEXT stops at the first NUL, so sizes are taken over the BLOB and NUL is refused outright:
# a multi-megabyte cell must never become a Python object.
_ROW_OK = (
    "(typeof(id) = 'text'"
    f" AND length(CAST(id AS BLOB)) BETWEEN 1 AND {MAX_RAW_ID_BYTES}"
    " AND instr(CAST(id AS BLOB), X'00') = 0"
    " AND typeof(status) = 'text'"
    f" AND length(CAST(status AS BLOB)) BETWEEN 1 AND {MAX_RAW_STATUS_BYTES}"
    " AND instr(CAST(status AS BLOB), X'00') = 0"
    " AND typeof(last_heartbeat_at) IN ('null', 'integer'))"
)
# One statement, one read snapshot. row_kind 0: ``tasks`` is an ordinary table (present even when it is
# empty); 1: a row that passed every check; 2: a malformed row, carrying no data. The aliases avoid
# ``id`` because ORDER BY would bind to the alias and abandon the primary-key index.
_EXPORT_SQL = (
    "SELECT 0 AS row_kind, NULL AS id_out, NULL AS status_out, NULL AS hb_out"
    " FROM main.sqlite_master WHERE type = 'table' AND name = 'tasks' AND rootpage > 0"
    " UNION ALL"
    " SELECT row_kind, id_out, status_out, hb_out FROM ("
    f"SELECT CASE WHEN {_ROW_OK} THEN 1 ELSE 2 END AS row_kind,"
    f" CASE WHEN {_ROW_OK} THEN id END AS id_out,"
    f" CASE WHEN {_ROW_OK} THEN status END AS status_out,"
    f" CASE WHEN {_ROW_OK} THEN last_heartbeat_at END AS hb_out"
    " FROM main.tasks INDEXED BY sqlite_autoindex_tasks_1"
    " WHERE status IS NULL OR status NOT IN ('done','archived','canceled','cancelled')"
    f" ORDER BY id LIMIT {HERMES_EXPORT_MAX_TASKS + 1})"
)
_ALLOWED_READS = frozenset(
    {(table, column) for table in ("sqlite_master", "sqlite_schema") for column in ("type", "name", "rootpage")}
    | {("tasks", column) for column in ("id", "status", "last_heartbeat_at")}
)
_ALLOWED_FUNCS = frozenset({"typeof", "length", "instr"})

Identity = tuple[int, int]  # (st_dev, st_ino)
TaskRow = tuple[Any, Any, Any]  # id, status, last_heartbeat_at


class _Skip(Exception):
    """Abandon this tick's export; the only argument is a fixed log token."""


@dataclass(frozen=True)
class BoardPreflight:
    """The board the notifier is about to open, identified by metadata alone."""

    expected_db: Path
    db_identity: Identity
    sidecar_identities: frozenset[Identity]
    expected_uid: int


def _log(token: str) -> None:
    logger.debug("kanban export: %s", token)


# --- Runtime resolution ---


def export_enabled() -> bool:
    return os.environ.get("HQ_HERMES_EXPORT_ENABLED") == "1"


def _clean_absolute(raw: str) -> Optional[Path]:
    """*raw* as a path, or None unless it is absolute with no NUL, empty, ``.`` or ``..`` segment."""
    if not raw.startswith("/") or "\x00" in raw:
        return None
    if any(segment in ("", ".", "..") for segment in raw.split("/")[1:]):
        return None
    return Path(raw)


def resolve_default_board_path() -> Optional[Path]:
    """``<default root>/kanban.db``, or None when anything could select another board."""
    from hermes_cli import kanban_db  # lazy: the module itself stays standard-library only
    from hermes_constants import get_default_hermes_root

    if any(os.environ.get(name) for name in _BOARD_OVERRIDE_VARS) or kanban_db._CURRENT_BOARD_OVERRIDE.get():
        return None
    default_root = get_default_hermes_root()
    raw_home = os.environ.get("HERMES_HOME", "").strip()
    # A named profile's home collapses to the shared root, so the two differ for a secondary gateway.
    if raw_home and Path(raw_home).expanduser() != default_root:
        return None
    return _clean_absolute(str(default_root / "kanban.db"))


def resolve_key_path() -> Optional[Path]:
    raw = os.environ.get("HQ_HERMES_EXPORT_KEY_PATH")
    if not raw:
        config_home = os.environ.get("XDG_CONFIG_HOME")
        base = Path(config_home) if config_home else Path.home() / ".config"
        raw = str(base / "hq-now-hermes" / "exporter-hmac.key")
    return _clean_absolute(raw)


def resolve_socket_path() -> Optional[Path]:
    raw = os.environ.get("HQ_HERMES_EXPORT_SOCK")
    if not raw:
        runtime_dir = os.environ.get("XDG_RUNTIME_DIR")
        if not runtime_dir:
            return None
        raw = str(Path(runtime_dir) / "hq-now-hermes" / "input.sock")
    if len(os.fsencode(raw)) > _MAX_SOCKET_PATH_BYTES:
        return None
    return _clean_absolute(raw)


def resolve_export_host() -> Optional[str]:
    host = os.environ.get("HQ_HERMES_EXPORT_HOST") or socket.gethostname().strip()
    return host if _HOST_RE.fullmatch(host) else None


# --- Metadata-only identity ---


def _identity(st: os.stat_result) -> Identity:
    return st.st_dev, st.st_ino


def _lstat_leaf(path: Path) -> Optional[tuple[os.stat_result, os.stat_result]]:
    """lstat of (parent, leaf) when every component above the leaf is a real directory, else None."""
    parent_st: Optional[os.stat_result] = None
    try:
        for prefix in reversed(path.parents):
            parent_st = os.lstat(prefix)
            if not stat.S_ISDIR(parent_st.st_mode):
                return None
        return (parent_st, os.lstat(path)) if parent_st is not None else None
    except OSError:
        return None


def lstat_regular_no_symlinks(path: Path, *, expected_uid: int) -> Optional[Identity]:
    """Identity of an owned, single-link regular file reached through no symlink; never opens it
    (closing any descriptor on the board would cancel this process's SQLite record locks)."""
    found = _lstat_leaf(path)
    if found is None:
        return None
    leaf = found[1]
    if not stat.S_ISREG(leaf.st_mode) or leaf.st_uid != expected_uid or leaf.st_nlink != 1:
        return None
    return _identity(leaf)


def _sidecar_paths(db_path: Path) -> list[Path]:
    return [db_path.with_name(db_path.name + suffix) for suffix in _SIDECAR_SUFFIXES]


def _lstat_identities(paths: Any) -> frozenset[Identity]:
    found = set()
    for path in paths:
        with contextlib.suppress(FileNotFoundError):
            found.add(_identity(os.lstat(path)))
    return frozenset(found)


def lstat_sidecar_identities(db_path: Path) -> frozenset[Identity]:
    return _lstat_identities(_sidecar_paths(db_path))


# --- Key custody ---


def _is_safe_key(st: os.stat_result, expected_uid: int) -> bool:
    return (stat.S_ISREG(st.st_mode) and st.st_uid == expected_uid and stat.S_IMODE(st.st_mode) == 0o600
            and st.st_nlink == 1 and st.st_size == _KEY_BYTES)


def _pin_directory(directory: Path) -> int:
    """``O_PATH`` descriptor for *directory*, walked from ``/`` without following a symlink."""
    flags = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    fd = os.open("/", flags)
    try:
        for segment in directory.parts[1:]:
            parent, fd = fd, os.open(segment, flags, dir_fd=fd)
            os.close(parent)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _read_pinned_key(pin_fd: int, pin_st: os.stat_result, expected_uid: int) -> Optional[bytes]:
    """Read the already verified inode behind *pin_fd* through procfs, never by its name."""
    magic = f"{_PROC_SELF_FD}/{pin_fd}"
    if _identity(os.stat(magic)) != _identity(pin_st):
        return None
    read_fd = os.open(magic, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    try:
        read_st = os.fstat(read_fd)
        if _identity(read_st) != _identity(pin_st) or not _is_safe_key(read_st, expected_uid):
            return None
        key = os.read(read_fd, _KEY_BYTES + 1)
        return key if len(key) == _KEY_BYTES else None
    finally:
        os.close(read_fd)


def read_key_custody(
    path: Path,
    *,
    expected_uid: int,
    forbidden_paths: frozenset[Path],
    forbidden_identities: frozenset[Identity],
) -> Optional[bytes]:
    """The 32 key bytes, or None on any custody doubt.

    Closing an ordinary descriptor cancels every ``fcntl`` lock this process holds on that inode,
    SQLite's included, even when the descriptor was opened by mistake. So a name is only ever opened
    with ``O_PATH`` (which cannot lock or unlock), all checks run on that pin, and the single ordinary
    open goes through the pin itself. A rename at any moment cannot redirect it to the board.
    """
    if _clean_absolute(str(path)) is None or path in forbidden_paths:
        return None
    with contextlib.ExitStack() as fds:
        try:
            parent_fd = _pin_directory(path.parent)
            fds.callback(os.close, parent_fd)
            parent_st = os.fstat(parent_fd)
            if parent_st.st_uid != expected_uid or stat.S_IMODE(parent_st.st_mode) != 0o700:
                return None
            named_st = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
            if not _is_safe_key(named_st, expected_uid) or _identity(named_st) in forbidden_identities:
                return None
            pin_fd = os.open(path.name, os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent_fd)
            fds.callback(os.close, pin_fd)
            pin_st = os.fstat(pin_fd)
            if _identity(pin_st) != _identity(named_st) or not _is_safe_key(pin_st, expected_uid):
                return None
            # Sampled again after the pin: a sidecar may have appeared since the caller looked.
            if _identity(pin_st) in forbidden_identities | _lstat_identities(forbidden_paths):
                return None
            return _read_pinned_key(pin_fd, pin_st, expected_uid)
        except OSError:
            return None


# --- Bounded read ---


def _authorizer(action: int, arg1: Any, arg2: Any, dbname: Any, source: Any) -> int:
    if source is not None:  # reached through a view or trigger
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_SELECT:
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_READ and dbname == "main" and (arg1, arg2) in _ALLOWED_READS:
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION and arg2 in _ALLOWED_FUNCS:
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def _fetch_raw_rows(conn: sqlite3.Connection) -> tuple[int, list[tuple[Any, ...]]]:
    """(UTC milliseconds just before the read, raw rows) from the one guarded statement."""
    try:
        # The caller closes this connection right after the observer, so the timeout is not restored.
        conn.execute("PRAGMA busy_timeout = 0").close()
        conn.set_authorizer(_authorizer)
        started = time.monotonic()
        deadline = started + OBSERVER_DEADLINE_SECONDS
        conn.set_progress_handler(lambda: 1 if time.monotonic() >= deadline else 0, OBSERVER_PROGRESS_STEPS)
        cur = conn.cursor()
        try:
            collected_at_ms = time.time_ns() // 1_000_000
            cur.execute(_EXPORT_SQL)
            raw_rows = cur.fetchall()
        finally:
            cur.close()
        # The progress handler is cooperative: a short statement can be late without ever calling it.
        late = time.monotonic() - started >= OBSERVER_DEADLINE_SECONDS
    except sqlite3.Error:
        raise _Skip("drop_sql") from None
    finally:
        with contextlib.suppress(Exception):
            conn.set_progress_handler(None, 0)
        with contextlib.suppress(Exception):
            conn.set_authorizer(None)
    if late:
        raise _Skip("drop_deadline")
    return collected_at_ms, raw_rows


def _task_rows(raw_rows: list[tuple[Any, ...]]) -> list[TaskRow]:
    if any(row[0] not in (0, 1) for row in raw_rows):
        raise _Skip("drop_invalid")
    rows = [(row[1], row[2], row[3]) for row in raw_rows if row[0] == 1]
    if len(raw_rows) - len(rows) != 1:  # exactly one ordinary-table sentinel
        raise _Skip("drop_invalid")
    if len(rows) > HERMES_EXPORT_MAX_TASKS:
        raise _Skip("drop_overflow")
    return rows


# --- Normalization and wire document ---


def compute_opaque_id(key: bytes, host: str, native_id: str) -> str:
    """Keyed pseudonym over the compact UTF-8 JSON ``["hermes",host,"kanban_task",native_id]``."""
    if type(key) is not bytes or len(key) != _KEY_BYTES:
        raise ValueError("key_unsafe")
    if type(host) is not str or not host:
        raise ValueError("host_invalid")
    if type(native_id) is not str or not native_id:
        raise ValueError("native_id_invalid")
    payload = json.dumps(["hermes", host, "kanban_task", native_id], separators=(",", ":"), ensure_ascii=False)
    return hmac.new(key, payload.encode("utf-8"), hashlib.sha256).hexdigest()[:32]


def normalize_status(raw: Any) -> Optional[str]:
    """Wire status, or None when the value is malformed (a terminal status here means the filter failed)."""
    if type(raw) is not str or not raw.strip() or raw in _TERMINAL_STATUSES:
        return None
    return raw if raw in _LIVE_STATUSES else "unknown"


def format_instant_ms(ms: int) -> str:
    seconds, millis = divmod(ms, 1000)
    instant = f"{(_EPOCH_UTC + timedelta(seconds=seconds)).replace(tzinfo=None).isoformat()}.{millis:03d}Z"
    if not _INSTANT_RE.fullmatch(instant):
        raise ValueError("instant_invalid")
    return instant


def normalize_heartbeat(raw: Any) -> tuple[bool, Optional[str]]:
    """(accepted, instant): epochs below the floor are seconds, the rest milliseconds."""
    if raw is None:
        return True, None
    if type(raw) is not int or not 0 < raw <= _MAX_SAFE_INTEGER:
        return False, None
    ms = raw * 1000 if raw < _HEARTBEAT_MS_FLOOR else raw
    return (True, format_instant_ms(ms)) if ms <= _MAX_INSTANT_MS else (False, None)


def _is_bounded_text(value: Any, max_bytes: int) -> bool:
    return type(value) is str and "\x00" not in value and 1 <= len(value.encode("utf-8")) <= max_bytes


def _wire_task(row: TaskRow, key: bytes, host: str) -> Optional[tuple[str, dict[str, Optional[str]]]]:
    """(opaque id, wire task), or None when any cell is malformed."""
    native_id, raw_status, raw_heartbeat = row
    if not _is_bounded_text(native_id, MAX_RAW_ID_BYTES) or not _is_bounded_text(raw_status, MAX_RAW_STATUS_BYTES):
        return None
    status = normalize_status(raw_status)
    accepted, heartbeat_at = normalize_heartbeat(raw_heartbeat)
    if status is None or not accepted:
        return None
    opaque_id = compute_opaque_id(key, host, native_id)
    return opaque_id, {"id": opaque_id, "status": status, "heartbeatAt": heartbeat_at}


def build_export_document(rows: list[TaskRow], *, collected_at_ms: int, key: bytes, host: str) -> Optional[bytes]:
    """Compact UTF-8 ``HermesExportV1`` JSON, or None: one bad row discards the whole observation."""
    if len(rows) > HERMES_EXPORT_MAX_TASKS:
        return None
    try:
        by_id = {}
        for row in rows:
            entry = _wire_task(row, key, host)
            if entry is None or entry[0] in by_id:
                return None
            by_id[entry[0]] = entry[1]
        tasks = [by_id[opaque_id] for opaque_id in sorted(by_id)]
        document = {"version": 1, "collectedAt": format_instant_ms(collected_at_ms), "data": {"tasks": tasks}}
        payload = json.dumps(document, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    except (ValueError, OverflowError):  # lone surrogates, bad key or host, clock out of range
        return None
    return payload if len(payload) <= HERMES_EXPORT_MAX_BYTES else None


# --- Transport ---


def _is_trusted_socket(sock_path: Path, expected_uid: int) -> bool:
    found = _lstat_leaf(sock_path)
    if found is None:
        return False
    parent, leaf = found
    return (parent.st_uid == expected_uid and stat.S_IMODE(parent.st_mode) == 0o700
            and stat.S_ISSOCK(leaf.st_mode) and leaf.st_uid == expected_uid
            and stat.S_IMODE(leaf.st_mode) == 0o600 and leaf.st_nlink == 1)


def send_datagram(sock_path: Path, payload: bytes, *, expected_uid: int) -> bool:
    """One nonblocking send; an absent, unsafe or full receiver drops the document for good."""
    if len(payload) > HERMES_EXPORT_MAX_BYTES or not _is_trusted_socket(sock_path, expected_uid):
        return False
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM | socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC) as sock:
            return sock.sendto(payload, str(sock_path)) == len(payload)
    except OSError:
        return False


# --- Observer ---


def _require_same_board(state: BoardPreflight) -> None:
    path = state.expected_db
    try:
        same = (lstat_regular_no_symlinks(path, expected_uid=state.expected_uid) == state.db_identity
                and path.resolve(strict=True) == path)
    except OSError:
        same = False
    if not same:
        raise _Skip("skip_identity")


class DefaultBoardExportObserver:
    """Two-phase hook for ``count_notify_subs``.

    ``sqlite3`` exposes no descriptor to ``fstat``, so the board is pinned by comparing its
    (device, inode) before the connect, after the count and after the read. Any difference skips.
    """

    def preflight(self, raw_path: Path, resolved_path: Path) -> Optional[BoardPreflight]:
        """Metadata-only check that the notifier is about to open the real default board."""
        expected_db = resolve_default_board_path() if sys.platform == "linux" else None
        if expected_db is None:
            _log("skip_override")
            return None
        uid = os.getuid()  # windows-footgun: ok — Linux only, checked above
        if raw_path == expected_db and resolved_path == expected_db:
            identity = lstat_regular_no_symlinks(expected_db, expected_uid=uid)
            if identity is not None:
                return BoardPreflight(expected_db, identity, lstat_sidecar_identities(expected_db), uid)
        _log("skip_identity")
        return None

    def observe(self, conn: sqlite3.Connection, preflight_state: BoardPreflight) -> None:
        """Read, pseudonymize and send one observation over the notifier's own connection."""
        try:
            self._export(conn, preflight_state)
        except _Skip as skip:
            _log(skip.args[0])

    def _export(self, conn: sqlite3.Connection, state: BoardPreflight) -> None:
        _require_same_board(state)
        host, sock_path, key_path = resolve_export_host(), resolve_socket_path(), resolve_key_path()
        if host is None:
            raise _Skip("skip_setup")
        if sock_path is None:
            raise _Skip("skip_socket")
        if conn.in_transaction:
            raise _Skip("skip_tx")
        key = None if key_path is None else read_key_custody(
            key_path,
            expected_uid=state.expected_uid,
            forbidden_paths=frozenset({state.expected_db, *_sidecar_paths(state.expected_db)}),
            forbidden_identities=frozenset({state.db_identity}) | state.sidecar_identities
            | lstat_sidecar_identities(state.expected_db),
        )
        if key is None:
            raise _Skip("skip_key")
        collected_at_ms, raw_rows = _fetch_raw_rows(conn)
        _require_same_board(state)
        payload = build_export_document(_task_rows(raw_rows), collected_at_ms=collected_at_ms, key=key, host=host)
        if payload is None:
            raise _Skip("drop_invalid")
        if not send_datagram(sock_path, payload, expected_uid=state.expected_uid):
            raise _Skip("drop_send")


def make_export_observer() -> Optional[DefaultBoardExportObserver]:
    return DefaultBoardExportObserver() if export_enabled() else None
