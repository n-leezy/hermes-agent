"""The default-off board export observer and its hook in the kanban notifier.

Covers setup isolation, key custody under renames (a board's POSIX record locks must survive),
board identity around the notifier's connect, syscall parity with the hook off, the bounded read,
and the wire document and its transport. Everything runs on disposable boards.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import tracemalloc
from pathlib import Path
from types import SimpleNamespace

import pytest

from gateway import kanban_export_observer as obs
from gateway import kanban_watchers_notifier as notifier
from gateway.config import Platform
from gateway.run import GatewayRunner
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_db_notify as kbn

pytestmark = pytest.mark.platforms("linux")

OBSERVER_MODULE = "gateway.kanban_export_observer"
REPO = Path(__file__).resolve().parents[2]
HOST = "test-host"
KEY = bytes(range(32))
NOW_MS = 1_700_000_000_123
DEADLINE = obs.OBSERVER_DEADLINE_SECONDS
TOKENS = {"skip_setup", "skip_override", "skip_identity", "skip_key", "skip_socket", "skip_tx",
          "drop_sql", "drop_deadline", "drop_overflow", "drop_invalid", "drop_send"}
INSERT_TASK = "INSERT INTO tasks (id, title, status, created_at, last_heartbeat_at) VALUES (?, ?, ?, 1, ?)"
# The two tables the observer path touches, without the real schema's NOT NULL constraints.
LOOSE_TASKS = "CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT, status TEXT, last_heartbeat_at INTEGER);"
SUBS = "CREATE TABLE kanban_notify_subs (task_id TEXT, notifier_profile TEXT);"


class RecordingAdapter:
    def __init__(self):
        self.sent = []

    async def send(self, chat_id, text, metadata=None):
        self.sent.append({"chat_id": chat_id, "text": text})


class Rig:
    """A disposable home with a default board, a key and a bound receiver."""

    def __init__(self, root: Path, sock_dir: Path):
        self.root = root
        self.home = root / "hermes-home"
        self.home.mkdir()
        self.db = self.home / "kanban.db"
        self.key_dir = root / "keys"
        self.key_dir.mkdir(mode=0o700)
        self.key = self.key_dir / "exporter.key"
        write_private(self.key, KEY)
        self.sock = sock_dir / "input.sock"
        self.receiver = bind_receiver(self.sock)

    def init_board(self, *tasks: tuple) -> None:
        kb.init_db()
        self.add_tasks(*tasks)

    def add_tasks(self, *tasks: tuple) -> None:
        with contextlib.closing(sqlite3.connect(self.db)) as conn, conn:
            conn.executemany(INSERT_TASK, [(tid, f"title of {tid}", status, hb) for tid, status, hb in tasks])

    def custom_board(self, *scripts: str) -> None:
        with contextlib.closing(sqlite3.connect(self.db)) as conn:
            conn.executescript("".join(scripts))

    def count(self) -> int:
        return kbn.count_notify_subs(board="default", observer=obs.make_export_observer())

    def received(self) -> list[bytes]:
        payloads = []
        with contextlib.suppress(BlockingIOError):
            while True:
                payloads.append(self.receiver.recv(1 << 17))
        return payloads

    def exported(self) -> dict:
        (payload,) = self.received()
        return json.loads(payload)


def write_private(path: Path, data: bytes, mode: int = 0o600) -> None:
    path.write_bytes(data)
    path.chmod(mode)


def bind_receiver(path: Path) -> socket.socket:
    receiver = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM | socket.SOCK_NONBLOCK)
    receiver.bind(str(path))
    path.chmod(0o600)
    return receiver


@pytest.fixture(autouse=True)
def unhurried(monkeypatch):
    """A loaded test machine must not trip the real deadline; its own tests drive a fake clock."""
    monkeypatch.setattr(obs, "OBSERVER_DEADLINE_SECONDS", 3600.0)


@pytest.fixture
def rig(tmp_path, monkeypatch):
    # sun_path holds 107 bytes, too few for pytest's nested directories.
    with tempfile.TemporaryDirectory(prefix="kx") as sock_dir:
        rig = Rig(tmp_path.resolve(), Path(sock_dir).resolve())
        for name in ("HERMES_KANBAN_DB", "HERMES_KANBAN_BOARD", "HERMES_KANBAN_HOME", "HERMES_DATA_DIR_SUFFIX"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("HERMES_HOME", str(rig.home))
        monkeypatch.setenv("HQ_HERMES_EXPORT_ENABLED", "1")
        monkeypatch.setenv("HQ_HERMES_EXPORT_KEY_PATH", str(rig.key))
        monkeypatch.setenv("HQ_HERMES_EXPORT_SOCK", str(rig.sock))
        monkeypatch.setenv("HQ_HERMES_EXPORT_HOST", HOST)
        yield rig
        rig.receiver.close()


@pytest.fixture
def debug_log(caplog):
    caplog.set_level(logging.DEBUG)
    return caplog


def export_tokens(caplog) -> list[str]:
    prefix = "kanban export: "
    tokens = [r.getMessage()[len(prefix):] for r in caplog.records if r.getMessage().startswith(prefix)]
    assert set(tokens) <= TOKENS
    return tokens


def make_runner(*, connected: bool = True) -> GatewayRunner:
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: RecordingAdapter()} if connected else {}
    runner._kanban_sub_fail_counts = {}
    return runner


def collect(runner=None) -> list[dict]:
    return notifier._notifier_collect(
        runner or make_runner(), kb, notifier_profile="default", gc_due=False, gc_retention_days=30)


def completed_task(*, board: str | None = None, subscribe: bool) -> str:
    with contextlib.closing(kbc.connect(board=board)) as conn:
        tid = kb.create_task(conn, title="SENTINEL-TITLE", assignee="worker")
        if subscribe:
            kbn.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1", notifier_profile="default")
        kb.complete_task(conn, tid, summary="SENTINEL-SUMMARY")
        return tid


class ConnectSpy:
    """Counts writable opens per board without changing them."""

    def __init__(self, monkeypatch):
        self.boards = []
        real = kbc.connect

        def connect(*args, **kwargs):
            self.boards.append(kwargs.get("board"))
            return real(*args, **kwargs)

        monkeypatch.setattr(kbc, "connect", connect)


# --- Setup and callback isolation ---


class FailingImport:
    """Meta-path finder that raises when the observer module is imported."""

    def __init__(self, error: BaseException | None):
        self.error = error
        self.attempts = 0

    def find_spec(self, name, path=None, target=None):
        if name == OBSERVER_MODULE:
            self.attempts += 1
            if self.error is not None:
                raise self.error


def forget_observer(monkeypatch, error: BaseException | None) -> FailingImport:
    finder = FailingImport(error)
    monkeypatch.delitem(sys.modules, OBSERVER_MODULE, raising=False)
    monkeypatch.setattr(sys, "meta_path", [finder, *sys.meta_path])
    return finder


def break_hook(monkeypatch, site: str, error: BaseException) -> None:
    if site == "import":
        forget_observer(monkeypatch, error)
        return

    def fail(*_args, **_kwargs):
        raise error

    if site == "factory":
        monkeypatch.setattr(obs, "make_export_observer", fail)
    else:
        monkeypatch.setattr(obs.DefaultBoardExportObserver, site, fail)


@pytest.mark.parametrize("flag", [None, "", "0", "true", "1 ", "on"])
def test_flag_other_than_one_never_imports_the_observer(rig, monkeypatch, flag):
    rig.init_board(("t_1", "ready", None))
    if flag is None:
        monkeypatch.delenv("HQ_HERMES_EXPORT_ENABLED")
    else:
        monkeypatch.setenv("HQ_HERMES_EXPORT_ENABLED", flag)
    finder = forget_observer(monkeypatch, None)
    calls = []
    real = kbn.count_notify_subs
    monkeypatch.setattr(kbn, "count_notify_subs", lambda *a, **k: calls.append((a, k)) or real(*a, **k))

    assert collect() == []

    assert finder.attempts == 0 and OBSERVER_MODULE not in sys.modules
    assert calls == [((), {"board": "default", "notifier_profiles": {"default"}, "include_unowned": False})]
    assert rig.received() == []


@pytest.mark.parametrize("subscribed", [False, True])
@pytest.mark.parametrize("error", [ImportError("SECRET-TEXT"), RuntimeError("SECRET-TEXT")], ids=["import", "runtime"])
@pytest.mark.parametrize("site", ["import", "factory", "preflight", "observe"])
def test_hook_failure_keeps_count_tick_and_logs_clean(rig, monkeypatch, debug_log, site, error, subscribed):
    kb.init_db()
    default_task = completed_task(subscribe=subscribed)
    kb.create_board("second")
    second_task = completed_task(board="second", subscribe=True)
    break_hook(monkeypatch, site, error)
    opened = ConnectSpy(monkeypatch)
    counts = []
    real = kbn.count_notify_subs

    def counting(**kwargs):
        counts.append((kwargs["board"], real(**kwargs)))
        return counts[-1][1]

    monkeypatch.setattr(kbn, "count_notify_subs", counting)

    claimed = [row["task"].id for row in collect()]

    assert counts == [("default", int(subscribed)), ("second", 1)]
    assert claimed == ([default_task] if subscribed else []) + [second_task]
    # A zero count stays a zero count: the hook never causes the writable fallback.
    assert opened.boards == (["default"] if subscribed else []) + ["second"]
    assert "SECRET-TEXT" not in debug_log.text
    assert rig.received() == []
    assert export_tokens(debug_log) == (["skip_setup"] if site in ("import", "factory") else [])


@pytest.mark.parametrize("error", [KeyboardInterrupt, SystemExit, asyncio.CancelledError])
@pytest.mark.parametrize("site", ["import", "factory", "preflight", "observe"])
def test_shutdown_exceptions_propagate(rig, monkeypatch, site, error):
    rig.init_board()
    break_hook(monkeypatch, site, error())
    with pytest.raises(error):
        collect()


def test_only_the_default_board_gets_an_observer(rig, monkeypatch):
    rig.init_board()
    kb.create_board("second")
    seen = {}
    monkeypatch.setattr(kbn, "count_notify_subs", lambda **kwargs: seen.update({kwargs["board"]: kwargs}) or 0)
    collect()
    assert "observer" in seen["default"] and "observer" not in seen["second"]


# --- Baseline controls ---


def test_zero_subscriptions_export_without_a_writable_open(rig, monkeypatch):
    rig.init_board(("t_1", "ready", 1_700_000_000), ("t_2", "done", None), ("t_3", "scheduled", None))
    opened = ConnectSpy(monkeypatch)
    assert collect() == []
    assert opened.boards == []
    document = rig.exported()
    assert {(t["status"], t["heartbeatAt"]) for t in document["data"]["tasks"]} == {
        ("ready", "2023-11-14T22:13:20.000Z"), ("unknown", None)}


def test_active_subscription_delivers_the_same_with_the_hook_on(rig, monkeypatch):
    kb.init_db()
    rig.add_tasks(("t_1", "running", None))
    real_sleep = asyncio.sleep
    texts = {}
    for flag in ("0", "1"):
        monkeypatch.setenv("HQ_HERMES_EXPORT_ENABLED", flag)
        tid = completed_task(subscribe=True)
        runner = make_runner()

        async def fake_sleep(delay, runner=runner):
            if delay != 5:
                runner._running = False
            await real_sleep(0)

        with monkeypatch.context() as patch:
            patch.setattr(asyncio, "sleep", fake_sleep)
            asyncio.run(runner._kanban_notifier_watcher(interval=1))
        texts[flag] = [m["text"].replace(tid, "<id>") for m in runner.adapters[Platform.TELEGRAM].sent]
    assert texts["1"] == texts["0"] and len(texts["1"]) == 1
    assert [t["status"] for t in rig.exported()["data"]["tasks"]] == ["running"]


def test_missing_board_counts_zero_and_creates_nothing(rig):
    assert rig.count() == 0
    assert not rig.db.exists() and rig.received() == []


def test_missing_subscription_table_counts_zero_without_export(rig):
    rig.custom_board(LOOSE_TASKS, "INSERT INTO tasks VALUES ('t_1', '', 'ready', NULL);")
    assert rig.count() == 0
    assert rig.received() == []


def test_no_connected_adapter_skips_the_tick(rig, monkeypatch):
    rig.init_board(("t_1", "ready", None))
    monkeypatch.setattr(kbn, "count_notify_subs", lambda **_: pytest.fail("board opened"))
    assert collect(make_runner(connected=False)) == []
    assert rig.received() == []


def test_explicit_db_path_never_reaches_the_observer(rig):
    rig.init_board(("t_1", "ready", None))
    assert kbn.count_notify_subs(db_path=rig.db, observer=obs.make_export_observer()) == 0
    assert rig.received() == []


# --- Key custody and POSIX record locks ---

LOCK_PROBE = """
import fcntl, sys
with open(sys.argv[1], "r+b") as f:
    try:
        fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(7)
"""


def lock_is_held(path: Path) -> bool:
    """Ask another process: POSIX record locks are invisible to the process that holds them."""
    done = subprocess.run([sys.executable, "-I", "-c", LOCK_PROBE, str(path)], timeout=60, check=False)
    assert done.returncode in (0, 7)
    return done.returncode == 7


class OpenLog:
    """Records every ``os.open`` and runs a swap immediately before the first matching one."""

    def __init__(self, monkeypatch, before=None, swap=None):
        self.calls: list[tuple[str, int]] = []
        real = os.open

        def spy(path, flags, *args, **kwargs):
            nonlocal swap
            if swap is not None and before(str(path), flags):
                swap, run = None, swap
                run()
            self.calls.append((str(path), flags))
            return real(path, flags, *args, **kwargs)

        monkeypatch.setattr(obs.os, "open", spy)

    @property
    def ordinary(self) -> list[str]:
        return [path for path, flags in self.calls if not flags & os.O_PATH]

    @property
    def pins(self) -> list[str]:
        return [path for path, flags in self.calls if flags & os.O_PATH and not flags & os.O_DIRECTORY]


def is_leaf_pin(_path: str, flags: int) -> bool:
    return bool(flags & os.O_PATH) and not flags & os.O_DIRECTORY


def is_pinned_read(path: str, _flags: int) -> bool:
    return re.fullmatch(r"/proc/self/fd/\d+", path) is not None


@pytest.fixture
def custody(tmp_path):
    """A locked board shaped exactly like a key, so only the identity checks protect it."""
    import fcntl

    root = tmp_path.resolve() / "custody"
    root.mkdir(mode=0o700)
    db, key = root / "kanban.db", root / "exporter.key"
    write_private(db, b"D" * 32)
    write_private(key, KEY)
    holder = os.open(db, os.O_RDWR)
    fcntl.lockf(holder, fcntl.LOCK_EX)
    case = SimpleNamespace(root=root, db=db, key=key)

    def load(path=key):
        paths = frozenset({db, *(db.with_name(db.name + s) for s in ("-wal", "-shm", "-journal"))})
        st = os.lstat(db) if db.exists() else os.fstat(holder)
        return obs.read_key_custody(
            path, expected_uid=os.getuid(), forbidden_paths=paths,
            forbidden_identities=frozenset({(st.st_dev, st.st_ino)}) | obs.lstat_sidecar_identities(db))

    case.load = load
    case.open_fds = lambda: len(os.listdir("/proc/self/fd"))
    yield case
    os.close(holder)


def test_lock_probe_detects_a_lock_lost_to_open_by_name(custody):
    """Control: check by name, swap, open by name, reject, close — the hazard the loader avoids."""
    assert lock_is_held(custody.db)
    os.rename(custody.db, custody.key)
    os.close(os.open(custody.key, os.O_RDONLY | os.O_NOFOLLOW))
    assert not lock_is_held(custody.key)


def test_safe_key_is_read_through_its_pin(custody, monkeypatch):
    log = OpenLog(monkeypatch)
    before = custody.open_fds()
    assert custody.load() == KEY
    assert custody.open_fds() == before
    assert log.pins == ["exporter.key"]
    assert len(log.ordinary) == 1 and is_pinned_read(log.ordinary[0], 0)
    assert lock_is_held(custody.db)


def _fifo(c):
    c.key.unlink()
    os.mkfifo(c.key, 0o600)


def _directory(c):
    c.key.unlink()
    c.key.mkdir(mode=0o600)


def _symlink_to(target):
    def mutate(c):
        real = c.root / "real.key"
        c.key.rename(real)
        c.key.symlink_to(real if target == "key" else c.db)
    return mutate


UNSAFE_KEYS = {
    "missing": lambda c: c.key.unlink(),
    "mode-0644": lambda c: c.key.chmod(0o644),
    "mode-0400": lambda c: c.key.chmod(0o400),
    "parent-0755": lambda c: c.root.chmod(0o755),
    "symlink-to-key": _symlink_to("key"),
    "symlink-to-board": _symlink_to("board"),
    "hard-linked": lambda c: os.link(c.key, c.root / "alias"),
    "fifo": _fifo,
    "directory": _directory,
    "31-bytes": lambda c: write_private(c.key, b"k" * 31),
    "33-bytes": lambda c: write_private(c.key, b"k" * 33),
    "hard-link-to-board": lambda c: (c.key.unlink(), os.link(c.db, c.key)),
    "sidecar-inode": lambda c: (c.key.unlink(), write_private(c.root / "kanban.db-wal", b"w" * 32),
                                os.link(c.root / "kanban.db-wal", c.key)),
}


@pytest.mark.parametrize("case", UNSAFE_KEYS)
def test_unsafe_key_is_refused_without_an_ordinary_open(custody, monkeypatch, case):
    UNSAFE_KEYS[case](custody)
    log = OpenLog(monkeypatch)
    before = custody.open_fds()
    assert custody.load() is None
    assert log.ordinary == [] and log.pins == []
    assert custody.open_fds() == before
    assert lock_is_held(custody.db)


def test_key_of_another_owner_is_refused(custody, monkeypatch):
    log = OpenLog(monkeypatch)
    assert obs.read_key_custody(custody.key, expected_uid=os.getuid() + 1, forbidden_paths=frozenset(),
                                forbidden_identities=frozenset()) is None
    assert log.ordinary == []


def test_symlinked_key_parent_is_refused(custody, monkeypatch):
    alias = custody.root.with_name("alias")
    alias.symlink_to(custody.root)
    log = OpenLog(monkeypatch)
    assert custody.load(alias / "exporter.key") is None
    assert log.ordinary == [] and log.pins == []


@pytest.mark.parametrize("name", ["kanban.db", "kanban.db-wal", "kanban.db-shm", "kanban.db-journal"])
def test_key_path_naming_the_board_is_refused_before_any_open(custody, monkeypatch, name):
    if name != "kanban.db":
        write_private(custody.root / name, b"s" * 32)
    log = OpenLog(monkeypatch)
    assert custody.load(custody.root / name) is None
    assert log.calls == []
    assert lock_is_held(custody.db)


def _swap_in_board(c):
    c.key.rename(c.root / "aside.key")
    c.db.rename(c.key)


def _swap_in_other_key(c):
    write_private(c.root / "other.key", b"o" * 32)
    c.key.rename(c.root / "aside.key")
    (c.root / "other.key").rename(c.key)


@pytest.mark.parametrize("swap", [_swap_in_board, _swap_in_other_key])
def test_swap_before_the_pin_is_rejected_on_the_pin(custody, monkeypatch, swap):
    log = OpenLog(monkeypatch, is_leaf_pin, lambda: swap(custody))
    assert custody.load() is None
    assert len(log.pins) == 1 and log.ordinary == []
    assert lock_is_held(custody.key if swap is _swap_in_board else custody.db)


def test_sidecar_moved_under_the_key_name_is_refused_without_a_pin(custody, monkeypatch):
    sidecar = custody.root / "kanban.db-wal"
    write_private(sidecar, b"w" * 32)
    identities = obs.lstat_sidecar_identities(custody.db)
    os.replace(sidecar, custody.key)
    log = OpenLog(monkeypatch)
    assert obs.read_key_custody(custody.key, expected_uid=os.getuid(), forbidden_paths=frozenset({custody.db}),
                                forbidden_identities=identities) is None
    assert log.pins == [] and log.ordinary == []


def test_key_that_becomes_a_sidecar_before_the_resample_is_rejected(custody, monkeypatch):
    """The caller's identities predate this sidecar; only the sample after the pin can see it."""
    real = obs._lstat_identities

    def late_sidecar(paths):
        if not (custody.root / "kanban.db-wal").exists():
            custody.key.rename(custody.root / "kanban.db-wal")
        return real(paths)

    log = OpenLog(monkeypatch, is_leaf_pin, lambda: monkeypatch.setattr(obs, "_lstat_identities", late_sidecar))
    assert custody.load() is None
    assert len(log.pins) == 1 and log.ordinary == []


def test_key_renamed_aside_after_the_pin_still_reads_the_pinned_key(custody, monkeypatch):
    log = OpenLog(monkeypatch, is_pinned_read, lambda: _swap_in_board(custody))
    assert custody.load() == KEY
    assert len(log.ordinary) == 1
    assert lock_is_held(custody.key)


def test_key_overwritten_after_the_pin_fails_closed(custody, monkeypatch):
    log = OpenLog(monkeypatch, is_pinned_read, lambda: os.replace(custody.db, custody.key))
    assert custody.load() is None
    assert len(log.ordinary) == 1
    assert lock_is_held(custody.key)


def test_without_procfs_the_key_is_never_opened_by_name(custody, monkeypatch):
    monkeypatch.setattr(obs, "_PROC_SELF_FD", str(custody.root / "no-procfs"))
    log = OpenLog(monkeypatch)
    assert custody.load() is None
    assert log.ordinary == [] and len(log.pins) == 1
    assert lock_is_held(custody.db)


@pytest.mark.parametrize("suffix", ["", "-wal", "-shm"])
def test_key_path_pointing_at_the_live_board_skips_and_keeps_the_count(rig, monkeypatch, debug_log, suffix):
    rig.init_board(("t_1", "ready", None))
    monkeypatch.setenv("HQ_HERMES_EXPORT_KEY_PATH", str(rig.db) + suffix)
    with contextlib.closing(sqlite3.connect(rig.db)) as owner:
        owner.execute("SELECT count(*) FROM tasks").fetchone()  # keeps both sidecars present
        log = OpenLog(monkeypatch)
        assert rig.count() == 0
    assert log.calls == []
    assert rig.received() == [] and export_tokens(debug_log) == ["skip_key"]


# --- Syscall traces ---

needs_strace = pytest.mark.skipif(shutil.which("strace") is None, reason="strace is not installed")

LOADER_CHILD = """
import os, sys
from pathlib import Path
from gateway.kanban_export_observer import read_key_custody
db, key = Path(sys.argv[1]), Path(sys.argv[2])
st = os.lstat(db)
def mark(name):
    try:
        os.open("/nonexistent-mark/" + name, os.O_RDONLY)
    except OSError:
        pass
mark("begin")
found = read_key_custody(key, expected_uid=os.getuid(),
                         forbidden_paths=frozenset(Path(str(db) + s) for s in ("", "-wal", "-shm", "-journal")),
                         forbidden_identities=frozenset({(st.st_dev, st.st_ino)}))
mark("end")
sys.exit(0 if (found is None) == (sys.argv[3] == "reject") else 3)
"""

# One fixed lifecycle. Every phase is bracketed by failing opens of a marker path.
LIFECYCLE_CHILD = """
import contextlib, json, logging, os, sqlite3, sys
from types import SimpleNamespace
from gateway import kanban_watchers_notifier as notifier
from gateway.config import Platform
from hermes_cli import kanban_db as kb, kanban_db_connect, kanban_db_notify as kbn

db = os.path.join(os.environ["HERMES_HOME"], "kanban.db")
real_open = os.open

def mark(name):
    with contextlib.suppress(OSError):
        real_open("/nonexistent-mark/" + name, os.O_RDONLY)

if os.environ.get("HQ_HERMES_EXPORT_ENABLED") == "1":
    from gateway import kanban_export_observer as obs
    obs.OBSERVER_DEADLINE_SECONDS = 3600
    for phase in ("preflight", "observe"):
        def traced(self, *args, _real=getattr(obs.DefaultBoardExportObserver, phase), _phase=phase):
            mark("hook-begin")
            try:
                return _real(self, *args)
            finally:
                mark("hook-end")
        setattr(obs.DefaultBoardExportObserver, phase, traced)

runner = SimpleNamespace(adapters={Platform.TELEGRAM: object()}, _owns_kanban_dispatcher_lock=lambda: True)

def tick(name):
    mark("begin-" + name)
    notifier._notifier_collect(runner, kb, notifier_profile="default", gc_due=False, gc_retention_days=30)
    mark("end-" + name)
    state[name] = {s: os.path.getsize(db + s) if os.path.exists(db + s) else None for s in ("", "-wal", "-shm")}

state = {}
assert not os.path.exists(db + "-wal") and not os.path.exists(db + "-shm")
tick("closed")
owner = sqlite3.connect(db)
owner.execute("UPDATE tasks SET status = 'running' WHERE id = 't_1'")
owner.commit()
tick("owner-open")
owner.close()
state["after-close"] = {s: os.path.exists(db + s) for s in ("-wal", "-shm")}
tick("reclosed")
probe = sqlite3.connect(db)
state["versions"] = [probe.execute("PRAGMA " + p).fetchone()[0] for p in ("schema_version", "user_version")]
probe.close()
print(json.dumps(state))
"""
TRACED = "open,openat,openat2,write,pwrite64,truncate,ftruncate,unlink,unlinkat,rename,renameat,renameat2"


def run_traced(script: str, args: list[str], out: Path, env: dict[str, str]) -> tuple[str, list[str]]:
    done = subprocess.run(
        ["strace", "-f", "-y", "-s", "0", "-o", str(out), "-e", f"trace={TRACED}", sys.executable, "-c", script, *args],
        cwd=REPO, env={**os.environ, "PYTHONPATH": str(REPO), "PYTHONDONTWRITEBYTECODE": "1", **env},
        capture_output=True, text=True, timeout=240, check=False)
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stdout, [re.sub(r"^\d+\s+", "", line) for line in out.read_text().splitlines()]


def between(lines: list[str], begin: str, end: str) -> list[str]:
    """The lines inside every begin/end marker pair."""
    kept, inside = [], False
    for line in lines:
        if f"/nonexistent-mark/{end}\"" in line:
            inside = False
        elif f"/nonexistent-mark/{begin}\"" in line:
            inside = True
        elif inside and "/nonexistent-mark/" not in line:
            kept.append(line)
    return kept


@needs_strace
@pytest.mark.parametrize("case", ["accept", "reject"])
def test_loader_trace_never_opens_the_board(custody, tmp_path, case):
    key = custody.key if case == "accept" else custody.root / "alias.key"
    if case == "reject":
        os.link(custody.db, key)
    _, lines = run_traced(LOADER_CHILD, [str(custody.db), str(key), case], tmp_path / "trace", {})
    opens = [line for line in between(lines, "begin", "end") if line.startswith("open")]
    assert opens
    ordinary = [line for line in opens if "O_PATH" not in line]
    if case == "accept":
        (only,) = ordinary
        assert re.match(r'openat\(AT_FDCWD(<[^>]*>)?, "/proc/self/fd/\d+", O_RDONLY\|O_NONBLOCK\|O_CLOEXEC\)', only)
        assert only.endswith(f"<{key}>")
    else:
        assert ordinary == []
    assert not [line for line in ordinary if "kanban.db" in line]


@needs_strace
def test_hook_adds_no_board_syscall_across_the_owner_lifecycle(rig, tmp_path, monkeypatch):
    """Off and on start from byte-identical, cleanly closed WAL boards; SQLite's own sidecar creation
    by a read-only open is part of the baseline, so the claim is parity, not absence."""
    rig.init_board(("t_1", "ready", None), ("t_2", "blocked", 1_700_000_000))
    template = rig.db.read_bytes()
    assert not any(rig.db.with_name("kanban.db" + s).exists() for s in ("-wal", "-shm"))
    board_calls, states, digests, hook_calls = {}, {}, {}, []
    for flag in ("0", "1"):
        home = tmp_path.resolve() / f"home-{flag}"
        home.mkdir()
        (home / "kanban.db").write_bytes(template)
        out, lines = run_traced(LIFECYCLE_CHILD, [], tmp_path / f"trace-{flag}",
                                {"HERMES_HOME": str(home), "HQ_HERMES_EXPORT_ENABLED": flag})
        states[flag] = json.loads(out.splitlines()[-1])
        digests[flag] = hashlib.sha256((home / "kanban.db").read_bytes()).hexdigest()
        board_calls[flag] = {
            phase: [re.sub(r"\b\d+<", "<", re.sub(r"= \d+$", "= n", line)).replace(str(home), "<home>")
                    for line in between(lines, f"begin-{phase}", f"end-{phase}") if "kanban.db" in line]
            for phase in ("closed", "owner-open", "reclosed")}
        if flag == "1":
            hook_calls = between(lines, "hook-begin", "hook-end")
    assert all(board_calls["0"].values())  # the baseline does open the board in every phase
    assert board_calls["1"] == board_calls["0"]
    assert states["1"] == states["0"] and digests["1"] == digests["0"]
    # Inside the hook: O_PATH pins and one procfs read per tick. No write, truncate, unlink or rename.
    assert not [line for line in hook_calls if "kanban.db" in line]
    ordinary = [line for line in hook_calls if "O_PATH" not in line]
    assert len(ordinary) == 3 and all('"/proc/self/fd/' in line for line in ordinary)
    assert len(rig.received()) == 3


UNINDEXED_CHILD = """
import logging, sys
from gateway import kanban_export_observer as obs
from hermes_cli import kanban_db_notify as kbn
logging.basicConfig(level=logging.DEBUG, stream=sys.stdout)
if sys.argv[1] == "control":
    obs.OBSERVER_DEADLINE_SECONDS = 60
    obs._EXPORT_SQL = obs._EXPORT_SQL.replace(" INDEXED BY sqlite_autoindex_tasks_1", "")
assert kbn.count_notify_subs(board="default", observer=obs.make_export_observer()) == 0
"""


@needs_strace
def test_unindexed_table_never_reaches_a_sorter(rig, tmp_path):
    """Sorting multi-megabyte ids spills to a temp file (the control); the index clause fails first."""
    rig.custom_board("CREATE TABLE tasks (id TEXT, status TEXT, last_heartbeat_at INTEGER);", SUBS,
                     "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 12)"
                     " INSERT INTO tasks SELECT printf('%.*c', 2000000, 'z') || i, 'ready', NULL FROM n;")
    out, lines = run_traced(UNINDEXED_CHILD, ["guarded"], tmp_path / "guarded", {})
    assert "kanban export: drop_sql" in out
    assert not [line for line in lines if "etilqs" in line]
    _, control = run_traced(UNINDEXED_CHILD, ["control"], tmp_path / "control", {})
    assert [line for line in control if "etilqs" in line]
    assert rig.received() == []


# --- Board identity ---


def second_board(rig: Rig) -> Path:
    """Another valid board, with one subscription so its count is recognizable."""
    other = rig.home / "other.db"
    with contextlib.closing(sqlite3.connect(other)) as conn:
        conn.executescript(LOOSE_TASKS + SUBS + "INSERT INTO kanban_notify_subs VALUES ('x', NULL);"
                           "INSERT INTO tasks VALUES ('t_other', '', 'ready', NULL);")
    return other


def test_symlink_swap_around_resolve_is_skipped(rig, monkeypatch, debug_log):
    """The board is a symlink to another file only while its path resolves, then is restored."""
    rig.init_board(("t_1", "ready", None))
    other, aside, real = second_board(rig), rig.home / "aside.db", Path.resolve
    swaps = []

    def resolve(self, strict=False):
        if self != rig.db or swaps:
            return real(self, strict)
        swaps.append(1)
        rig.db.rename(aside)
        rig.db.symlink_to(other)
        try:
            return real(self, strict)
        finally:
            rig.db.unlink()
            aside.rename(rig.db)

    monkeypatch.setattr(Path, "resolve", resolve)
    assert rig.count() == 1  # what the notifier itself saw through the swap
    assert swaps and rig.received() == []
    assert export_tokens(debug_log) == ["skip_identity"]


@pytest.mark.parametrize("moment", ["before-connect", "after-count", "after-fetch"])
def test_inode_replacement_is_skipped(rig, monkeypatch, debug_log, moment):
    rig.init_board(("t_1", "ready", None))
    other = second_board(rig)

    def swap():
        os.replace(other, rig.db)

    if moment != "after-fetch":  # a board already known to differ is not read at all
        monkeypatch.setattr(obs, "_fetch_raw_rows", lambda conn: pytest.fail("queried"))
    if moment == "before-connect":
        real_connect = sqlite3.connect
        monkeypatch.setattr(kbn.sqlite3, "connect", lambda *a, **k: (swap(), real_connect(*a, **k))[1])
    elif moment == "after-count":
        real_observe = obs.DefaultBoardExportObserver.observe
        monkeypatch.setattr(obs.DefaultBoardExportObserver, "observe",
                            lambda self, conn, state: (swap(), real_observe(self, conn, state))[1])
    else:
        real_fetch = obs._fetch_raw_rows
        monkeypatch.setattr(obs, "_fetch_raw_rows", lambda conn: (real_fetch(conn), swap())[0])
    assert rig.count() == (1 if moment == "before-connect" else 0)
    assert not other.exists() and rig.received() == []
    assert export_tokens(debug_log) == ["skip_identity"]


def _alias_home(rig, monkeypatch):
    alias = rig.root / "alias-home"
    alias.symlink_to(rig.home)
    monkeypatch.setenv("HERMES_HOME", str(alias))


def _symlink_board(rig, _monkeypatch):
    target = rig.home / "real.db"
    rig.db.rename(target)
    rig.db.symlink_to(target)


OVERRIDES = {
    "board-file": lambda rig, mp: mp.setenv("HERMES_KANBAN_DB", str(rig.db)),
    "board-slug": lambda rig, mp: mp.setenv("HERMES_KANBAN_BOARD", "default"),
    "board-home": lambda rig, mp: mp.setenv("HERMES_KANBAN_HOME", str(rig.home)),
    "data-suffix": lambda rig, mp: mp.setenv("HERMES_DATA_DIR_SUFFIX", "-alt"),
    "profile-home": lambda rig, mp: mp.setenv("HERMES_HOME", str(rig.home / "profiles" / "alt")),
    "dotted-home": lambda rig, mp: mp.setenv("HERMES_HOME", f"{rig.home}/../{rig.home.name}"),
    "symlinked-home": _alias_home,
    "symlinked-board": _symlink_board,
    "hard-linked-board": lambda rig, mp: os.link(rig.db, rig.home / "alias.db"),
}


@pytest.mark.parametrize("case", OVERRIDES)
def test_override_or_alias_skips_export_only(rig, monkeypatch, debug_log, case):
    rig.init_board(("t_1", "ready", None))
    assert rig.count() == 0 and len(rig.received()) == 1  # positive control: the unpinned home exports
    debug_log.clear()
    OVERRIDES[case](rig, monkeypatch)
    assert rig.count() == 0
    assert rig.received() == []
    assert set(export_tokens(debug_log)) <= {"skip_override", "skip_identity"} and export_tokens(debug_log)


def test_context_board_override_skips_export(rig, debug_log):
    rig.init_board(("t_1", "ready", None))
    with kb.scoped_current_board("default"):
        assert rig.count() == 0
    assert rig.received() == [] and export_tokens(debug_log) == ["skip_override"]


# --- Bounded read ---

BIG = 2_000_000
T = "CAST('t_1' AS TEXT)"
MALFORMED_CELLS = {
    "id-nul-tail": (f"'a' || char(0) || printf('%.*c', {BIG}, 'z')", "'ready'", "NULL"),
    "status-nul-tail": (T, f"'ready' || char(0) || printf('%.*c', {BIG}, 'z')", "NULL"),
    "id-huge": (f"printf('%.*c', {BIG}, 'z')", "'ready'", "NULL"),
    "status-huge": (T, f"printf('%.*c', {BIG}, 'z')", "NULL"),
    "id-short-nul": ("'a' || char(0) || 'b'", "'ready'", "NULL"),
    "status-short-nul": (T, "'a' || char(0) || 'b'", "NULL"),
    "id-65-bytes": ("printf('%.*c', 65, 'z')", "'ready'", "NULL"),
    "id-68-bytes-in-17-characters": ("replace(printf('%.*c', 17, 'z'), 'z', char(128640))", "'ready'", "NULL"),
    "status-33-bytes": (T, "printf('%.*c', 33, 'z')", "NULL"),
    "id-empty": ("''", "'ready'", "NULL"),
    "status-empty": (T, "''", "NULL"),
    "status-null": (T, "NULL", "NULL"),
    "id-null": ("NULL", "'ready'", "NULL"),
    "id-blob": ("X'7431'", "'ready'", "NULL"),
    "status-huge-blob": (T, "zeroblob(1000000)", "NULL"),
    "heartbeat-text": (T, "'ready'", "'not-an-int'"),
    "heartbeat-float": (T, "'ready'", "1.5"),
    "heartbeat-huge-blob": (T, "'ready'", "zeroblob(1000000)"),
}


def traced_fetch(conn) -> tuple[list[tuple], int]:
    tracemalloc.start()
    try:
        raw_rows = obs._fetch_raw_rows(conn)[1]
        return raw_rows, tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


@pytest.mark.parametrize("case", MALFORMED_CELLS)
def test_malformed_cell_never_becomes_a_python_object(rig, debug_log, case):
    rig.custom_board(LOOSE_TASKS, SUBS, "INSERT INTO tasks (id, status, last_heartbeat_at) VALUES ('t_0', 'ready', 1);",
                     f"INSERT INTO tasks (id, status, last_heartbeat_at) VALUES ({', '.join(MALFORMED_CELLS[case])});")
    with contextlib.closing(sqlite3.connect(rig.db)) as conn:
        raw_rows, peak = traced_fetch(conn)
    assert sorted(raw_rows) == [(0, None, None, None), (1, "t_0", "ready", 1), (2, None, None, None)]
    assert peak < 32 * 1024
    assert rig.count() == 0
    assert rig.received() == [] and export_tokens(debug_log) == ["drop_invalid"]


def test_invalid_utf8_drops_without_logging_the_value(rig, debug_log):
    rig.custom_board(LOOSE_TASKS, SUBS, "INSERT INTO tasks VALUES (CAST(X'5345435245545FFF' AS TEXT), '', 'ready', NULL);")
    assert rig.count() == 0
    assert rig.received() == [] and export_tokens(debug_log) == ["drop_sql"]
    assert "SECRET_" not in debug_log.text and "decode" not in debug_log.text.lower()


def worst_rows(shape: str, count: int) -> list[tuple[str, str, int]]:
    """Rows at the exact byte ceilings; one astral character makes CPython store 4 bytes per character."""
    if shape == "mostly-ascii":
        return [(f"{i:060d}\U0001F680", "s" * 28 + "\U0001F680", 2**53 - 1) for i in range(count)]
    return [(chr(0x1F600 + i // 64) + chr(0x1F400 + i % 64) + "\U0001F680" * 14, "\U0001F680" * 8, 2**53 - 1)
            for i in range(count)]


@pytest.mark.parametrize("count", [128, 129, 500])
@pytest.mark.parametrize("shape", ["mostly-ascii", "all-astral"])
def test_worst_case_rows_stay_under_100_kib(tmp_path, shape, count):
    with contextlib.closing(sqlite3.connect(tmp_path / "worst.db")) as conn:
        conn.executescript(LOOSE_TASKS)
        rows = worst_rows(shape, count)
        assert {(len(r[0].encode()), len(r[1].encode())) for r in rows} == {(64, 32)}
        conn.executemany("INSERT INTO tasks (id, status, last_heartbeat_at) VALUES (?, ?, ?)", rows)
        conn.commit()
        raw_rows, peak = traced_fetch(conn)
    assert peak < 102_400
    assert len(raw_rows) == min(count, 129) + 1
    if count == 128:
        assert obs._task_rows(raw_rows) == sorted(rows)
    else:
        with pytest.raises(obs._Skip, match="^drop_overflow$"):
            obs._task_rows(raw_rows)


def test_128_active_tasks_export_and_129_drop(rig, debug_log):
    terminal = [(f"z_{s}", s, None) for s in ("done", "archived", "canceled", "cancelled")]
    rig.init_board(*[(f"t_{i:03d}", "todo", None) for i in range(128)], *terminal)
    rig.count()
    tasks = rig.exported()["data"]["tasks"]
    assert len(tasks) == 128
    ids = [t["id"] for t in tasks]
    assert ids == sorted(set(ids))
    rig.add_tasks(("t_extra", "todo", None))
    assert rig.count() == 0
    assert rig.received() == [] and export_tokens(debug_log) == ["drop_overflow"]


def test_empty_ordinary_table_exports_an_empty_list(rig):
    rig.init_board()
    rig.count()
    assert rig.exported()["data"] == {"tasks": []}


FOREIGN_TASKS = {
    "missing": "",
    "view": "CREATE TABLE src (id TEXT PRIMARY KEY, status TEXT, last_heartbeat_at INTEGER);"
            "CREATE VIEW tasks AS SELECT * FROM src;",
    "fts5": "CREATE VIRTUAL TABLE tasks USING fts5(id, status, last_heartbeat_at);",
    "no-primary-key": "CREATE TABLE tasks (id TEXT, status TEXT, last_heartbeat_at INTEGER);",
}


@pytest.mark.parametrize("case", FOREIGN_TASKS)
def test_anything_but_the_expected_table_drops(rig, debug_log, case):
    rig.custom_board(FOREIGN_TASKS[case], SUBS)
    assert rig.count() == 0
    assert rig.received() == [] and export_tokens(debug_log) == ["drop_sql"]


@pytest.mark.parametrize("filled", [False, True])
@pytest.mark.parametrize("case", ["view", "fts5"])
def test_foreign_table_is_rejected_even_without_the_index_clause(monkeypatch, case, filled):
    """The authorizer and the rootpage sentinel each hold without help from INDEXED BY."""
    monkeypatch.setattr(obs, "_EXPORT_SQL", obs._EXPORT_SQL.replace(" INDEXED BY sqlite_autoindex_tasks_1", ""))
    with contextlib.closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(FOREIGN_TASKS[case])
        if filled:
            conn.execute(f"INSERT INTO {'src' if case == 'view' else 'tasks'} VALUES ('t_1', 'ready', 1)")
            conn.commit()
        with pytest.raises(obs._Skip, match="^drop_sql$"):
            obs._fetch_raw_rows(conn)
        sentinel = obs._EXPORT_SQL.split(" UNION ALL")[0]
        assert conn.execute(sentinel).fetchall() == []
        with pytest.raises(obs._Skip, match="^drop_invalid$"):
            obs._task_rows([(1, "t_1", "ready", 1)])


def test_temp_table_cannot_shadow_the_board(tmp_path):
    with contextlib.closing(sqlite3.connect(tmp_path / "t.db")) as conn:
        conn.executescript(LOOSE_TASKS + "INSERT INTO tasks VALUES ('main', '', 'ready', 1);"
                           "CREATE TEMP TABLE tasks (id TEXT PRIMARY KEY, status TEXT, last_heartbeat_at INTEGER);"
                           "INSERT INTO temp.tasks VALUES ('shadow', 'ready', 1);")
        assert obs._task_rows(obs._fetch_raw_rows(conn)[1]) == [("main", "ready", 1)]


def test_export_statement_is_the_reviewed_one():
    """Golden text: the guard must stay identical in all four places and the bounds must stay put."""
    ok = ("(typeof(id) = 'text' AND length(CAST(id AS BLOB)) BETWEEN 1 AND 64"
          " AND instr(CAST(id AS BLOB), X'00') = 0"
          " AND typeof(status) = 'text' AND length(CAST(status AS BLOB)) BETWEEN 1 AND 32"
          " AND instr(CAST(status AS BLOB), X'00') = 0"
          " AND typeof(last_heartbeat_at) IN ('null', 'integer'))")
    assert obs._EXPORT_SQL == (
        "SELECT 0 AS row_kind, NULL AS id_out, NULL AS status_out, NULL AS hb_out FROM main.sqlite_master"
        " WHERE type = 'table' AND name = 'tasks' AND rootpage > 0 UNION ALL"
        " SELECT row_kind, id_out, status_out, hb_out FROM ("
        f"SELECT CASE WHEN {ok} THEN 1 ELSE 2 END AS row_kind, CASE WHEN {ok} THEN id END AS id_out,"
        f" CASE WHEN {ok} THEN status END AS status_out, CASE WHEN {ok} THEN last_heartbeat_at END AS hb_out"
        " FROM main.tasks INDEXED BY sqlite_autoindex_tasks_1"
        " WHERE status IS NULL OR status NOT IN ('done','archived','canceled','cancelled')"
        " ORDER BY id LIMIT 129)")


def test_real_schema_is_scanned_by_its_primary_key_without_a_sorter(rig):
    rig.init_board(("t_1", "ready", None))
    with contextlib.closing(sqlite3.connect(rig.db)) as conn:
        plan = " / ".join(row[3] for row in conn.execute("EXPLAIN QUERY PLAN " + obs._EXPORT_SQL))
    # SQLite 3.45 and 3.53 differ in whether the table is printed with its schema.
    assert re.search(r"SCAN (main\.)?tasks USING INDEX sqlite_autoindex_tasks_1", plan)
    assert "CO-ROUTINE" in plan and "TEMP B-TREE" not in plan and "MATERIALIZE" not in plan


def test_authorizer_sees_only_the_allowlist(monkeypatch):
    seen = set()
    real = obs._authorizer
    monkeypatch.setattr(obs, "_authorizer", lambda *args: (seen.add(args), real(*args))[1])
    with contextlib.closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(LOOSE_TASKS + "INSERT INTO tasks VALUES ('t_1', '', 'ready', NULL);")
        obs._fetch_raw_rows(conn)
        assert {args[0] for args in seen} == {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION}
        assert {args[2] for args in seen if args[0] == sqlite3.SQLITE_FUNCTION} == {"typeof", "length", "instr"}
        assert {args[1:3] for args in seen if args[0] == sqlite3.SQLITE_READ} <= obs._ALLOWED_READS
        conn.set_authorizer(real)
        for expression in ("octet_length(id)", "hex(id)", "substr(id, 1, 4)", "title"):
            with pytest.raises(sqlite3.DatabaseError):
                conn.execute(f"SELECT {expression} FROM main.tasks")
        for statement in ("DELETE FROM tasks", "PRAGMA user_version = 3", "ATTACH ':memory:' AS other"):
            with pytest.raises(sqlite3.DatabaseError):
                conn.execute(statement)


def test_open_transaction_skips_before_the_key_or_the_query(rig, monkeypatch, debug_log):
    rig.init_board(("t_1", "ready", None))
    state = obs.DefaultBoardExportObserver().preflight(rig.db, rig.db)
    log = OpenLog(monkeypatch)
    with contextlib.closing(sqlite3.connect(rig.db)) as conn:
        conn.execute("BEGIN")
        obs.DefaultBoardExportObserver().observe(conn, state)
        assert conn.in_transaction
    assert log.calls == [] and rig.received() == []
    assert export_tokens(debug_log) == ["skip_tx"]


def fake_clock(monkeypatch, *readings: float) -> None:
    """Monotonic readings in order, the last one repeating, against the production deadline."""
    assert DEADLINE == 0.1
    monkeypatch.setattr(obs, "OBSERVER_DEADLINE_SECONDS", DEADLINE)
    left = list(readings)
    monkeypatch.setattr(obs, "time", SimpleNamespace(
        monotonic=lambda: left.pop(0) if len(left) > 1 else left[0], time_ns=lambda: NOW_MS * 1_000_000))


def test_late_result_of_a_short_query_is_discarded(rig, monkeypatch, debug_log):
    rig.init_board(("t_1", "ready", None))
    fake_clock(monkeypatch, 0.0, 0.0999)
    assert rig.count() == 0 and len(rig.received()) == 1
    fake_clock(monkeypatch, 0.0, 0.1)
    assert rig.count() == 0
    assert rig.received() == [] and export_tokens(debug_log) == ["drop_deadline"]


def test_long_scan_is_interrupted_and_handlers_are_cleared(rig, monkeypatch, debug_log):
    rig.init_board(*[(f"t_{i:05d}", "done", None) for i in range(3000)])
    fake_clock(monkeypatch, 0.0, 5.0)
    seen = []
    real = obs.DefaultBoardExportObserver.observe

    def observe(self, conn, state):
        real(self, conn, state)
        # A leftover progress handler would interrupt this scan and a leftover authorizer deny it.
        seen.append(conn.execute("SELECT count(title) FROM tasks").fetchone()[0])
        seen.append(conn.execute("PRAGMA busy_timeout").fetchone()[0])

    monkeypatch.setattr(obs.DefaultBoardExportObserver, "observe", observe)
    assert rig.count() == 0
    assert seen == [3000, 0]
    assert rig.received() == [] and export_tokens(debug_log) == ["drop_sql"]


def test_lock_contention_after_the_count_gives_up_at_once(rig, monkeypatch, debug_log):
    rig.custom_board(LOOSE_TASKS, SUBS, "INSERT INTO tasks VALUES ('t_1', '', 'ready', NULL);")  # rollback journal
    opened = ConnectSpy(monkeypatch)
    real = obs._fetch_raw_rows
    waits = []

    def contended(conn):
        with contextlib.closing(sqlite3.connect(rig.db, isolation_level=None)) as writer:
            writer.execute("BEGIN EXCLUSIVE")
            try:
                return real(conn)
            finally:
                waits.append(conn.execute("PRAGMA busy_timeout").fetchone()[0])

    monkeypatch.setattr(obs, "_fetch_raw_rows", contended)
    assert collect() == []
    assert waits == [0] and opened.boards == []
    assert rig.received() == [] and export_tokens(debug_log) == ["drop_sql"]


def test_concurrent_commits_never_produce_a_mixed_snapshot(rig):
    rig.init_board(*[(f"t_{i}", "ready", 1) for i in range(20)])
    stop, failures = threading.Event(), []

    def write():
        try:
            with contextlib.closing(sqlite3.connect(rig.db, timeout=30)) as conn:
                beat = 1
                while not stop.is_set():
                    beat += 1
                    with conn:
                        conn.execute("UPDATE tasks SET last_heartbeat_at = ?, status = ?",
                                     (beat, "running" if beat % 2 else "ready"))
        except sqlite3.Error as exc:
            failures.append(exc)

    writer = threading.Thread(target=write)
    writer.start()
    try:
        documents = []
        for _ in range(150):
            assert rig.count() == 0
            documents += [json.loads(payload) for payload in rig.received()]
    finally:
        stop.set()
        writer.join()
    assert failures == []
    snapshots = [{(t["status"], t["heartbeatAt"]) for t in d["data"]["tasks"]} for d in documents]
    assert snapshots and all(len(snapshot) == 1 for snapshot in snapshots)
    assert all(len(d["data"]["tasks"]) == 20 for d in documents)


# --- Wire document ---


@pytest.mark.parametrize(("key", "native_id", "expected"), [
    (KEY, "task-001", "0639285ffcf49c99910e19731cbe3d35"),
    (KEY, 'task/"a\\b\nc', "485e730b5f24595d4b43631bda0e8954"),
    (b"\x42" * 32, "t_café_\U0001F680", "eb7c0308a59a4d897de4f6a1c2576b2a"),
])
def test_opaque_id_vectors(key, native_id, expected):
    assert obs.compute_opaque_id(key, HOST, native_id) == expected


@pytest.mark.parametrize(("key", "host", "native_id"), [
    (b"short", HOST, "t"), (bytearray(32), HOST, "t"), (KEY, "", "t"), (KEY, HOST, ""), (KEY, HOST, 7),
    (KEY, HOST, None), (KEY, HOST, b"t"), (KEY, HOST, "\ud800"),
])
def test_opaque_id_never_coerces(key, host, native_id):
    with pytest.raises(ValueError):
        obs.compute_opaque_id(key, host, native_id)


@pytest.mark.parametrize(("raw", "expected"), [
    *[(s, s) for s in ("triage", "todo", "ready", "running", "blocked", "review")],
    ("scheduled", "unknown"), ("Ready", "unknown"), (" ready", "unknown"),
    *[(s, None) for s in ("done", "archived", "canceled", "cancelled", "", "   ", None, 1, True, 1.0, b"ready")],
])
def test_status_normalization(raw, expected):
    assert obs.normalize_status(raw) == expected


@pytest.mark.parametrize(("raw", "expected"), [
    (None, (True, None)),
    (1, (True, "1970-01-01T00:00:01.000Z")),
    (99_999_999_999, (True, "5138-11-16T09:46:39.000Z")),
    (100_000_000_000, (True, "1973-03-03T09:46:40.000Z")),
    (1_700_000_000_123, (True, "2023-11-14T22:13:20.123Z")),
    (253_402_300_799_999, (True, "9999-12-31T23:59:59.999Z")),
    *[(bad, (False, None)) for bad in (
        253_402_300_800_000, 2**53 - 1, 2**53, 0, -1, True, False, 1.5, "1700000000", b"1")],
])
def test_heartbeat_normalization(raw, expected):
    assert obs.normalize_heartbeat(raw) == expected


def build(rows, **overrides):
    return obs.build_export_document(rows, **{"collected_at_ms": NOW_MS, "key": KEY, "host": HOST, **overrides})


def test_document_bytes_are_compact_ordered_and_sorted():
    payload = build([("task-001", "scheduled", None), ("b", "ready", 1_700_000_000)])
    tasks = sorted([
        ("0639285ffcf49c99910e19731cbe3d35", "unknown", "null"),
        (obs.compute_opaque_id(KEY, HOST, "b"), "ready", '"2023-11-14T22:13:20.000Z"')])
    body = ",".join(f'{{"id":"{i}","status":"{s}","heartbeatAt":{h}}}' for i, s, h in tasks)
    assert payload.decode() == (
        f'{{"version":1,"collectedAt":"2023-11-14T22:13:20.123Z","data":{{"tasks":[{body}]}}}}')


@pytest.mark.parametrize("bad", [
    ("", "ready", None), ("i" * 65, "ready", None), ("a\x00b", "ready", None), (b"t", "ready", None),
    (7, "ready", None), ("\ud800", "ready", None), ("t", None, None), ("t", "", None), ("t", "   ", None),
    ("t", "done", None), ("t", "s" * 33, None), ("t", "a\x00", None), ("t", "ready", 0), ("t", "ready", True),
    ("t", "ready", 1.5), ("t", "ready", "1700000000"), ("t", "ready", 2**53), ("good", "ready", None),
])
def test_one_bad_row_discards_the_document(bad):
    """The last case repeats a native id, so its opaque ids collide."""
    good = ("good", "ready", None)
    assert build([good]) is not None
    assert build([good, bad]) is None


def test_document_limits(monkeypatch):
    rows = [(f"t_{i}", "running", 253_402_300_799_999) for i in range(129)]
    assert build(rows) is None
    largest = build(rows[:128])
    assert len(largest) <= obs.HERMES_EXPORT_MAX_BYTES == 32_768
    monkeypatch.setattr(obs, "HERMES_EXPORT_MAX_BYTES", len(largest))
    assert build(rows[:128]) == largest
    monkeypatch.setattr(obs, "HERMES_EXPORT_MAX_BYTES", len(largest) - 1)
    assert build(rows[:128]) is None
    assert build([], key=b"short") == build([])  # the key is only used per row
    assert build([], collected_at_ms=10**18) is None


# --- Runtime resolution ---


def test_paths_default_to_the_xdg_locations(monkeypatch, tmp_path):
    for name in ("HQ_HERMES_EXPORT_KEY_PATH", "HQ_HERMES_EXPORT_SOCK", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    assert obs.resolve_key_path() == tmp_path / ".config/hq-now-hermes/exporter-hmac.key"
    assert obs.resolve_socket_path() is None
    monkeypatch.setenv("XDG_CONFIG_HOME", "/cfg")
    monkeypatch.setenv("XDG_RUNTIME_DIR", "/run/user/1")
    assert obs.resolve_key_path() == Path("/cfg/hq-now-hermes/exporter-hmac.key")
    assert obs.resolve_socket_path() == Path("/run/user/1/hq-now-hermes/input.sock")


@pytest.mark.parametrize("raw", ["relative/x", "/a/../x", "/a//x", "/a/./x", "/a/x/", "/"])
def test_unclean_paths_are_refused(monkeypatch, raw):
    monkeypatch.setenv("HQ_HERMES_EXPORT_KEY_PATH", raw)
    monkeypatch.setenv("HQ_HERMES_EXPORT_SOCK", raw)
    assert obs.resolve_key_path() is None and obs.resolve_socket_path() is None


def test_socket_path_must_fit_sun_path(monkeypatch):
    monkeypatch.setenv("HQ_HERMES_EXPORT_SOCK", "/" + "s" * 106)
    assert obs.resolve_socket_path() is not None
    monkeypatch.setenv("HQ_HERMES_EXPORT_SOCK", "/" + "s" * 105 + "é")
    assert obs.resolve_socket_path() is None


def test_host_defaults_to_the_machine_name_and_is_validated(monkeypatch):
    monkeypatch.delenv("HQ_HERMES_EXPORT_HOST", raising=False)
    monkeypatch.setattr(obs.socket, "gethostname", lambda: f"{HOST}\n")
    assert obs.resolve_export_host() == HOST
    for bad in ("two words", "é", "h" * 65, "host\n"):
        monkeypatch.setenv("HQ_HERMES_EXPORT_HOST", bad)
        assert obs.resolve_export_host() is None


@pytest.mark.parametrize(("name", "value", "token"), [
    ("HQ_HERMES_EXPORT_HOST", "two words", "skip_setup"),
    ("HQ_HERMES_EXPORT_SOCK", "relative", "skip_socket"),
    ("HQ_HERMES_EXPORT_KEY_PATH", "relative", "skip_key"),
])
def test_bad_setting_skips_before_the_query(rig, monkeypatch, debug_log, name, value, token):
    rig.init_board(("t_1", "ready", None))
    monkeypatch.setenv(name, value)
    monkeypatch.setattr(obs, "_fetch_raw_rows", lambda conn: pytest.fail("queried"))
    assert rig.count() == 0
    assert rig.received() == [] and export_tokens(debug_log) == [token]


# --- Transport ---


def _rebind_elsewhere(rig: Rig) -> Path:
    real = rig.sock.with_name("real.sock")
    rig.sock.rename(real)
    return real


BAD_SOCKETS = {
    "missing": lambda rig: rig.sock.unlink(),
    "mode-0644": lambda rig: rig.sock.chmod(0o644),
    "parent-0755": lambda rig: rig.sock.parent.chmod(0o755),
    "symlink": lambda rig: rig.sock.symlink_to(_rebind_elsewhere(rig)),
    "hard-linked": lambda rig: os.link(rig.sock, rig.sock.with_name("alias.sock")),
    "regular-file": lambda rig: (rig.sock.unlink(), write_private(rig.sock, b"")),
    "no-listener": lambda rig: rig.receiver.close(),
}


@pytest.mark.parametrize("case", BAD_SOCKETS)
def test_unusable_receiver_drops_once_and_keeps_the_count(rig, debug_log, case):
    rig.init_board(("t_1", "ready", None))
    BAD_SOCKETS[case](rig)
    assert rig.count() == 0
    if case != "no-listener":
        assert rig.received() == []
    assert export_tokens(debug_log) == ["drop_send"]


def test_symlinked_socket_directory_is_refused(rig):
    alias = rig.root / "sock-alias"
    alias.symlink_to(rig.sock.parent)
    assert not obs.send_datagram(alias / "input.sock", b"{}", expected_uid=os.getuid())
    assert obs.send_datagram(rig.sock, b"{}", expected_uid=os.getuid())
    assert not obs.send_datagram(rig.sock, b"x" * 32_769, expected_uid=os.getuid())
    assert rig.received() == [b"{}"]


def test_full_receiver_drops_without_blocking_or_retrying(rig, monkeypatch, debug_log):
    rig.init_board(("t_1", "ready", None))
    queued, sent_by_one = 0, 1
    # A sender can hit its own buffer limit first, so the queue is full only when a fresh socket is refused.
    while sent_by_one:
        sent_by_one = 0
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM | socket.SOCK_NONBLOCK) as filler:
            with contextlib.suppress(BlockingIOError):
                while True:
                    filler.sendto(b"filler", str(rig.sock))
                    sent_by_one += 1
        queued += sent_by_one
    sends, blocking = [], []
    real = socket.socket.sendto

    def sendto(self, *args):
        sends.append(1)
        blocking.append(self.getblocking())
        return real(self, *args)

    monkeypatch.setattr(socket.socket, "sendto", sendto)
    assert collect() == []  # would hang here if the send could block
    assert len(sends) == 1 and blocking == [False]
    assert rig.received() == [b"filler"] * queued
    assert export_tokens(debug_log) == ["drop_send"]


# --- Log hygiene ---


def test_enabling_the_hook_adds_only_fixed_tokens_to_the_log(rig, monkeypatch, debug_log):
    """Same board, hook off then on through success and failure paths: the log delta is tokens."""
    sentinels = ("SENTINEL_TASK", "SENTINEL_STATUS")
    rig.init_board((sentinels[0], sentinels[1], 1_700_000_000))

    def messages(flag: str) -> list[str]:
        monkeypatch.setenv("HQ_HERMES_EXPORT_ENABLED", flag)
        debug_log.clear()
        assert collect() == []
        return [record.getMessage() for record in debug_log.records]

    baseline = messages("0")
    assert baseline and messages("1") == baseline  # a successful export logs nothing
    failures = {
        "drop_send": lambda: rig.sock.chmod(0o644),
        "skip_key": lambda: rig.key.chmod(0o644),
        "skip_socket": lambda: monkeypatch.setenv("HQ_HERMES_EXPORT_SOCK", "relative"),
        "skip_setup": lambda: monkeypatch.setenv("HQ_HERMES_EXPORT_HOST", "SENTINEL HOST"),
        "skip_identity": lambda: os.link(rig.db, rig.home / "alias.db"),
    }
    for token, sabotage in failures.items():
        sabotage()
        noisy = messages("1")
        delta = [m for m in noisy if m not in baseline]
        assert delta == [f"kanban export: {token}"]
        assert [m for m in noisy if m not in delta] == baseline
    leaks = (*sentinels, "SENTINEL HOST", "title of", str(rig.key), str(rig.sock), KEY.hex())
    assert not [leak for leak in leaks if leak in debug_log.text]
