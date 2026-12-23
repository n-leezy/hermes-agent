"""Temporary MCP checks share the real background loop, not server registrations."""

import asyncio
import threading
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from hermes_cli.mcp_config import _probe_single_server
from tools.mcp import manager, runtime
from tools.mcp.models import MCPRuntimeStore


@pytest.mark.parametrize("fault", ["exit", "raise", "stall"])
def test_startup_failure_releases_shutdown_and_allows_recovery(monkeypatch, fault):
    # Isolate locks and use daemon callers so even a wedged startup fails boundedly.
    store = MCPRuntimeStore()
    monkeypatch.setattr(runtime, "_store", store)
    failed = asyncio.new_event_loop()
    run = failed.run_forever
    entered = Future()
    stopping = threading.Event()
    stopped = threading.Event()
    resume = threading.Event()
    outcome = Future()

    def faulty_run():
        entered.set_result(threading.current_thread())
        assert stopping.wait(5)
        if fault == "raise":
            raise OSError("startup fault")
        if fault == "stall":
            assert resume.wait(15)
            run()

    def probe():
        try:
            runtime._run_mcp_probe(lambda: asyncio.sleep(0), timeout=5)
        except Exception as exc:
            outcome.set_exception(exc)
        else:
            outcome.set_result(None)

    def shutdown():
        stopping.set()
        runtime.shutdown_mcp_servers()
        stopped.set()

    monkeypatch.setattr(failed, "run_forever", faulty_run)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(asyncio, "new_event_loop", lambda: failed)
            caller = threading.Thread(target=probe, daemon=True)
            caller.start()
            worker = entered.result(timeout=5)
            closer = threading.Thread(target=shutdown, daemon=True)
            closer.start()
            caller.join(6)
            closer.join(2)
            assert (caller.is_alive(), closer.is_alive()) == (False, False)
            assert stopped.is_set()
        expected = TimeoutError if fault == "stall" else RuntimeError
        with pytest.raises(expected, match="MCP event loop") as error:
            outcome.result(timeout=2)
        if fault == "raise":
            assert isinstance(error.value.__cause__, OSError)
        assert store.loop is store.thread is None
        assert store.active_probes == 0
        healthy = runtime._ensure_mcp_loop()
    finally:
        resume.set()
    try:
        worker.join(5)
        assert not worker.is_alive() and failed.is_closed()
        assert runtime._running_loop() is healthy
        assert runtime._run_on_mcp_loop(lambda: asyncio.sleep(0, result=42), timeout=5) == 42
    finally:
        runtime.shutdown_mcp_servers()
    assert healthy.is_closed()


@pytest.mark.parametrize("lazy", [False, True])
def test_startup_failure_releases_discovery_claim(monkeypatch, lazy):
    def unavailable():
        raise RuntimeError("MCP event loop unavailable")

    store = MCPRuntimeStore()
    monkeypatch.setattr(manager, "_store", store)
    monkeypatch.setattr(runtime, "_ensure_mcp_loop", unavailable)
    config = {"command": "fixture"}
    name = "startup_fixture"
    if lazy:
        store.lazy_configs[manager._resolve_server_key(name)] = config
    with pytest.raises(RuntimeError, match="MCP event loop"):
        if lazy:
            manager._ensure_lazy_server_connected(name)
        else:
            manager._register_mcp_servers({name: config})
    assert not store.connecting


@pytest.mark.parametrize("failure", [None, ValueError, TimeoutError, asyncio.CancelledError])
def test_first_probe_exit_preserves_pending_sibling(monkeypatch, failure):
    started = Future()
    release = Future()
    shutdown = AsyncMock()

    async def connect(name, config):
        if name == "slow":
            started.set_result(asyncio.get_running_loop())
            await asyncio.wrap_future(release)
        elif failure:
            raise failure("probe failed")
        return SimpleNamespace(_tools=[SimpleNamespace(name=name)], shutdown=shutdown)

    monkeypatch.setattr(manager, "_connect_server", connect)
    config = {"command": "fixture"}
    with ThreadPoolExecutor(max_workers=2) as pool:
        slow = pool.submit(_probe_single_server, "slow", config, 10)
        loop = started.result(timeout=5)
        fast = pool.submit(_probe_single_server, "fast", config, 10)
        try:
            if failure:
                expected = CancelledError if failure is asyncio.CancelledError else failure
                with pytest.raises(expected):
                    fast.result(timeout=5)
            else:
                assert fast.result(timeout=5) == [("fast", "")]
        finally:
            if not release.done():
                release.set_result(None)
        assert slow.result(timeout=5) == [("slow", "")]
    assert shutdown.await_count == (1 if failure else 2)
    assert loop.is_closed()
    assert runtime._running_loop() is None


def test_bulk_probe_and_scoped_cleanup_leave_single_probe_to_explicit_shutdown(monkeypatch):
    started = Future()
    shutdown = AsyncMock()

    async def connect(name, config):
        if name == "slow":
            started.set_result(asyncio.get_running_loop())
            await asyncio.Event().wait()
        return SimpleNamespace(_tools=[SimpleNamespace(name=name)], shutdown=shutdown)

    config = {"command": "fixture"}
    monkeypatch.setattr(manager, "_connect_server", connect)
    monkeypatch.setattr(manager._config, "_load_mcp_config", lambda: {"bulk": config})
    with ThreadPoolExecutor(max_workers=1) as pool:
        slow = pool.submit(_probe_single_server, "slow", config, 10)
        loop = started.result(timeout=5)
        try:
            assert manager.probe_mcp_server_tools() == {"bulk": [("bulk", "")]}
            shutdown.assert_awaited_once()
            runtime.shutdown_mcp_servers(names={"other"})
            assert runtime._running_loop() is loop
        finally:
            runtime.shutdown_mcp_servers()
        with pytest.raises(CancelledError):
            slow.result(timeout=5)
    assert loop.is_closed()
