"""December firmware/features must coexist with the fork's freshness rules."""
import asyncio
import ast
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import aiohttp
import pytest

from test_websocket import SOURCE, bridge, client
from test_push import meter_frame, prepare_plaintext, push_setup
from test_nodes import NodesResponse


def load_function(filename, name, namespace):
    tree = ast.parse((SOURCE / filename).read_text())
    function = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef) and n.name == name)
    exec(compile(ast.Module(body=[function], type_ignores=[]), filename, "exec"), namespace)
    return namespace[name]


def test_firmware_2062_uses_raw_standard_websocket_and_repeat_detection_is_stable(client):
    async def scenario():
        response = SimpleNamespace(status=200, text=AsyncMock(return_value='{"esp32_fw_v":"2062-test"}'))
        context = AsyncMock()
        context.__aenter__.return_value = response
        b = bridge(client, SimpleNamespace(get=Mock(return_value=context)))
        for _ in range(2):
            await b.check_and_apply_fw_version()
            assert b.use_classic and b.ws_console_supported
            assert b.url_ws == "ws://bridge.test/ws?kind=raw&node=1"
            assert b.url_data == "http://bridge.test/node_data.json?node_id=1"
            assert b.url_metrics == "http://bridge.test/node_metrics.json?node_id=1"
        response.text.return_value = '{"esp32_fw_v":"1811-test"}'
        await b.check_and_apply_fw_version()
        assert not b.use_classic and not b.ws_console_supported
        assert b.url_ws == "ws://bridge.test/ws"
    asyncio.run(scenario())


def test_token_authentication_also_reaches_raw_fallback(client, monkeypatch):
    async def scenario():
        reader = asyncio.StreamReader()
        reader.feed_eof()
        writer = SimpleNamespace(write=Mock(), drain=AsyncMock(), close=Mock(), wait_closed=AsyncMock())
        monkeypatch.setattr(client.asyncio, "open_connection", AsyncMock(return_value=(reader, writer)))
        b = client.TibberLocalBridge("bridge.test", None, Mock(), api_token="test-token")
        assert b.REQ_HEADERS_BASIC_AUTH == {"Authorization": "Bearer test-token"}
        await b.ws_connect_2026_09()
        assert b"Authorization: Bearer test-token\r\n" in writer.write.call_args.args[0]
        writer.close.assert_called_once()
    asyncio.run(scenario())


def test_ambient_parser_preserves_entries_and_freshness(client, monkeypatch):
    async def scenario():
        monkeypatch.setattr(client.time, "monotonic", lambda: 123.0)
        b = bridge(client, mode=10)
        await b.mode_10_read_json_impressions_ambient({"$type": "imp_data", "kw": 1.25, "kwh": 42}, 1, False)
        assert b._obis_values["0100100700ff"].get_value() == 1250
        assert b._obis_values["0100010800ff"].get_value() == 42000
        assert b._last_meter_data_update == 123
        assert await b.is_datastream_alive()
    asyncio.run(scenario())


def test_change_diagnostic_expires_without_changing_meter_freshness(push_setup):
    async def scenario():
        c = push_setup.make()
        prepare_plaintext(c)
        c.bridge.web_session.get = Mock(return_value=NodesResponse([{"eui": "meter01", "available": True}]))
        await meter_frame(c, 42)
        await c.nodes_coordinator.async_refresh()
        assert c.nodes_coordinator.data["internal"]["updating"] is True
        push_setup.clock.now = 1901
        # A newly accepted identical value is fresh meter data, but is not a numeric change.
        await meter_frame(c, 42)
        await c.nodes_coordinator.async_refresh()
        assert c.nodes_coordinator.data["internal"]["updating"] is False
        assert c.last_update_success and c.bridge._last_meter_data_update == 1901
        assert len(c.publications) == 2
        assert "internal" not in c.data
        push_setup.clock.now = 1908
        push_setup.timers[-1].action(None)
        await c.nodes_coordinator.async_refresh()
        assert not c.last_update_success and c.nodes_coordinator.last_update_success
        push_setup.clock.now = 1909
        await meter_frame(c, 43)
        await c.nodes_coordinator.async_refresh()
        assert c.nodes_coordinator.data["internal"]["updating"] is True
    asyncio.run(scenario())


def test_unimplemented_decoded_reading_cannot_republish_cached_meter(push_setup):
    async def scenario():
        c = push_setup.make()
        prepare_plaintext(c)
        await meter_frame(c, 42)
        push_setup.clock.now = 102
        accepted = await c.bridge._ws_dispatch_payload(aiohttp.WSMsgType.TEXT, "reading", '{}', '{}')
        assert not accepted
        assert c.bridge._last_meter_data_update == 100
        assert len(c.publications) == 1
    asyncio.run(scenario())


@pytest.mark.parametrize("metadata", [{"node_status": {"battery_voltage": 2.4}}, {"node": {"battery_voltage": 2.4}}])
def test_battery_monitor_accepts_either_metadata_shape_and_cleans_up(push_setup, metadata):
    c = push_setup.make()
    timer = Mock()
    c.hass.loop.call_later.return_value = timer
    c.on_bridge_meta_data(metadata)
    c.on_bridge_meta_data(metadata)
    c.hass.loop.call_later.assert_called_once_with(7200, c._async_battery_timer_expired)
    c._async_battery_timer_expired()
    c.hass.bus.async_fire.assert_called_once()
    c.on_bridge_meta_data(metadata)
    assert c.hass.loop.call_later.call_count == 1
    c._async_check_battery_voltage(3.0)
    c._async_check_battery_voltage(2.4)
    c.stop_watchdog()
    timer.cancel.assert_called_once()
    assert c._battery_voltage is None
    assert c._battery_low_timer is None
    c._async_check_battery_voltage(2.4)  # A queued metadata callback must not rearm after unload.
    assert c._battery_voltage is None
    assert c.hass.loop.call_later.call_count == 2


@pytest.mark.parametrize("ownership", [{}, {"web": "entry", "led": "entry"}, {"web": "other", "led": "other"}])
def test_unload_with_optional_controls_missing_or_owned_elsewhere(ownership):
    ns = {"HomeAssistant": object, "ConfigEntry": object, "_LOGGER": Mock(),
          "DOMAIN": "tibber_local", "PLATFORMS": [], "BRIDGE_WEBSERVER_KEY": "web", "BRIDGE_LIGHT_KEY": "led"}
    unload = load_function("__init__.py", "async_unload_entry", ns)
    c = SimpleNamespace(stop_watchdog=Mock(), bridge=SimpleNamespace(
        ws_console_close_and_prepare_to_terminate=AsyncMock(), ws_close_and_prepare_to_terminate=AsyncMock()))
    data = {"entry": c, **ownership}
    hass = SimpleNamespace(data={"tibber_local": data},
                           config_entries=SimpleNamespace(async_unload_platforms=AsyncMock(return_value=True)))
    assert asyncio.run(unload(hass, SimpleNamespace(entry_id="entry")))
    assert data == {k: v for k, v in ownership.items() if v != "entry"}
    c.stop_watchdog.assert_called_once()
    c.bridge.ws_close_and_prepare_to_terminate.assert_awaited_once()
    c.bridge.ws_console_close_and_prepare_to_terminate.assert_awaited_once()


@pytest.mark.parametrize("platform", ["light.py", "switch.py"])
def test_optional_controls_do_not_contact_console_by_default(push_setup, platform):
    c = push_setup.make()
    ns = {"HomeAssistant": object, "ConfigEntry": object, "DOMAIN": "tibber_local", "_LOGGER": Mock(),
          "BRIDGE_LIGHT_KEY": "led", "BRIDGE_WEBSERVER_KEY": "web"}
    setup = load_function(platform, "async_setup_entry", ns)
    add = Mock()
    hass = SimpleNamespace(data={"tibber_local": {"entry": c}})
    asyncio.run(setup(hass, SimpleNamespace(entry_id="entry"), add))
    add.assert_not_called()
    assert not c.bridge.allow_console_writes and not c.support_buildin_webserver_toggle


@pytest.mark.parametrize("response", [None, "", "error code: 0x2\n$"])
@pytest.mark.parametrize("operation", ["get", "set", "store"])
def test_console_failure_is_not_reported_as_success(client, response, operation):
    async def scenario():
        b = bridge(client)
        b.allow_console_writes = True
        b.ws_console_supported = True
        b._console_via_ws = AsyncMock(return_value=response)
        with pytest.raises(client.TibberConsoleError):
            if operation == "get":
                await b.console_param_get(18)
            elif operation == "set":
                await b.console_param_set(18, "8")
            else:
                await b.console_param_store()
    asyncio.run(scenario())


def test_console_writes_remain_opt_in(client):
    async def scenario():
        b = bridge(client)
        b._console = AsyncMock()
        await b.console_param_set(18, "8")
        await b.console_param_store()
        b._console.assert_not_awaited()
    asyncio.run(scenario())


@pytest.mark.parametrize("fails", [False, True])
def test_metrics_battery_monitor_failure_never_blocks_later_metric_updates(client, fails):
    async def scenario():
        response = SimpleNamespace(raise_for_status=Mock(), json=AsyncMock(return_value={"node": {"battery_voltage": 3.0}}))
        context = AsyncMock()
        context.__aenter__.return_value = response
        b = bridge(client, SimpleNamespace(get=Mock(return_value=context)))
        b.url_metrics = b.url_metrics_2026_09
        b._coordinator = SimpleNamespace(on_bridge_meta_data=Mock(side_effect=ValueError("odd metrics") if fails else None))
        b._LAST_METRICS_UPDATE = 0
        await b.updated_tibber_metrics_if_needed()
        assert not b._metrics_update_is_running and b._LAST_METRICS_UPDATE > 0
        b._coordinator.on_bridge_meta_data.assert_called_once_with({"node": {"battery_voltage": 3.0}})
        b.web_session.get = Mock(side_effect=aiohttp.ClientError("down"))
        b._LAST_METRICS_UPDATE = 0
        await b.updated_tibber_metrics_if_needed()
        assert not b._metrics_update_is_running
        b._coordinator.on_bridge_meta_data.assert_called_once()
    asyncio.run(scenario())
