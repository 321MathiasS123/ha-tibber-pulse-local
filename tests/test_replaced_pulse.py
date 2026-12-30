"""Reconfiguring to a replacement Pulse must keep the entities, and so their history."""
import ast
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from test_websocket import SOURCE

OLD, NEW = "00aa", "00bb"


def setup(entities, devices):
    tree = ast.parse((SOURCE / "__init__.py").read_text())
    func = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "async_adopt_replaced_pulse")
    reg = SimpleNamespace(async_update_entity=lambda eid, new_unique_id: setattr(
        next(e for e in entities if e.entity_id == eid), "unique_id", new_unique_id))
    dreg = SimpleNamespace(async_update_device=lambda did, new_identifiers: setattr(
        next(d for d in devices if d.id == did), "identifiers", new_identifiers))
    ns = {
        "callback": lambda f: f, "HomeAssistant": object, "ConfigEntry": object, "_LOGGER": Mock(),
        "DOMAIN": "tibber_local", "CONF_DEVICE_ID": "device_id", "CONF_HOST": "host",
        "entity_registry": SimpleNamespace(async_get=lambda h: reg, async_entries_for_config_entry=lambda r, e: list(entities)),
        "device_reg": SimpleNamespace(async_get=lambda h: dreg, async_entries_for_config_entry=lambda r, e: list(devices)),
    }
    exec(compile(ast.Module(body=[func], type_ignores=[]), "__init__.py", "exec"), ns)
    entry = SimpleNamespace(entry_id="e1", data={"device_id": OLD, "host": "h"})
    return lambda host="h", dev=NEW: ns["async_adopt_replaced_pulse"](None, entry, host, dev)


def ent(eid, uid, platform="tibber_local"):
    return SimpleNamespace(entity_id=eid, unique_id=uid, platform=platform)


def dev(*ids):
    return SimpleNamespace(id="d1", identifiers=set(ids))


def test_entities_and_device_move_to_the_new_pulse():
    ents = [ent("sensor.p", f"tibber_local_uid_{OLD}_0100100700ff"), ent("sensor.legacy", "tibber_local.title_x"),
            ent("sensor.stat", "xyz", "statistics")]
    d = dev(("tibber_local", "h", OLD))
    assert setup(ents, [d])() == 1
    assert [e.unique_id for e in ents] == [f"tibber_local_uid_{NEW}_0100100700ff", "tibber_local.title_x", "xyz"]
    assert d.identifiers == {("tibber_local", "h", NEW)}


def test_same_pulse_changes_nothing():
    ents = [ent("sensor.p", f"tibber_local_uid_{OLD}_a")]
    d = dev(("tibber_local", "h", OLD))
    assert setup(ents, [d])(dev=OLD) == 0
    assert ents[0].unique_id.endswith(f"{OLD}_a") and d.identifiers == {("tibber_local", "h", OLD)}


def test_new_address_only_moves_the_device():
    ents = [ent("sensor.p", f"tibber_local_uid_{OLD}_a")]
    d = dev(("tibber_local", "h", OLD))
    assert setup(ents, [d])(host="h2", dev=OLD) == 0
    assert d.identifiers == {("tibber_local", "h2", OLD)}


def test_existing_target_is_left_alone():
    ents = [ent("sensor.p", f"tibber_local_uid_{OLD}_a"), ent("sensor.p_2", f"tibber_local_uid_{NEW}_a")]
    assert setup(ents, [dev()])() == 0
    assert ents[0].unique_id == f"tibber_local_uid_{OLD}_a"


def test_reconfigure_moves_before_the_entry_is_reloaded():
    text = (SOURCE / "config_flow.py").read_text()
    assert text.index("async_adopt_replaced_pulse(self.hass") < text.index("return self.async_update_reload_and_abort(")
