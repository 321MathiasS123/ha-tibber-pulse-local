"""Cut-off SML telegrams (bridge ESP 2064 sends some telegrams cut after 512 of 660 bytes).

The payload below is a real cut-off telegram from a Logarex meter (log of 11 Dec 2026).
"""
import asyncio
import copy

from smllib.sml import ObisCode
from smllib.sml_frame import SmlFrame

from test_websocket import bridge, client  # noqa: F401 (pytest fixture)

CUT_OFF = b'\x1b\x1b\x1b\x1b\x01\x01\x01\x01v\x05\x01\x02\x03\x04b\x00b\x00re\x00\x00\x01\x01v\x01\x0b\n\x01LOG\x00\x05{\xe7\xea\x05\x01\x02\x03\x04\x0b\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00rb\x01e\x06Q\xfd\x08\x01c"\x9e\x00v\x05\x01\x02\x03\x04b\x00b\x00re\x00\x00\x07\x01w\x01\x0b\n\x01LOG\x00\x05{\xe7\xea\x07\x01\x00b\n\xff\xffrb\x01e\x06Q\xfd\x08\xf1\x06w\x07\x01\x00`2\x01\x01\x01\x01\x01\x01\x04LOG\x01w\x07\x01\x00`\x01\x00\xff\x01\x01\x01\x01\x0b\n\x01LOG\x00\x05{\xe7\xea\x01w\x07\x01\x00\x01\x08\x00\xffe\x00\x1c\x01\x04\x01b\x1eR\xffi\x00\x00\x00\x00\x03\xb1=\x8f\x01w\x07\x01\x00\x02\x08\x00\xff\x01\x01b\x1eR\xffi\x00\x00\x00\x00\x0c\x83M\xa6\x01w\x07\x01\x00\x10\x07\x00\xff\x01\x01b\x1bR\x00Y\x00\x00\x00\x00\x00\x00\x02M\x01w\x07\x01\x00$\x07\x00\xff\x01\x01b\x1bR\x00Y\x00\x00\x00\x00\x00\x00\x005\x01w\x07\x01\x008\x07\x00\xff\x01\x01b\x1bR\x00Y\x00\x00\x00\x00\x00\x00\x02\x07\x01w\x07\x01\x00L\x07\x00\xff\x01\x01b\x1bR\x00Y\x00\x00\x00\x00\x00\x00\x00\x10\x01w\x07\x01\x00 \x07\x00\xff\x01\x01b#R\xffi\x00\x00\x00\x00\x00\x00\t!\x01w\x07\x01\x004\x07\x00\xff\x01\x01b#R\xffi\x00\x00\x00\x00\x00\x00\t\x15\x01w\x07\x01\x00H\x07\x00\xff\x01\x01b#R\xffi\x00\x00\x00\x00\x00\x00\t\x19\x01w\x07\x01\x00\x1f\x07\x00\xff\x01\x01b!R\xfei\x00\x00\x00\x00\x00\x00\x00K\x01w\x07\x01\x003\x07\x00\xff\x01\x01b!R\xfei\x00\x00\x00\x00\x00\x00\x015\x01w\x07\x01\x00G\x07\x00\xff\x01\x01b!R\xfei\x00\x00\x00\x00\x00\x00\x003\x01w\x07\x01\x00Q\x07\x01\xff\x01\x01b\x08R\xffY\x00\x00\x00\x00\x00\x00\x04\xbb\x01w\x07\x01\x00Q\x07\x02\xff\x01\x01b\x08R\xffY\x00\x00\x00\x00\x00\x00\tl\x01w\x07\x01\x00Q\x07\x04\xff\x01\x01b\x08R\xffY\x00\x00\x00\x00'

POWER = "0100100700ff"
IMPORT = "0100010800ff"
FREQUENCY = "01000e0700ff"


def complete_entries():
    cut = CUT_OFF.rfind(b"\x77\x07\x01")
    return {entry.obis: entry for entry in SmlFrame(CUT_OFF[:cut]).get_obis()}


def with_frequency(values):
    frequency = copy.copy(values[POWER])
    frequency.obis = ObisCode(FREQUENCY)
    frequency.unit, frequency.scaler, frequency.value = 44, -1, 500
    values[frequency.obis] = frequency
    return values


def read(b):
    asyncio.run(b.mode_03_read_sml(CUT_OFF, retry_count=0, log_payload=False))


def test_payload_is_cut_off_and_not_parsable_as_a_frame():
    assert len(CUT_OFF) == 512
    assert b"\x1b\x1b\x1b\x1b\x1a" not in CUT_OFF


def test_cut_off_telegram_updates_values_and_keeps_the_rest(client):
    b = bridge(client)
    previous = with_frequency(complete_entries())
    previous[POWER] = copy.copy(previous[POWER])
    previous[POWER].value = 123
    b._obis_values = previous
    b._last_meter_data_update = 0

    read(b)

    assert b._obis_values is not previous
    assert b._obis_values[POWER].get_value() == 589
    assert b._obis_values[IMPORT].get_value() == 6194727.9
    assert b._obis_values[FREQUENCY].get_value() == 50.0
    assert set(b._obis_values) == set(previous)
    assert b._last_meter_data_update > 0


def test_needs_a_complete_telegram_first(client):
    b = bridge(client)
    b._obis_values = {}
    assert b._salvage_truncated_sml(CUT_OFF) is None


def test_rejects_energy_counter_going_down(client):
    b = bridge(client)
    previous = complete_entries()
    previous[IMPORT] = copy.copy(previous[IMPORT])
    previous[IMPORT].value += 10
    b._obis_values = previous

    assert b._salvage_truncated_sml(CUT_OFF) is None


def test_rejects_energy_counter_jump(client):
    b = bridge(client)
    previous = complete_entries()
    previous[IMPORT] = copy.copy(previous[IMPORT])
    previous[IMPORT].value -= 20001  # 2000.1 Wh at scaler -1
    b._obis_values = previous

    assert b._salvage_truncated_sml(CUT_OFF) is None


def test_accepts_normal_counter_step(client):
    b = bridge(client)
    previous = complete_entries()
    previous[IMPORT] = copy.copy(previous[IMPORT])
    previous[IMPORT].value -= 5  # 0.5 Wh
    b._obis_values = previous

    assert b._salvage_truncated_sml(CUT_OFF) is not None


def test_rejects_changed_scaler_or_unknown_code(client):
    b = bridge(client)
    previous = complete_entries()
    previous[POWER] = copy.copy(previous[POWER])
    previous[POWER].scaler = -1
    b._obis_values = previous
    assert b._salvage_truncated_sml(CUT_OFF) is None

    previous = complete_entries()
    del previous[POWER]
    b._obis_values = previous
    assert b._salvage_truncated_sml(CUT_OFF) is None


def test_ignores_other_payloads(client):
    b = bridge(client)
    b._obis_values = complete_entries()
    assert b._salvage_truncated_sml(CUT_OFF[8:]) is None
    assert b._salvage_truncated_sml(b"") is None
    assert b._salvage_truncated_sml(CUT_OFF[:40]) is None
