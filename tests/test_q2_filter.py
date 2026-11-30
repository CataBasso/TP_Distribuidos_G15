import json

import pytest

from common.bus import InMemoryBus
from common.ft import failpoints
from common.protocol.messages import batch_message, stage_eof_message
from common.protocol.internal import serialize as encode, deserialize as decode
from filters.q2_filter.query2 import Q2Filter, biography_rows

C = (1, 7)


def row(section="Biography", name="n"):
    return {"name": name, "url": "u", "image_url": "i", "extra": 1,
            "sections": json.dumps([{"type": "section", "name": section}])}


def eof(total):
    return stage_eof_message(C, "year_filter", 0, total=total)


def feed(bus, *messages):
    for m in messages:
        bus.send("", encode(m), key="q2_in")


def outputs(bus):
    return [decode(b) for _ex, key, b in bus.sent if key == "img_in"]


def new_stage(tmp_path=None, rid=0):
    bus = InMemoryBus()
    stage = Q2Filter(bus, rid, "q2_in", "img_in", str(tmp_path / f"r{rid}") if tmp_path else None)
    stage.start()
    return stage, bus


def test_biography_rows_filtra_por_seccion_y_descarta_filas_invalidas():
    rows = [row("Biography", "a"), row(" biographie ", "b"), row("History", "c"),
            {"name": "d", "url": "u", "image_url": "i", "sections": "no es json"}]
    assert biography_rows(rows) == [{"name": "a", "url": "u", "image_url": "i"},
                                    {"name": "b", "url": "u", "image_url": "i"}]


def test_reenvia_cada_batch_incluso_vacio_y_un_solo_eof_con_total():
    stage, bus = new_stage()
    feed(bus, batch_message(C, 0, [row()]), batch_message(C, 1, [row("History")]), eof(2))
    bus.drain()
    out = outputs(bus)
    assert [m["type"] for m in out] == ["batch", "batch", "stage_eof"]
    assert [m["batch_id"] for m in out[:2]] == [0, 1] and out[1]["rows"] == []
    assert out[2]["total"] == 2
    assert len({m["msg_id"] for m in out}) == 3


def test_msg_id_es_determinista_entre_replicas():
    ids = []
    for rid in (0, 1):
        stage, bus = new_stage(rid=rid)
        feed(bus, batch_message(C, 5, [row()]))
        bus.drain()
        ids.append(outputs(bus)[0]["msg_id"])
    assert ids[0] == ids[1]


def test_reentrega_de_un_batch_no_adelanta_el_eof():
    stage, bus = new_stage()
    feed(bus, batch_message(C, 0, [row()]), batch_message(C, 0, [row()]), eof(2))
    bus.drain()
    assert "stage_eof" not in [m["type"] for m in outputs(bus)]


@pytest.mark.parametrize("point", ["before_persist", "after_persist", "after_publish", "before_ack"])
def test_caida_y_reinicio_no_pierde_ni_cierra_de_menos(tmp_path, point):
    msgs = [batch_message(C, 0, [row()]), batch_message(C, 1, [row()]), eof(2)]
    stage, bus = new_stage(tmp_path)
    failpoints.set_handler(lambda: (_ for _ in ()).throw(failpoints.SimulatedCrash()))
    try:
        failpoints.configure(f"{point}:2")
        feed(bus, *msgs)
        with pytest.raises(failpoints.SimulatedCrash):
            bus.drain()
    finally:
        failpoints.set_handler(None)
        failpoints.configure("")
    published = outputs(bus)
    stage2, bus2 = new_stage(tmp_path)              
    feed(bus2, *msgs[1:])                           
    bus2.drain()
    by_id = {m["msg_id"]: m for m in published + outputs(bus2)}
    assert sorted(m["type"] for m in by_id.values()) == ["batch", "batch", "stage_eof"]
