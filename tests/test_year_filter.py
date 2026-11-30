import pytest

from common.bus import InMemoryBus
from common.ft import failpoints
from common.protocol.messages import batch_message, eof_message
from common.protocol.internal import serialize as encode, deserialize as decode
from filters.year_filter.year_filter import YearFilter

C = (1, 7)
QUEUES = ("q1_in", "q2_in", "norm_in")


def row(date="2019-05-01", url="u"):
    return {"url": url, "lang": "en", "abstract": "a", "date_modified": date,
            "name": "n", "sections": "[]", "image_url": "i"}


def feed(bus, *messages):
    for m in messages:
        bus.send("", encode(m), key="year_in")


def outputs(bus, queue):
    return [decode(b) for _ex, key, b in bus.sent if key == queue]


def new_stage(tmp_path=None, rid=0):
    bus = InMemoryBus()
    stage = YearFilter(bus, rid, state_dir=str(tmp_path / f"r{rid}") if tmp_path else None)
    stage.start()
    return stage, bus


def test_reparte_por_anio_en_las_tres_colas():
    stage, bus = new_stage()
    feed(bus, batch_message(C, 0, [row("2020-12-31", "viejo"), row("2021-01-01", "nuevo")]))
    bus.drain()
    q1, q2, norm = (outputs(bus, q)[0]["rows"] for q in QUEUES)
    assert [r["url"] for r in q1] == ["viejo"] and [r["url"] for r in q2] == ["viejo"]
    assert [(r["url"], r["period"]) for r in norm] == [("viejo", "<=2020"), ("nuevo", ">=2021")]


def test_publica_en_las_tres_colas_aunque_queden_vacias_y_un_eof_en_cada_una():
    stage, bus = new_stage()
    feed(bus, batch_message(C, 0, [row("2022-01-01")]), eof_message(C, 0, total=1))
    bus.drain()
    for q in QUEUES:
        out = outputs(bus, q)
        assert [m["type"] for m in out] == ["batch", "stage_eof"]
        assert out[1]["total"] == 1
    assert outputs(bus, "q1_in")[0]["rows"] == []
    assert len({m["msg_id"] for q in QUEUES for m in outputs(bus, q)}) == 6


def test_msg_id_es_determinista_entre_replicas():
    ids = []
    for rid in (0, 1):
        stage, bus = new_stage(rid=rid)
        feed(bus, batch_message(C, 5, [row()]))
        bus.drain()
        ids.append([outputs(bus, q)[0]["msg_id"] for q in QUEUES])
    assert ids[0] == ids[1]


def test_reentrega_de_un_batch_no_adelanta_el_eof():
    stage, bus = new_stage()
    feed(bus, batch_message(C, 0, [row()]), batch_message(C, 0, [row()]), eof_message(C, 0, total=2))
    bus.drain()
    assert all(m["type"] == "batch" for q in QUEUES for m in outputs(bus, q))


@pytest.mark.parametrize("point", ["before_persist:2", "after_persist:2", "after_publish:2",
                                   "after_publish:5", "after_publish:8", "before_ack:2"])
def test_caida_y_reinicio_no_pierde_ni_cierra_de_menos(tmp_path, point):
    msgs = [batch_message(C, 0, [row()]), batch_message(C, 1, [row()]), eof_message(C, 0, total=2)]
    stage, bus = new_stage(tmp_path)
    failpoints.set_handler(lambda: (_ for _ in ()).throw(failpoints.SimulatedCrash()))
    try:
        failpoints.configure(point)
        feed(bus, *msgs)
        with pytest.raises(failpoints.SimulatedCrash):
            bus.drain()
    finally:
        failpoints.set_handler(None)
        failpoints.configure("")
    stage2, bus2 = new_stage(tmp_path)               
    feed(bus2, *msgs)                                
    bus2.drain()
    for q in QUEUES:
        by_id = {m["msg_id"]: m for m in outputs(bus, q) + outputs(bus2, q)}
        assert sorted(m["type"] for m in by_id.values()) == ["batch", "batch", "stage_eof"]
