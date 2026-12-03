import subprocess, sys, textwrap
from pathlib import Path

SRC = str(Path(__file__).resolve().parents[1] / "src")

def run(code, d, codec="custom"):
    env = {"INTERNAL_CODEC": codec, "STATE_FORMAT": "text", "PYTHONPATH": SRC, "PATH": "/usr/bin:/bin"}
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code), str(d)], env=env,
                          capture_output=True, text=True, check=True).stdout

def test_wal_texto_descarta_linea_a_medias(tmp_path):
    out = run("""
        import sys
        from common.ft.journal import _frame, read_frames
        p = sys.argv[1] + "/w"
        recs = [["own", (1, 2), 0], ["data", 1, "a\\nb", {"x": [1, 2]}], ["x", b"\\x00\\xff", {1, 2}]]
        data = b"".join(_frame(r) for r in recs)
        open(p, "wb").write(data + _frame(["y", 1])[:-4])
        got, good = read_frames(p)
        print(got == recs, good == len(data))
    """, tmp_path)
    assert out.split() == ["True", "True"]

def test_mensaje_texto_ida_y_vuelta():
    code = """
        from common.protocol.internal import serialize, deserialize
        m = {"type": "batch", "client_id": (1, 2), "rows": [{"a": b"\\x00\\xff", "b": None}]}
        print(deserialize(serialize(m)) == m)
    """
    assert run(code, ".", codec="text").split() == ["True"]


def test_lector_de_literales_propio_ida_y_vuelta_y_rechaza_codigo():
    import pytest
    from common.protocol.literal import loads
    for v in [None, True, -3, 2.5, float("inf"), "a'b\"c\n\\é\x00", b"\x00\xff'\"", (), (1,), [1, [2]],
              {}, {1: (2, 3), "a": None}, {1, 2}, set(), {"x": {1: [b"z"]}}]:
        out = loads(repr(v).encode())
        assert out == v and type(out) is type(v)
    for bad in ["__import__('os')", "[1,2", "1 2", "{1:2,3}", "open('x')", "(1,2"]:
        with pytest.raises(ValueError):
            loads(bad)


def test_resultado_de_imagenes_se_parte_en_mensajes_chicos():
    from image.image_getter import split_by_image_bytes
    rows = [{"name": str(i), "url": "u", "image": b"x" * 300} for i in range(10)] + [{"name": "s", "url": "u", "image": None}]
    groups = split_by_image_bytes(rows, 1000)
    assert [len(g) for g in groups] == [3, 3, 3, 2]
    assert sum(groups, []) == rows
    assert all(sum(len(r["image"] or b"") for r in g) <= 1000 for g in groups)
    assert split_by_image_bytes([], 1000) == [[]]
    assert len(split_by_image_bytes([{"image": b"y" * 5000}], 1000)) == 1      # una fila sola nunca se parte


def test_por_defecto_mensajes_con_protocolo_propio_y_wal_en_texto_legible(tmp_path):
    out = run("""
        import sys
        from common.ft.journal import Journal
        from common.protocol.internal import serialize
        j = Journal(sys.argv[1])
        j.append(["data", "1.7", "1.7/word_mapper/0/0", {"the": [3, 1]}])
        j.sync()
        wal = [f for f in __import__("os").listdir(sys.argv[1]) if f.startswith("wal.")][0]
        print(open(sys.argv[1] + "/" + wal, "rb").read().decode().strip())
        print(serialize({"type": "eof", "client_id": (1, 2)}).startswith(b"{'type'"))
    """, tmp_path).splitlines()
    assert out[0] == "['data', '1.7', '1.7/word_mapper/0/0', {'the': [3, 1]}]"   # WAL legible con cat
    assert out[1] == "False"                                                       # el mensaje NO es texto
