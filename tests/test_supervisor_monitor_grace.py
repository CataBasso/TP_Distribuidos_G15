from src.supervisor.monitor import Monitor


def test_gracia_tras_reinicio():
    t = [0.0]
    m = Monitor(["a"], 3, restart_grace=20, clock=lambda: t[0])
    for _ in range(3):
        m.update({"a": False})
    assert m.dead_nodes == {"a"}
    m.mark_restarted("a")
    for _ in range(10):
        t[0] = 1
        assert m.update({"a": False}) == []
    t[0] = 20
    out = []
    for _ in range(3):
        out = m.update({"a": False})
    assert out == ["a"]


def test_sin_gracia_igual_que_antes():
    m = Monitor(["a"], 3)
    assert [m.update({"a": False}) for _ in range(3)][-1] == ["a"]