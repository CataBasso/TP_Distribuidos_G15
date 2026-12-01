"""Mezcla de idiomas del cliente: con datos sintéticos (no depende del dataset de ejemplo)."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import client.dataset as ds
from client.dataset import iter_batches, iter_rows


def _write(path, lang, n):
    rows = [{"url": f"{path.name}:{i}", "name": "n", "in_language": {"identifier": lang},
             "date_modified": None, "abstract": "a", "sections": "[]", "image": None} for i in range(n)]
    pq.write_table(pa.Table.from_pylist(rows), path)


@pytest.fixture
def two_files(tmp_path, monkeypatch):
    monkeypatch.setattr(ds, "READ_CHUNK", 10)
    _write(tmp_path / "a_en.parquet", "en", 35)
    _write(tmp_path / "b_fr.parquet", "fr", 20)
    return tmp_path


def test_mixed_alternates_languages_and_covers_every_row_once(two_files):
    rows = list(iter_rows(two_files, mix=True))
    assert len(rows) == 55 and len({r["url"] for r in rows}) == 55
    langs = [r["lang"] for r in rows]
    assert langs[:40] == (["en"] * 10 + ["fr"] * 10) * 2          # por turnos de READ_CHUNK filas
    assert langs[40:] == ["en"] * 15                                # cuando fr se agota siguen los en


def test_mix_is_deterministic(two_files):
    assert list(iter_rows(two_files, mix=True)) == list(iter_rows(two_files, mix=True))


def test_sequential_mode_keeps_the_old_order(two_files):
    langs = [r["lang"] for r in iter_rows(two_files, mix=False)]
    assert langs == ["en"] * 35 + ["fr"] * 20


def test_batches_contain_both_languages(two_files):
    first = next(iter_batches(two_files, max_rows=20, mix=True))
    assert {r["lang"] for r in first} == {"en", "fr"}


def test_never_more_than_one_open_file_per_language(tmp_path, monkeypatch):
    """Con muchos archivos no se abren todos juntos: el pico de memoria no crece con el dataset."""
    monkeypatch.setattr(ds, "READ_CHUNK", 5)
    for i in range(6):
        _write(tmp_path / f"p{i}_en.parquet", "en", 12)
        _write(tmp_path / f"p{i}_fr.parquet", "fr", 9)
    opened, peak = [], [0]
    real_open = ds._open

    class Spy:
        def __init__(self, path):
            self._r = real_open(path)
            opened.append(self)
            peak[0] = max(peak[0], len(opened))

        def iter_batches(self, *a, **k):
            return self._r.iter_batches(*a, **k)

        def close(self):
            self._r.close()
            if self in opened:
                opened.remove(self)

    monkeypatch.setattr(ds, "_open", Spy)
    rows = list(iter_rows(tmp_path, mix=True))
    assert len(rows) == 6 * 21 and len({r["url"] for r in rows}) == 6 * 21
    assert peak[0] <= 2
    assert {r["lang"] for r in rows[:20]} == {"en", "fr"}
