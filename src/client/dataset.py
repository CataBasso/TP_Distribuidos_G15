from pathlib import Path
from typing import Iterator

import pyarrow as pa
import pyarrow.parquet as pq

COLUMNS = ["url", "name", "in_language", "date_modified", "abstract", "sections", "image"]
DEFAULT_BATCH_ROWS = 200
DEFAULT_BATCH_BYTES = 1 << 20 # 1MiB
import os

# filas que se convierten a Python de una vez (no cambia el row group que Arrow lee del disco)
READ_CHUNK = int(os.environ.get("PARQUET_READ_CHUNK", DEFAULT_BATCH_ROWS))


def parquet_files(data_dir) -> list[Path]:
    return sorted(Path(data_dir).rglob("*.parquet"))


def _format_date(value):
    if value is None:
        return None
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def project(record: dict) -> dict:
    language = record.get("in_language") or {}
    image = record.get("image") or {}
    return {
        "url": record.get("url"),
        "name": record.get("name"),
        "lang": language.get("identifier"),
        "date_modified": _format_date(record.get("date_modified")),
        "abstract": record.get("abstract"),
        "sections": record.get("sections"),
        "image_url": image.get("content_url"),
    }


#Si es True (default) se intercalan los idiomas: un bloque de cada uno por turno (en, fr, en, fr...).
#MIX_LANGUAGES=0 vuelve al orden anterior: un archivo entero y después el siguiente
MIX_LANGUAGES = os.environ.get("MIX_LANGUAGES", "1").strip().lower() not in ("0", "false", "no")


def _open(path):
    # pre_buffer=False: no se leen por adelantado columnas de todo el row group (menos pico de memoria)
    return pq.ParquetFile(path, pre_buffer=False)

#Bloques de READ_CHUNK filas de un archivo (listas de dicts crudos). Cierra el archivo al terminar.
def _iter_chunks(path):
    reader = _open(path)
    try:
        for chunk in reader.iter_batches(batch_size=READ_CHUNK, columns=COLUMNS, use_threads=False):
            yield chunk.to_pylist()
    finally:
        reader.close()
        pa.default_memory_pool().release_unused()      # devuelve al SO la memoria Arrow del archivo

#Idioma del archivo (el de su primera fila); None si no se puede saber.
def _language_of(path):
    reader = _open(path)
    try:
        for chunk in reader.iter_batches(batch_size=1, columns=["in_language"], use_threads=False):
            row = chunk.to_pylist()[0] if chunk.num_rows else None
            return ((row or {}).get("in_language") or {}).get("identifier")
        return None
    finally:
        reader.close()

#Agrupa los archivos en rondas con UN archivo por idioma
def _rounds(files):
    by_lang = {}
    for path in files:
        lang = _language_of(path)
        if lang is None:
            return [[path] for path in files]
        by_lang.setdefault(lang, []).append(path)
    langs = sorted(by_lang)
    n = max(len(v) for v in by_lang.values())
    return [[by_lang[l][i] for l in langs if i < len(by_lang[l])] for i in range(n)]

#Filas del dataset en orden DETERMINISTA (hace falta para reanudar: el batch N es siempre el mismo)
def iter_rows(data_dir, mix: bool = None) -> Iterator[dict]:
    files = parquet_files(data_dir)
    if not files:
        raise FileNotFoundError(f"no hay archivos .parquet bajo {data_dir}")
    if mix is None:
        mix = MIX_LANGUAGES
    for group in (_rounds(files) if mix else [[path] for path in files]):
        streams = [_iter_chunks(path) for path in group]
        try:
            while streams:
                alive = []
                for stream in streams:
                    records = next(stream, None)
                    if records is None:
                        continue
                    alive.append(stream)
                    for record in records:
                        yield project(record)
                streams = alive
        finally:
            for stream in streams:
                stream.close()


def iter_batches(data_dir, max_rows: int = DEFAULT_BATCH_ROWS,
                 max_bytes: int = DEFAULT_BATCH_BYTES, mix: bool = None) -> Iterator[list[dict]]:
    batch, size = [], 0
    for row in iter_rows(data_dir, mix):
        batch.append(row)
        size += len(row["abstract"] or "") + len(row["sections"] or "") + 200
        if len(batch) >= max_rows or size >= max_bytes:
            yield batch
            batch, size = [], 0
    if batch:
        yield batch
