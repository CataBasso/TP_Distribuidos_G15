#!/usr/bin/env python3
"""Muestra en texto el contenido de los snapshots y WAL binarios de una etapa.

Uso (desde la raíz del repo):
    PYTHONPATH=src python3 tools/dump_state.py <carpeta_o_archivo> [--max-chars N] [--tail N] [--hex]

  <carpeta>   un directorio de estado (se buscan recursivamente snapshot.bin, wal.*.bin y los bloques *.blk del spool de Q5;
              también se listan los .tmp, .failpoints_fired y los archivos de spool)
  <archivo>   un snapshot.bin o un wal.<gen>.bin suelto

Es de SOLO LECTURA: no trunca, no borra, no escribe. Para cada archivo dice cuántos bytes
son registros válidos y cuántos sobran al final (cola rota), que es exactamente lo que
`Journal.recover()` truncaría al arrancar el nodo.
"""
import argparse
import json
import struct
import sys
import zlib
from pathlib import Path

from common.protocol.external_serializer import deserialize_value

HDR = struct.Struct(">II")


def short(value, limit):
    text = json.dumps(value, ensure_ascii=False, default=lambda o: sorted(o) if isinstance(o, (set, frozenset)) else str(o))
    return text if len(text) <= limit else text[:limit] + f"... (+{len(text) - limit} chars)"


def frames(data):
    """Devuelve [(offset, largo, crc, crc_ok, registro_o_None)] y el offset hasta el que todo es válido."""
    out, pos, good = [], 0, 0
    while pos + HDR.size <= len(data):
        length, crc = HDR.unpack_from(data, pos)
        end = pos + HDR.size + length
        if end > len(data):
            out.append((pos, length, crc, None, "INCOMPLETO: el encabezado dice %d bytes y quedan %d" % (length, len(data) - pos - HDR.size)))
            return out, good
        payload = data[pos + HDR.size:end]
        ok = zlib.crc32(payload) & 0xFFFFFFFF == crc
        if not ok:
            out.append((pos, length, crc, False, "CRC INVALIDO"))
            return out, good
        try:
            rec = deserialize_value(payload)
        except Exception as e:
            out.append((pos, length, crc, True, f"NO DESERIALIZA: {e!r}"))
            return out, good
        out.append((pos, length, crc, True, rec))
        pos = good = end
    if pos < len(data):
        out.append((pos, None, None, None, "INCOMPLETO: %d bytes sueltos, menos que un encabezado (8)" % (len(data) - pos)))
    return out, good


def dump_file(path, max_chars, tail, hexdump):
    data = path.read_bytes()
    recs, good = frames(data)
    print(f"\n=== {path}  ({len(data)} bytes)")
    valid = [r for r in recs if r[3] and not isinstance(r[4], str)]
    broken = [r for r in recs if isinstance(r[4], str)]
    if path.name == "snapshot.bin":
        for off, length, crc, _, rec in valid:
            print(f"  snapshot: gen={rec['gen']}  registro de {length} bytes, crc32={crc:#010x}")
            state = rec["state"]
            if isinstance(state, dict):
                for k, v in state.items():
                    print(f"    {k}: {short(v, max_chars)}")
            else:
                print(f"    state: {short(state, max_chars)}")
    else:
        shown = valid[-tail:] if tail else valid
        if len(shown) < len(valid):
            print(f"  ... ({len(valid) - len(shown)} registros anteriores omitidos; usá --tail 0 para verlos todos)")
        first = len(valid) - len(shown) + 1
        for n, (off, length, crc, _, rec) in enumerate(shown, first):
            print(f"  #{n:<4} @{off:<7} len={length:<6} crc={crc:#010x}  {short(rec, max_chars)}")
        print(f"  registros válidos: {len(valid)}")
    if broken:
        off, _, _, _, why = broken[-1]
        print(f"  COLA ROTA @{off}: {why}")
        print(f"  -> {len(data) - good} bytes sobrantes. Al arrancar, Journal.recover() hace truncate({good}) y los descarta.")
    elif good == len(data):
        print("  estado del archivo: íntegro (no hay cola rota)")
    if hexdump:
        print("  hexdump de los primeros 64 bytes:")
        chunk = data[:64]
        for i in range(0, len(chunk), 16):
            row = chunk[i:i + 16]
            print("   %04x  %-47s  %s" % (i, " ".join(f"{b:02x}" for b in row), "".join(chr(b) if 32 <= b < 127 else "." for b in row)))


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("path")
    p.add_argument("--max-chars", type=int, default=300, help="largo máximo con que se imprime cada registro")
    p.add_argument("--tail", type=int, default=20, help="cuántos registros del final de cada WAL se muestran (0 = todos)")
    p.add_argument("--hex", action="store_true", help="agrega un hexdump de los primeros 64 bytes de cada archivo")
    a = p.parse_args(argv)
    root = Path(a.path)
    if not root.exists():
        sys.exit(f"no existe {root}")
    if root.is_file():
        dump_file(root, a.max_chars, a.tail, a.hex)
        return 0
    files = sorted(f for f in root.rglob("*") if f.is_file())
    if not files:
        print(f"{root}: vacío")
    for f in files:
        rel = f.relative_to(root)
        if f.name == "snapshot.bin" or (f.name.startswith("wal.") and f.suffix == ".bin") or f.suffix == ".blk":
            dump_file(f, a.max_chars, a.tail, a.hex)
        elif f.name.endswith(".tmp"):
            print(f"\n=== {f}: archivo temporal ({f.stat().st_size} bytes). Es un snapshot a medio escribir; el nodo lo borra al arrancar.")
        elif f.name == ".failpoints_fired":
            print(f"\n=== {f}: failpoints que ya se dispararon en este volumen: {f.read_text().split()}")
        else:
            print(f"\n--- {rel} ({f.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
