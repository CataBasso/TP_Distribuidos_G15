import sys, time
from common.protocol import encode, decode, batch_message
from common.protocol.internal import serialize, deserialize

rows_n = int(sys.argv[1]) if len(sys.argv) > 1 else 200
abstract = int(sys.argv[2]) if len(sys.argv) > 2 else 1500
row = {"url": "http://x/y", "name": "n" * 20, "lang": "en", "date_modified": "2001-01-01 00:00:00",
       "abstract": "x" * abstract, "sections": "s" * 500, "image_url": "http://i/j.png"}
# strings DISTINTAS por fila: pickle memoiza objetos idénticos y con copias superficiales mediría de menos
msg = batch_message((1, 1), 0, [{k: f"{v}{i}" for k, v in row.items()} for i in range(rows_n)])
def t(fn, n=30):
    s = time.perf_counter()
    for _ in range(n): fn()
    return (time.perf_counter() - s) / n * 1e3

# Comparación de los dos codecs: el propio (estricto, cliente<->Gateway) y el interno (pickle, entre etapas y WAL)
for name, enc, dec in (("propio (externo)", encode, decode), ("pickle (interno)", serialize, deserialize)):
    data = enc(msg)
    print(f"[{name}] batch de {rows_n} filas = {len(data)/1024:.0f} KiB")
    print(f"  decode : {t(lambda: dec(data)):.2f} ms")
    print(f"  encode : {t(lambda: enc(msg)):.2f} ms")
    print(f"  decode + encode (una etapa que reenvía) = {t(lambda: enc(dec(data))):.2f} ms/batch")
