import argparse
import json
import subprocess
import sys
from pathlib import Path


def local(state_dir: Path, ck: str) -> dict:
    """Corre dentro del contenedor descartable: devuelve {"own": [[a,b],...], "total": N|None, "done": bool}."""
    from common.ft.journal import read_frames
    own, total, done = set(), None, False
    dirs = {p.parent for p in state_dir.rglob("snapshot.bin")} | {p.parent for p in state_dir.rglob("wal.*.bin")}
    for d in sorted(dirs):
        gen = 0
        records, _ = read_frames(d / "snapshot.bin")
        if records:
            gen = int(records[0]["gen"])
            st = records[0]["state"]
            if isinstance(st, dict) and "own" in st:
                for a, b in st["own"].get(ck, []):
                    own.update(range(a, b + 1))
                total = st.get("total", {}).get(ck, total)
                done = done or ck in st.get("done", {})
        wal, _ = read_frames(d / f"wal.{gen}.bin")
        for r in wal:
            if len(r) >= 2 and r[1] == ck:
                if r[0] == "own":
                    own.add(r[2])
                elif r[0] == "total":
                    total = r[2]
                elif r[0] == "done":
                    done = True
    ranges, start, prev = [], None, None
    for b in sorted(own):
        if start is None:
            start = prev = b
        elif b == prev + 1:
            prev = b
        else:
            ranges.append([start, prev]); start = prev = b
    if start is not None:
        ranges.append([start, prev])
    return {"own": ranges, "total": total, "done": done}


def remote(container: str, ck: str) -> dict:
    vol = subprocess.run(
        ["docker", "inspect", "-f", '{{range .Mounts}}{{if eq .Destination "/state"}}{{.Name}}{{end}}{{end}}', container],
        capture_output=True, text=True, check=True).stdout.strip()
    if not vol:
        raise SystemExit(f"{container} no tiene volumen /state")
    root = Path(__file__).resolve().parent.parent
    out = subprocess.run(
        ["docker", "run", "--rm", "-v", f"{vol}:/state:ro", "-v", f"{root}/src:/src:ro", "-v", f"{root}/tools:/tools:ro",
         "-e", "PYTHONPATH=/src", "tpdist/base:latest", "python3", "/tools/find_gaps.py", "--local", "/state", ck],
        capture_output=True, text=True, check=True).stdout
    return json.loads(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--local", metavar="DIR")
    ap.add_argument("client_key")
    ap.add_argument("containers", nargs="*")
    a = ap.parse_args()
    if a.local:
        print(json.dumps(local(Path(a.local), a.client_key)))
        return
    if not a.containers:
        ap.error("indicá al menos un contenedor")
    own, total = set(), None
    for c in a.containers:
        r = remote(c, a.client_key)
        mine = sum(b - x + 1 for x, b in r["own"])
        print(f"{c}: completó {mine} batches, total={r['total']}, done={r['done']}")
        for x, b in r["own"]:
            own.update(range(x, b + 1))
        total = r["total"] if r["total"] is not None else total
    if total is None:
        sys.exit("ninguna réplica conoce el total (¿llegó el EOF?)")
    missing = sorted(set(range(total)) - own)
    print(f"\ntotal={total}  cubiertos={len(own)}  faltan={len(missing)}")
    if missing:
        print("batch_id que NO completó ninguna réplica:", missing[:50], "..." if len(missing) > 50 else "")
    else:
        print("cobertura completa: no hay huecos en esta etapa")


if __name__ == "__main__":
    main()