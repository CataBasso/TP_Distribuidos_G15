"""Chaos Monkey: mata contenedores con `docker kill -s KILL` (un kill -9) para probar la tolerancia a fallas.

Ejemplos (con el sistema levantado):
  # uno al azar cada 5 s durante 60 s
  python3 tools/chaos_monkey.py --duration 60 --interval 5
  # SIEMPRE el mismo nodo, cada 10 s durante 60 s (empieza a los 15 s)
  python3 tools/chaos_monkey.py --target word_reducer_0 --interval 10 --duration 60 --start-after 15
  # una sola vez a un nodo / a todas las réplicas de una etapa / al Gateway / a la mitad del sistema
  python3 tools/chaos_monkey.py --target gateway_0 --once
  python3 tools/chaos_monkey.py --scenario stage:word_mapper --once
  python3 tools/chaos_monkey.py --scenario storm --once
  # caída del líder de los Supervisores
  python3 tools/chaos_monkey.py --scenario leader --once
  # TODO el sistema y todos los Supervisores menos uno que NO era el líder (RabbitMQ y clientes quedan vivos)
  python3 tools/chaos_monkey.py --scenario blackout
  python3 tools/chaos_monkey.py --scenario blackout --keep supervisor_1     # elegir cuál se salva
Agregá --dry-run a cualquiera para ver a quién mataría sin matar.
"""
import argparse
import random
import re
import subprocess
import sys
import time

PROTECTED = ("rabbitmq", "client_")
SUPERVISOR_RE = re.compile(r"^supervisor_(\d+)$")
ROLE_RE = re.compile(r"action=(became_leader|ceased_leader)")


#Nombres de los contenedores en ejecución del compose actual
def list_containers(runner=None):
    run = runner or _docker
    out = run(["ps", "--format", "{{.Names}}"])
    return sorted(n for n in out.split() if n)


def _docker(args):
    return subprocess.run(["docker"] + args, capture_output=True, text=True, check=False).stdout


def _docker_logs(args):
    # los logs de la aplicación pueden salir por stderr: se juntan los dos canales
    r = subprocess.run(["docker"] + args, capture_output=True, text=True, check=False)
    return r.stdout + r.stderr


def eligible(names):
    out = []
    for n in names:
        if n.startswith(PROTECTED):
            continue
        out.append(n)
    return out


def supervisors_of(names):
    """Supervisores en ejecución, ordenados por id."""
    sups = [(int(m.group(1)), n) for n in names if (m := SUPERVISOR_RE.match(n))]
    return [n for _, n in sorted(sups)]


def find_leader(names, runner=None):
    """Nombre del Supervisor que es líder ahora. Se lee la última línea became_leader/ceased_leader
    del log de cada uno; si no se puede saber, se asume el de id más alto (así lo elige el Bully)."""
    sups = supervisors_of(names)
    if not sups:
        return None
    run = runner or _docker_logs
    leaders = []
    for s in sups:
        roles = ROLE_RE.findall(run(["logs", s]) or "")
        if roles and roles[-1] == "became_leader":
            leaders.append(s)
    return leaders[-1] if leaders else sups[-1]


def default_keep(names, leader=None):
    """El Supervisor que se salva en el apagón: uno que NO sea el líder (el de id más bajo)."""
    sups = supervisors_of(names)
    if not sups:
        return None
    others = [s for s in sups if s != leader]
    return others[0] if others else sups[0]


#Devuelve la lista de contenedores a matar para el escenario dado
def pick_victims(scenario, names, rng, targets=None, keep=None, leader=None):
    pool = eligible(names)
    if targets:
        return [n for n in names if n in set(targets)]
    if scenario in ("random", "storm"):
        # nunca matar al último Supervisor vivo: sin ninguno, nadie levanta lo que se cae
        sups = supervisors_of(names)
        if sups:
            spared = default_keep(names, leader) if len(sups) == 1 or scenario == "storm" else None
            pool = [n for n in pool if n != spared]
    if scenario == "random":
        return [rng.choice(pool)] if pool else []
    if scenario == "gateway":
        gws = [n for n in pool if n.startswith("gateway_")]
        return [rng.choice(gws)] if gws else []
    if scenario == "storm":
        return rng.sample(pool, max(1, len(pool) // 2)) if pool else []
    if scenario == "leader":
        return [leader] if leader else []
    if scenario == "blackout":
        saved = keep if keep is not None else default_keep(names, leader)
        return [n for n in pool if n != saved]
    if scenario.startswith("stage:"):
        prefix = scenario.split(":", 1)[1]
        return [n for n in pool if n.startswith(prefix)]
    raise SystemExit(f"escenario desconocido: {scenario}")


def kill(names, dry_run=False, runner=None):
    run = runner or _docker
    for n in names:
        print(f"[chaos] kill -9 {n}", flush=True)
    if names and not dry_run:
        run(["kill", "-s", "KILL"] + list(names))    


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--scenario", default="random",
                   help="random | gateway | storm | leader | blackout | stage:<prefijo>")
    p.add_argument("--target", default=None,
                   help="nombre(s) exacto(s) de contenedor a matar, separados por coma (ej. word_reducer_0)")
    p.add_argument("--keep", default=None,
                   help="blackout: Supervisor que se salva (por defecto uno que no sea el líder)")
    p.add_argument("--interval", type=float, default=5.0, help="segundos entre ataques")
    p.add_argument("--duration", type=float, default=60.0, help="segundos totales de la sesión de ataques")
    p.add_argument("--start-after", type=float, default=0.0, help="segundos de espera antes del primer ataque")
    p.add_argument("--once", action="store_true", help="un solo ataque y termina")
    p.add_argument("--repeat", action="store_true",
                   help="repetir cada --interval también para gateway/storm/leader/stage (por defecto sólo random y --target)")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args(argv)
    rng = random.Random(a.seed)
    targets = [t.strip() for t in a.target.split(",") if t.strip()] if a.target else None
    repeating = not a.once and a.scenario != "blackout" and (a.scenario == "random" or targets or a.repeat)
    if a.start_after > 0:
        print(f"[chaos] espero {a.start_after:g} s antes del primer ataque", flush=True)
        time.sleep(a.start_after)
    deadline = time.time() + a.duration
    while True:
        names = list_containers()
        leader = find_leader(names) if a.scenario in ("leader", "blackout") else None
        if a.scenario == "blackout":
            print(f"[chaos] líder actual: {leader}; se salva: {a.keep or default_keep(names, leader)}", flush=True)
        victims = pick_victims(a.scenario, names, rng, targets, a.keep, leader)
        if targets:
            for t in targets:
                if t not in names:
                    print(f"[chaos] {t} no está en ejecución", flush=True)
        if not victims:
            print("[chaos] no hay víctimas elegibles ")
        kill(victims, a.dry_run)
        if not repeating or time.time() + a.interval > deadline:
            return 0
        time.sleep(a.interval)


if __name__ == "__main__":
    sys.exit(main())