"""Ejecuta `python -m supervisor` como un proceso de verdad."""
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parent.parent / "src"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def valid_env(**overrides):
    env = {
        "SUPERVISOR_ID": "0", "SUPERVISOR_COUNT": "1", "MONITORED_NODES": "nodo_que_no_existe",
        "HEARTBEAT_PORT": "9000", "ELECTION_PORT": str(free_port()),
        "PING_INTERVAL": "0.2", "PING_TIMEOUT": "0.1",
        "MISS_LIMIT": "1000",               # que nunca llegue a reiniciar nada (no se toca Docker)
        "LEADER_MISS_LIMIT": "3", "STALL_LIMIT": "1000",
        "ELECTION_TIMEOUT": "2", "COORDINATOR_TIMEOUT": "5",
    }
    env.update(overrides)
    return {k: v for k, v in env.items() if v is not None}


class Process:
    def __init__(self, env):
        full = {**os.environ, **env, "PYTHONPATH": str(SRC), "PYTHONUNBUFFERED": "1"}
        self.proc = subprocess.Popen([sys.executable, "-m", "supervisor"], cwd=SRC, env=full,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.lines = []
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            self.lines.append(line)

    def output(self):
        return "".join(self.lines)

    def wait_for_output(self, text, timeout=5.0):
        deadline = time.monotonic() + timeout
        while text not in self.output():
            assert time.monotonic() < deadline, f"no apareció {text!r}. Salida:\n{self.output()}"
            assert self.proc.poll() is None, f"el proceso terminó antes. Salida:\n{self.output()}"
            time.sleep(0.02)

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait()


@pytest.fixture
def run_process():
    started = []

    def start(env):
        p = Process(env)
        started.append(p)
        return p

    yield start
    for p in started:
        p.kill()


def test_a_missing_variable_exits_with_a_clear_message(run_process):
    p = run_process(valid_env(STALL_LIMIT=None))
    assert p.proc.wait(timeout=8) != 0
    time.sleep(0.1)
    assert "STALL_LIMIT" in p.output()


def test_an_invalid_value_exits_with_code_2_and_says_why(run_process):
    p = run_process(valid_env(SUPERVISOR_ID="5"))
    assert p.proc.wait(timeout=8) == 2
    time.sleep(0.1)
    assert "config_invalid" in p.output() and "SUPERVISOR_ID=5" in p.output()
    assert "Traceback" not in p.output()


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_it_starts_and_stops_cleanly_on_a_signal(run_process, sig):
    p = run_process(valid_env())
    p.wait_for_output("supervisor_started")
    p.wait_for_output("became_leader")             
    time.sleep(0.5)                                     
    assert p.proc.poll() is None
    p.proc.send_signal(sig)
    assert p.proc.wait(timeout=5) == 0
    time.sleep(0.1)
    assert "supervisor_stopped" in p.output()
    assert "Traceback" not in p.output()


def test_it_frees_the_election_port_when_it_stops(run_process):
    port = free_port()
    p = run_process(valid_env(ELECTION_PORT=str(port)))
    p.wait_for_output("became_leader")
    assert socket.socket().connect_ex(("127.0.0.1", port)) == 0
    p.proc.send_signal(signal.SIGTERM)
    assert p.proc.wait(timeout=5) == 0
    assert socket.socket().connect_ex(("127.0.0.1", port)) != 0
