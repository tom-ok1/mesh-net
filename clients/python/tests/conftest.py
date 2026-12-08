"""Real meshd processes, each one node on a socket of its own.

The binary is the one MESHD_BIN names, else the one cargo built in this
repository. Without either the tests are skipped; with MESHD_BIN set they never
are.
"""

import os
import socket
import subprocess
import time
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[3]
STARTS_WITHIN_S = 20
MESH = "4d" * 16


def meshd_binary():
    named = os.environ.get("MESHD_BIN")
    if named:
        assert Path(named).is_file(), f"MESHD_BIN names {named}, which is not a file"
        return named
    for profile in ("debug", "release"):
        built = REPOSITORY / "target" / profile / "meshd"
        if built.is_file():
            return str(built)
    pytest.skip("no meshd: build it (cargo build -p meshd) or name it in MESHD_BIN")


def free_udp_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def printed(*arguments):
    return subprocess.run(arguments, check=True, capture_output=True, text=True).stdout.strip()


class Daemon:
    """One meshd, a member of the mesh whose issuer and ledger `directory` holds."""

    def __init__(self, binary, directory, name, node_id):
        self.binary = binary
        self.socket = directory / f"{name}.sock"
        self.admin_socket = directory / f"{name}-admin.sock"
        self.seed_file = directory / f"{name}.seed"
        self.issuer_seed_file = directory / "issuer.seed"
        self.ledger = directory / "ledger"
        self.port = free_udp_port()
        self.log = directory / f"{name}.log"
        self.process = None
        self.node_id = node_id
        if not self.issuer_seed_file.exists():
            printed(binary, "keygen", "--out", str(self.issuer_seed_file))
        key = printed(binary, "keygen", "--out", str(self.seed_file))
        printed(
            binary, "issue", "--issuer-seed-file", str(self.issuer_seed_file), "--mesh", MESH,
            "--node", str(node_id), "--key", key, "--ledger", str(self.ledger))

    def start(self, dial=()):
        """Starts the node; every daemon it is to know must have been made before."""
        issuer = printed(self.binary, "public-key", "--seed-file", str(self.issuer_seed_file))
        arguments = [
            self.binary, "run", "--seed-file", str(self.seed_file),
            "--listen", f"127.0.0.1:{self.port}", "--socket", str(self.socket),
            "--admin-socket", str(self.admin_socket), "--no-discover",
            "--mesh", MESH, "--issuer", issuer, "--members-file", str(self.ledger)]
        for other in dial:
            arguments += ["--dial", f"127.0.0.1:{other.port}"]
        with open(self.log, "wb") as log:
            self.process = subprocess.Popen(arguments, stderr=log)
        deadline = time.monotonic() + STARTS_WITHIN_S
        while not self.socket.exists():
            assert self.process.poll() is None, f"meshd ended: {self.log.read_text()}"
            assert time.monotonic() < deadline, f"meshd serves no socket: {self.log.read_text()}"
            time.sleep(0.02)
        return self

    def stop(self):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            self.process.wait(timeout=10)


@pytest.fixture
def daemons(tmp_path):
    """A function that makes a meshd, not started; every one made is stopped."""
    binary = meshd_binary()
    made = []

    def make(name, directory=tmp_path):
        made.append(Daemon(binary, directory, name, len(made) + 1))
        return made[-1]

    yield make
    for daemon in made:
        daemon.stop()


@pytest.fixture
def meshd(daemons):
    """One meshd alone, serving."""
    return daemons("alone").start()
