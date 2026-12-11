"""Owned subprocess lifecycle shared by the local demo and benchmark runner."""
import json
import os
import pathlib
import socket
import signal
import subprocess
import time
import threading
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]


def environment():
    env = os.environ.copy()
    prefix = ROOT / ".deps/root/usr"
    if prefix.exists():
        paths = [str(prefix / "lib"), str(prefix / "lib/x86_64-linux-gnu")]
        if env.get("LD_LIBRARY_PATH"):
            paths.append(env["LD_LIBRARY_PATH"])
        env["LD_LIBRARY_PATH"] = ":".join(paths)
    return env


def unused_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class Cluster:
    def __init__(self, directory, build_dir="build", policy="least_in_flight", port=0, metrics_port=0, delay_ms=0,
                 generation_delay_ms=0, cache_entries=10000, cache_bytes=67108864, controls=False, proxy_options=None):
        self.directory = pathlib.Path(directory).resolve()
        self.build = (ROOT / build_dir).resolve()
        self.policy = policy
        self.port = port
        self.metrics_port = metrics_port or unused_port()
        self.delay_ms = delay_ms
        self.generation_delay_ms = generation_delay_ms
        self.cache_entries = cache_entries
        self.cache_bytes = cache_bytes
        self.controls = controls
        self.proxy_options = proxy_options or {}
        self.backend_configs = []
        self.backend_addresses = []
        self.backend_children = []
        self.restart_counts = [0] * 4
        self.children = []
        self.logs = []
        self.expected_exits = set()
        self.shutdown_errors = []
        self.address = None
        self.metrics_url = f"http://127.0.0.1:{self.metrics_port}/metrics"

    def launch(self, binary, config, name):
        path = self.directory / f"{name}.json"
        path.write_text(json.dumps(config, indent=2) + "\n")
        log_path = self.directory / f"{name}.log"
        log = log_path.open("w")
        self.logs.append(log)
        child = subprocess.Popen([str(self.build / binary), str(path)], stdout=log, stderr=log, env=environment())
        self.children.append(child)
        with (self.directory / "processes.jsonl").open("a") as identities:
            identities.write(json.dumps({"pid": child.pid, "binary": binary, "config": str(path)}) + "\n")
        until = time.monotonic() + 10
        while time.monotonic() < until:
            if child.poll() is not None:
                raise RuntimeError(f"{name} exited with {child.returncode}: {log_path.read_text()}")
            for line in log_path.read_text().splitlines():
                try:
                    event = json.loads(line)
                    if event.get("event", "").endswith("_started"):
                        return event["address"]
                except json.JSONDecodeError:
                    continue
            time.sleep(0.02)
        raise RuntimeError(f"{name} did not start; see {log_path}")

    def metrics(self):
        with urllib.request.urlopen(self.metrics_url, timeout=1) as response:
            return response.read().decode()

    def __enter__(self):
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
            from make_demo_corpus import generate
            generate(self.directory / "corpus")
            replicas = []
            for index in range(4):
                config = {
                    "listen": "127.0.0.1:0", "manifest": str(self.directory / "corpus/manifest.json"),
                    "enable_test_faults": self.delay_ms > 0 or self.generation_delay_ms > 0 or self.controls,
                    "test_delay_ms": self.delay_ms, "test_generation_delay_ms": self.generation_delay_ms,
                    "cache_entries": self.cache_entries, "cache_bytes": self.cache_bytes,
                }
                if self.controls:
                    config["test_control_file"] = str(self.directory / f"fault-{index}.json")
                    pathlib.Path(config["test_control_file"]).write_text("{}\n")
                address = self.launch("thumbnail_backend", config, f"backend-{index}")
                self.backend_configs.append(config)
                self.backend_addresses.append(address)
                self.backend_children.append(self.children[-1])
                replicas.append({"id": chr(ord("A") + index), "address": address, "concurrency": 4})
            proxy_config = {
                "listen": f"127.0.0.1:{self.port}", "metrics": f"127.0.0.1:{self.metrics_port}",
                "replicas": replicas, "policy": self.policy,
            }
            proxy_config.update(self.proxy_options)
            self.address = self.launch("thumbnail_proxy", proxy_config, "proxy")
            self.proxy_child = self.children[-1]
            until = time.monotonic() + 10
            while time.monotonic() < until:
                if any(child.poll() is not None for child in self.children):
                    raise RuntimeError(f"a service exited; see {self.directory}")
                try:
                    metrics = self.metrics()
                    # Wait until all four replicas are fully recovered, not merely ready.
                    if "rpc_ready 1\n" in metrics and metrics.count('rpc_replica_health{replica=') == 4:
                        values = [line.rsplit(" ", 1)[-1] for line in metrics.splitlines() if line.startswith("rpc_replica_health{")]
                        if values == ["1"] * 4:
                            return self
                except (OSError, TimeoutError):
                    pass
                time.sleep(0.05)
            raise RuntimeError(f"replicas did not become healthy; see {self.directory}")
        except BaseException:
            self.close()
            raise

    def set_fault(self, index, **fault):
        if not self.controls:
            raise RuntimeError("cluster fault controls were not enabled")
        destination = self.directory / f"fault-{index}.json"
        temporary = destination.with_suffix(".tmp")
        temporary.write_text(json.dumps(fault) + "\n")
        temporary.replace(destination)

    def kill_backend(self, index):
        child = self.backend_children[index]
        self.expected_exits.add(child.pid)
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)

    def restart_backend(self, index):
        if self.backend_children[index].poll() is None:
            raise RuntimeError("cannot restart a running backend")
        config = dict(self.backend_configs[index])
        config["listen"] = self.backend_addresses[index]
        self.restart_counts[index] += 1
        address = self.launch("thumbnail_backend", config, f"backend-{index}-restart-{self.restart_counts[index]}")
        self.backend_children[index] = self.children[-1]
        return address

    def check_processes(self):
        for child in self.children:
            if child.poll() is not None and child.pid not in self.expected_exits:
                raise RuntimeError(f"service {child.pid} exited unexpectedly with {child.returncode}; see {self.directory}")

    def close(self):
        # A second Ctrl+C during __exit__ must not strand backend processes.
        previous = None
        if threading.current_thread() is threading.main_thread():
            previous = signal.signal(signal.SIGINT, signal.SIG_IGN)
        exits = []
        try:
            for child in reversed(self.children):
                if child.poll() is None:
                    child.terminate()
                try:
                    child.wait(timeout=11)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                expected = child.pid in self.expected_exits
                exits.append({"pid": child.pid, "status": child.returncode, "intentional_fault": expected})
                if child.returncode != 0 and not expected:
                    self.shutdown_errors.append({"pid": child.pid, "status": child.returncode})
            if self.directory.exists():
                (self.directory / "process-exits.json").write_text(json.dumps(exits, indent=2) + "\n")
        finally:
            for log in self.logs:
                log.close()
            if previous is not None:
                signal.signal(signal.SIGINT, previous)

    def __exit__(self, exc_type, *unused):
        self.close()
        if exc_type is None and self.shutdown_errors:
            raise RuntimeError(f"services did not shut down cleanly: {self.shutdown_errors}; see {self.directory}")

