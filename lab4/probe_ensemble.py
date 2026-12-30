"""Exercise real ZooKeeper roles, quorum loss and an ephemeral zkCli session."""

import argparse
import json
import logging
import os
import shlex
import socket
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

from kazoo.client import KazooClient
from kazoo.handlers.threading import KazooTimeoutError

HOSTS = "127.0.0.1:12181,127.0.0.1:12182,127.0.0.1:12183"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("lab4/logs")
        / datetime.now(UTC).strftime("probe-%Y%m%dT%H%M%SZ")
        / "infrastructure",
    )
    parser.add_argument("--compose", default=str(Path(__file__).with_name("compose.yaml")))
    args = parser.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=False)
    logging.basicConfig(level=logging.WARNING)
    command_log = out / "commands.txt"
    compose = [
        "docker",
        "compose",
        "-f",
        os.path.relpath(args.compose),
    ]

    def command(parts, timeout=45, check=True):
        with command_log.open("a") as f:
            f.write("$ " + shlex.join(parts) + "\n")
        p = subprocess.run(parts, capture_output=True, text=True, timeout=timeout, check=False)
        with command_log.open("a") as f:
            f.write(p.stdout + p.stderr + "\nexit_code=" + str(p.returncode) + "\n\n")
        if check and p.returncode:
            raise RuntimeError("Command failed: " + shlex.join(parts))
        return p.stdout + p.stderr

    def fourletter(port, word="srvr"):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=3) as s:
                s.sendall(word.encode())
                s.shutdown(socket.SHUT_WR)
                data = b""
                while True:
                    p = s.recv(65536)
                    if not p:
                        break
                    data += p
            return data.decode()
        except OSError as e:
            return type(e).__name__ + ": " + str(e)

    def statuses():
        result = {}
        for n in [1, 2, 3]:
            raw = command(compose + ["exec", "-T", f"zk{n}", "zkServer.sh", "status"], check=False)
            result[f"zk{n}"] = raw
        return result

    def healthy(timeout=60):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            roles = statuses()
            if (
                sum("Mode: leader" in r for r in roles.values()) == 1
                and sum("Mode: follower" in r for r in roles.values()) == 2
            ):
                return roles
            time.sleep(2)
        raise RuntimeError("Ensemble did not become healthy")

    result = {
        "started_at": datetime.now(UTC).isoformat(),
        "version": "3.9.6",
        "session_timeout_seconds": 10,
    }
    stopped = []
    client = None
    try:
        roles = healthy()
        result["initial_roles"] = roles
        info = {}
        for n in [1, 2, 3]:
            info[f"zk{n}"] = command(
                compose
                + [
                    "exec",
                    "-T",
                    f"zk{n}",
                    "sh",
                    "-c",
                    "cat /data/myid; java -version; cat /conf/zoo.cfg",
                ]
            )
        result["configuration_and_java"] = info
        client = KazooClient(hosts=HOSTS, timeout=10)
        client.start(timeout=10)
        path = "/lab4-infrastructure-" + str(time.time_ns())
        client.create(path, b"initial")
        first = next(name for name, raw in roles.items() if "Mode: follower" in raw)
        command(compose + ["stop", "--timeout", "5", first])
        stopped.append(first)
        client.set(path, b"one-server-down")
        value, stat = client.get(path)
        if value != b"one-server-down":
            raise RuntimeError("Unexpected value with one server offline")
        result["one_server_down"] = {
            "stopped": first,
            "write_and_read_succeeded": True,
            "value": value.decode(),
            "version": stat.version,
            "server_statuses": statuses(),
        }
        second = next(name for name, raw in roles.items() if "Mode: leader" in raw)
        command(compose + ["stop", "--timeout", "5", second])
        stopped.append(second)
        last = next(name for name in roles if name not in stopped)
        time.sleep(3)
        async_result = client.set_async(path, b"two-servers-down")
        try:
            async_result.get(timeout=6)
            raise AssertionError("Write unexpectedly succeeded without quorum")
        except KazooTimeoutError:
            result["two_servers_down"] = {
                "stopped": list(stopped),
                "remaining": last,
                "write_timed_out": True,
                "client_state": client.state,
                "remaining_server_srvr": fourletter(12180 + int(last[-1])),
                "server_statuses": statuses(),
            }
        client.stop()
        client.close()
        client = None
        command(compose + ["start"] + stopped)
        stopped = []
        result["restored_roles"] = healthy()
        client = KazooClient(hosts=HOSTS, timeout=10)
        client.start(timeout=10)
        client.set(path, b"restored")
        if client.get(path)[0] != b"restored":
            raise RuntimeError("Read after quorum restoration failed")
        result["restored_read_write"] = True
        # The creator is a real zkCli session, distinct from this observer client.
        ephemeral = path + "-ephemeral"
        cli_cmd = compose + [
            "exec",
            "-T",
            "zk1",
            "zkCli.sh",
            "-server",
            "127.0.0.1:2181",
        ]
        with command_log.open("a") as f:
            f.write(
                "$ "
                + shlex.join(cli_cmd)
                + "\nstdin: create -e "
                + ephemeral
                + " temporary\n[session kept open, then quit]\n"
            )
        with (out / "zkcli-ephemeral.log").open("w") as stdout:
            cli = subprocess.Popen(
                cli_cmd,
                stdin=subprocess.PIPE,
                stdout=stdout,
                stderr=subprocess.STDOUT,
                text=True,
            )
        try:
            cli.stdin.write("create -e " + ephemeral + " temporary\n")
            cli.stdin.flush()
            deadline = time.monotonic() + 15
            while not client.exists(ephemeral):
                if time.monotonic() > deadline:
                    raise RuntimeError("zkCli ephemeral node not created")
                time.sleep(0.2)
            raw, stat = client.get(ephemeral)
            if not stat.ephemeralOwner or raw != b"temporary":
                raise RuntimeError("Expected an ephemeral znode with the test value")
            before = {
                "path": ephemeral,
                "exists": True,
                "value": raw.decode(),
                "ephemeralOwner": stat.ephemeralOwner,
            }
            cli.stdin.write("quit\n")
            cli.stdin.flush()
            cli.wait(timeout=15)
            deadline = time.monotonic() + 12
            while client.exists(ephemeral):
                if time.monotonic() > deadline:
                    raise RuntimeError("Ephemeral node survived closed session")
                time.sleep(0.2)
            result["ephemeral"] = {
                "before_close": before,
                "after_close": {"exists": False},
                "creator": "zkCli.sh create -e; quit",
                "observer": "independent Kazoo session",
            }
        finally:
            if cli.poll() is None:
                cli.terminate()
                cli.wait(timeout=10)
            cli.stdin.close()
        result["final_roles"] = healthy()
        result["passed"] = True
    finally:
        if client is not None:
            client.stop()
            client.close()
        if stopped:
            command(compose + ["start"] + stopped, check=False)
            result["cleanup_roles"] = healthy()
        (out / "summary.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
