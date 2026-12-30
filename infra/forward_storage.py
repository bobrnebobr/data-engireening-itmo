"""Forward S3 through SSH to the cluster Service, avoiding API port-forward streams."""

import argparse
import os
import subprocess
from pathlib import Path

root = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--s3-port", type=int, default=19000)
parser.add_argument("--console-port", type=int, default=19001)
args = parser.parse_args()
state = root / ".state"
raw = subprocess.check_output(["vagrant", "ssh-config", "worker1"], cwd=root, text=True)
config = state / "storage-ssh.conf"
config.write_text(raw)
config.chmod(0o600)
ip = subprocess.check_output(
    [
        "kubectl",
        "--kubeconfig",
        str(state / "kubeconfig.yaml"),
        "-n",
        "data-lab",
        "get",
        "service",
        "rustfs",
        "-o",
        "jsonpath={.spec.clusterIP}",
    ],
    text=True,
).strip()
print(f"S3 http://127.0.0.1:{args.s3_port}; console http://127.0.0.1:{args.console_port}", flush=True)
os.execvp(
    "ssh",
    [
        "ssh",
        "-F",
        str(config),
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "UserKnownHostsFile=" + str(state / "known_hosts"),
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "ServerAliveInterval=30",
        "-N",
        "-L",
        f"127.0.0.1:{args.s3_port}:{ip}:9000",
        "-L",
        f"127.0.0.1:{args.console_port}:{ip}:9001",
        "worker1",
    ],
)
