"""Generate private Ansible inventory from the actual Vagrant SSH configuration."""

import json
import shlex
import subprocess
from pathlib import Path

root = Path(__file__).resolve().parent
raw = subprocess.check_output(["vagrant", "ssh-config"], cwd=root, text=True)
hosts = {}
current = None
for line in raw.splitlines():
    parts = shlex.split(line)
    if not parts:
        continue
    if parts[0] == "Host":
        current = parts[1]
        hosts[current] = {}
    elif current and len(parts) > 1:
        hosts[current][parts[0]] = " ".join(parts[1:])
for name in ["server", "worker1", "worker2"]:
    if name not in hosts or "IdentityFile" not in hosts[name]:
        raise SystemExit("Run vagrant up for all three nodes first")


def row(name, ip):
    c = hosts[name]
    return f"{name} ansible_host={c['HostName']} ansible_port={c['Port']} ansible_user={c['User']} ansible_ssh_private_key_file={json.dumps(c['IdentityFile'])} node_ip={ip} ansible_python_interpreter=/usr/bin/python3"


known = root / ".state/known_hosts"
known.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
keys = []
for name in ["server", "worker1", "worker2"]:
    c = hosts[name]
    keys.append(
        subprocess.check_output(
            ["ssh-keyscan", "-T", "5", "-t", "ed25519", "-p", c["Port"], c["HostName"]],
            text=True,
            stderr=subprocess.DEVNULL,
        )
    )
known.write_text("".join(keys))
known.chmod(0o600)
text = (
    "[k3s_server]\n"
    + row("server", "192.168.56.20")
    + "\n\n[k3s_agents]\n"
    + row("worker1", "192.168.56.21")
    + "\n"
    + row("worker2", "192.168.56.22")
    + "\n\n[k3s_cluster:children]\nk3s_server\nk3s_agents\n\n[k3s_cluster:vars]\n"
    + "ansible_ssh_common_args="
    + shlex.quote("-o StrictHostKeyChecking=yes -o UserKnownHostsFile=" + str(known) + " -o IdentitiesOnly=yes")
    + "\n"
)
out = root / ".state/inventory.ini"
out.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
out.write_text(text)
out.chmod(0o600)
print(out)
