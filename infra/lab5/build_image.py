"""Build on the ARM64 server and import the same image on both k3s workers."""

import argparse
import hashlib
import json
import re
import shlex
import subprocess
import tarfile
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INFRA = ROOT / "infra"
STATE = INFRA / ".state"
PORTS = {"server": 2240, "worker1": 2241, "worker2": 2242}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def ssh(node):
    return [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "UserKnownHostsFile=infra/.state/known_hosts",
        "-o",
        "ServerAliveInterval=30",
        "-o",
        "ConnectTimeout=15",
        "-i",
        f"infra/.vagrant/machines/{node}/virtualbox/private_key",
        "-p",
        str(PORTS[node]),
        "vagrant@127.0.0.1",
    ]


def execute(command, log, *, input_path=None, output_path=None):
    with ExitStack() as stack:
        errors = stack.enter_context(log.open("w"))
        print("$", shlex.join(command), file=errors, flush=True)
        source = stack.enter_context(input_path.open("rb")) if input_path else subprocess.DEVNULL
        target = stack.enter_context(output_path.open("wb")) if output_path else errors
        result = subprocess.run(command, cwd=ROOT, stdin=source, stdout=target, stderr=errors, check=False)
        print(f"\nexit_code: {result.returncode}", file=errors)
    if result.returncode:
        raise RuntimeError(f"Command failed ({result.returncode}), see {log}")


def source_files():
    files = sorted((ROOT / "app").glob("*.py")) + [
        ROOT / path
        for path in (
            "config/skill_aliases.csv",
            "pyproject.toml",
            "uv.lock",
            "infra/s3.py",
            "infra/lab5/__init__.py",
            "infra/lab5/runner.py",
            "infra/lab5/Dockerfile",
        )
    ]
    for path in files:
        if path.is_symlink() or not path.is_file():
            raise RuntimeError(f"Required regular source file missing: {path.relative_to(ROOT)}")
    return files


def build(image):
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*:[A-Za-z0-9_][A-Za-z0-9_.-]*", image):
        raise ValueError("Use a local image name and tag, e.g. lab5-analytics:v2")
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    evidence = INFRA / "lab5/evidence/build" / run_id
    evidence.mkdir(parents=True, exist_ok=False)
    STATE.mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=STATE) as folder:
        context = Path(folder) / "context.tar"
        archive = Path(folder) / "image.tar"
        files = source_files()
        with tarfile.open(context, "w") as tar:
            for path in files:
                tar.add(path, arcname=str(path.relative_to(ROOT)), recursive=False)
        write_json(evidence / "sources.json", {str(p.relative_to(ROOT)): digest(p) for p in files})
        server = ssh("server")
        execute(server + ["sudo systemctl start docker.service"], evidence / "docker-start.log")
        try:
            # Docker accepts the whitelisted tar context directly from stdin.
            execute(
                server + [f"sudo docker build -t {image} -f infra/lab5/Dockerfile -"],
                evidence / "docker-build.log",
                input_path=context,
            )
            fmt = '{"architecture":{{json .Architecture}},"os":{{json .Os}},"id":{{json .Id}}}'
            inspect = evidence / "image-inspect.json"
            execute(
                server + [f"sudo docker image inspect --format {shlex.quote(fmt)} {image}"],
                evidence / "image-inspect.log",
                output_path=inspect,
            )
            info = json.loads(inspect.read_text())
            if (info["os"], info["architecture"]) != ("linux", "arm64"):
                raise RuntimeError("The image must target linux/arm64")
            execute(server + [f"sudo docker save {image}"], evidence / "docker-save.log", output_path=archive)
        finally:
            execute(server + ["sudo systemctl stop docker.service docker.socket"], evidence / "docker-stop.log")

        def import_worker(node):
            execute(
                ssh(node) + ["sudo k3s ctr images import -"], evidence / f"{node}-import.log", input_path=archive
            )
            ref = f"docker.io/library/{image}"
            log = evidence / f"{node}-images.log"
            execute(ssh(node) + [f"sudo k3s ctr images ls name=={ref}"], log)
            if not any(line.split()[:1] == [ref] for line in log.read_text().splitlines()):
                raise RuntimeError(f"Image missing on {node}")

        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(import_worker, ("worker1", "worker2")))
        write_json(evidence / "image-archive.json", {"image": image, "sha256": digest(archive)})
    print(f"Imported {image} on both workers. Logs: {evidence}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="lab5-analytics:v2")
    args = parser.parse_args()
    build(args.image)


if __name__ == "__main__":
    main()
