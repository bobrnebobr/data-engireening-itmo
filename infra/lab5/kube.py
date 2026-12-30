"""Common kubectl invocation and local transcripts for both experiments."""

import json
import shlex
import subprocess
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
KUBECONFIG = ROOT.parent / ".state/kubeconfig.yaml"


def now():
    return datetime.now(UTC).isoformat()


def run_directory(name):
    return ROOT / "evidence" / name / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


class Kubectl:
    def __init__(self, kubeconfig, evidence):
        self.command = ["kubectl", "--kubeconfig", str(kubeconfig.resolve()), "--request-timeout=110s"]
        self.evidence = evidence.resolve()
        self.evidence.mkdir(parents=True, exist_ok=False)
        self.transcript = self.evidence / "commands.txt"

    def run(self, *args, check=True, private=False, stdin=None):
        command = [*self.command, *map(str, args)]
        started = now()
        result = subprocess.run(command, input=stdin, text=True, capture_output=True, timeout=130, check=False)
        with self.transcript.open("a") as log:
            log.write(f"\n[{started}] $ {shlex.join(command)}\n")
            log.write("[redacted]\n" if private else result.stdout + result.stderr)
            log.write(f"[exit={result.returncode}; finished={now()}]\n")
        if check and result.returncode:
            raise RuntimeError(f"kubectl {args[0]} failed, see {self.transcript}")
        return result

    def json(self, *args):
        return json.loads(self.run(*args, "-o", "json").stdout)
