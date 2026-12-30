"""Deploy supported RustFS SNSD on one local-path PVC, without logging credentials."""

import argparse
import base64
import json
import os
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent
BASE_IMAGE = "rustfs/rustfs@sha256:1803faef57627e2d9c2e7d89d655d712ddded5389040054987163043fecb6a3c"


def load_credentials(env_file):
    values = {}
    if env_file:
        for raw in Path(env_file).read_text().splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            if key in {"S3_ACCESS_KEY", "S3_SECRET_KEY", "RUSTFS_ACCESS_KEY", "RUSTFS_SECRET_KEY"}:
                values[key] = value.strip().strip("\"'")
    # Explicit environment values take precedence over a local env file.
    values.update(
        {
            key: os.environ[key]
            for key in values.keys() | {"S3_ACCESS_KEY", "S3_SECRET_KEY", "RUSTFS_ACCESS_KEY", "RUSTFS_SECRET_KEY"}
            if key in os.environ
        }
    )
    access = values.get("S3_ACCESS_KEY") or values.get("RUSTFS_ACCESS_KEY")
    secret = values.get("S3_SECRET_KEY") or values.get("RUSTFS_SECRET_KEY")
    if not access or not secret:
        raise SystemExit("Set S3_ACCESS_KEY/S3_SECRET_KEY or provide --env-file; credentials are never printed.")
    return access, secret


def write_secret(access, secret, path):
    payload = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": "rustfs-credentials", "namespace": "data-lab"},
        "type": "Opaque",
        "data": {
            "access-key": base64.b64encode(access.encode()).decode(),
            "secret-key": base64.b64encode(secret.encode()).decode(),
        },
    }
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    descriptor = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        json.dump(payload, stream)
        stream.write("\n")
    path.chmod(0o600)


def run(kubectl, *args, input=None, capture=False):
    return subprocess.run(kubectl + list(args), input=input, text=True, check=True, capture_output=capture)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", default=None)
    parser.add_argument("--kubeconfig", type=Path, default=ROOT / ".state/kubeconfig.yaml")
    parser.add_argument("--kubectl", default="kubectl")
    parser.add_argument(
        "--image", default=None, help="Optional exact source image digest, e.g. rustfs/rustfs@sha256:..."
    )
    parser.add_argument(
        "--render-only", action="store_true", help="Write private Secret without contacting Kubernetes"
    )
    args = parser.parse_args()
    access, secret = load_credentials(args.env_file)
    secret_path = ROOT / ".state/rustfs-secret.json"
    write_secret(access, secret, secret_path)
    if args.render_only:
        print("Private Secret rendered under infra/.state (mode 0600).")
        return
    kubectl = [args.kubectl, "--kubeconfig", str(args.kubeconfig)]
    namespace = json.dumps({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "data-lab"}})
    run(kubectl, "apply", "-f", "-", input=namespace)
    # Credentials are read from a private file, never passed in process arguments.
    run(kubectl, "apply", "-f", str(secret_path), capture=True)
    manifest = (ROOT / "manifests/rustfs.yaml").read_text()
    if args.image:
        if not re.fullmatch(r"rustfs/rustfs@sha256:[0-9a-f]{64}", args.image):
            raise SystemExit("--image must pin the official rustfs/rustfs repository by SHA-256 digest")
        manifest = manifest.replace("image: " + BASE_IMAGE, "image: " + args.image)
    run(kubectl, "apply", "-f", "-", input=manifest)
    run(kubectl, "-n", "data-lab", "rollout", "status", "statefulset/rustfs", "--timeout=300s")
    run(kubectl, "-n", "data-lab", "get", "pods,pvc,service", "-o", "wide")
    print("Internal endpoint: http://rustfs.data-lab.svc.cluster.local:9000")
    print("Local S3 tunnel: make -C infra storage-forward")


if __name__ == "__main__":
    main()
