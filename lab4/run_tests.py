"""Pause the active coordinator and verify failover with and without fencing."""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

import duckdb
from kazoo.client import KazooClient

from app.settings import get_s3_settings
from duckdb_analysis.check import configure_s3
from lab4.state import decode

ROOT = Path(__file__).resolve().parents[1]
HOSTS = "127.0.0.1:12181,127.0.0.1:12182,127.0.0.1:12183"


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def wait_for(predicate, timeout, label):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise TimeoutError(label)


class Run:
    def __init__(self, out, env):
        self.out = out
        self.env = env
        self.procs = []

    def spawn(self, args, name):
        with (self.out / f"{name}.stdout.log").open("w") as stream:
            p = subprocess.Popen(
                args,
                cwd=ROOT,
                env=self.env,
                stdout=stream,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self.procs.append(p)
        return p

    def stop(self):
        for p in reversed(self.procs):
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGCONT)
                os.killpg(p.pid, signal.SIGTERM)
        for p in self.procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()


def compare_pairs(connection, path, baseline):
    query = "SELECT skill_1,skill_2,count::BIGINT AS count FROM read_csv(?,header=true,delim=',',quote='\"',escape='\"')"
    connection.execute("CREATE OR REPLACE TEMP TABLE actual AS " + query, [path]).fetchall()
    connection.execute("CREATE OR REPLACE TEMP TABLE baseline AS " + query, [baseline]).fetchall()
    missing = connection.execute(
        "SELECT count(*) FROM (SELECT * FROM baseline EXCEPT ALL SELECT * FROM actual)"
    ).fetchall()[0][0]
    extra = connection.execute(
        "SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM baseline)"
    ).fetchall()[0][0]
    count, total = connection.execute("SELECT count(*),sum(count) FROM actual").fetchall()[0]
    if missing or extra:
        raise AssertionError(f"Frequency mismatch: missing={missing}, extra={extra}")
    return {
        "path": path,
        "baseline": baseline,
        "distinct_pairs": count,
        "frequency_sum": int(total),
        "missing": missing,
        "extra": extra,
        "matches": True,
    }


def verify_publications(fencing, accepted, rejected, pointer, version, publications):
    expected = [("B", 2)] if fencing else [("B", 2), ("A", 1)]
    if [(r["coordinator"], r["epoch"]) for r in accepted] != expected:
        raise RuntimeError("Unexpected publication order or epoch")
    if version != len(expected) or (pointer["coordinator"], pointer["epoch"]) != expected[-1]:
        raise RuntimeError("Unexpected result pointer")
    if [r["pointer_version"] for r in accepted] != list(range(1, version + 1)):
        raise RuntimeError("Unexpected pointer versions in the receiver journal")
    if len(publications) != version or {r["publication_id"] for r in accepted} != set(publications):
        raise RuntimeError("ZooKeeper publications differ from the receiver journal")
    failures = [(r["coordinator"], r["epoch"], r["error"]) for r in rejected]
    if failures != ([("A", 1, "BadVersionError")] if fencing else []):
        raise RuntimeError("Unexpected rejection of a publication")


def scenario(suite, fencing, env, baseline):
    name = "fenced" if fencing else "unfenced"
    out = suite / name
    out.mkdir()
    job_id = suite.name + "-" + name
    run = Run(out, dict(env, FENCING="1" if fencing else "0"))
    zk = KazooClient(hosts=HOSTS, timeout=10)
    zk.start(timeout=20)
    root = "/vacancy-lab4/jobs/" + job_id
    try:
        run.spawn(
            [
                sys.executable,
                "-m",
                "lab4.publisher",
                "--job-id",
                job_id,
                "--log",
                str(out / "receiver.log"),
            ],
            "receiver",
        )

        def healthy():
            try:
                with urllib.request.urlopen("http://127.0.0.1:18089/health", timeout=1) as r:
                    return json.load(r)["ready"]
            except OSError:
                return False

        wait_for(healthy, 20, "receiver readiness")
        args = [sys.executable, "-m", "lab4.coordinator", "--job-id", job_id]
        a = run.spawn(
            args + ["--identity", "A", "--log", str(out / "coordinator-A.log")],
            "coordinator-A",
        )
        lead = wait_for(
            lambda: next(
                (e for e in rows(out / "coordinator-A.log") if e["event"] == "became_leader"),
                None,
            ),
            15,
            "A leadership",
        )
        b = run.spawn(
            args + ["--identity", "B", "--log", str(out / "coordinator-B.log")],
            "coordinator-B",
        )
        wait_for(
            lambda: any(e["event"] == "candidate_created" for e in rows(out / "coordinator-B.log")),
            15,
            "B candidate",
        )
        wait_for(
            lambda: next(
                (
                    e
                    for e in rows(out / "coordinator-A.log")
                    if e["event"] == "checkpoint_saved" and e["next_chunk"] >= 10
                ),
                None,
            ),
            40,
            "mid-calculation checkpoint",
        )
        before = time.monotonic()
        os.killpg(a.pid, signal.SIGSTOP)
        paused = time.monotonic()
        snapshot, stat = zk.get(root + "/checkpoint")
        snapshot = decode(snapshot)
        control = {
            "signal": "SIGSTOP",
            "pid": a.pid,
            "pause_monotonic": paused,
            "pause_call_started_monotonic": before,
            "checkpoint_next_chunk": snapshot["next_chunk"],
            "checkpoint_version": stat.version,
            "session_timeout_ms": lead["session_timeout_ms"],
        }
        (out / "pause.json").write_text(json.dumps(control, indent=2))
        print(
            name + ": A paused after " + str(snapshot["next_chunk"]) + " chunks",
            flush=True,
        )
        new_lead = wait_for(
            lambda: next(
                (e for e in rows(out / "coordinator-B.log") if e["event"] == "became_leader"),
                None,
            ),
            40,
            "backup leadership",
        )
        if lead["session_timeout_ms"] != 10000 or new_lead["session_timeout_ms"] != 10000:
            raise RuntimeError("Both ZooKeeper sessions must negotiate 10 seconds")
        wait_for(lambda: b.poll() is not None, 90, "backup completion")
        if b.returncode:
            raise RuntimeError("Backup failed; inspect " + str(out / "coordinator-B.stdout.log"))
        # Keep the former leader frozen until backup publication has completed (at least 40s).
        remaining = 40 - (time.monotonic() - paused)
        if remaining > 0:
            time.sleep(remaining)
        pointer_before, ps = zk.get(root + "/pointer")
        pointer_before = decode(pointer_before)
        if pointer_before.get("coordinator") != "B" or ps.version != 1:
            raise RuntimeError("Backup did not publish the first result before SIGCONT")
        resumed = time.monotonic()
        os.killpg(a.pid, signal.SIGCONT)
        wait_for(lambda: a.poll() is not None, 100, "resumed leader completion")
        if a.returncode:
            raise RuntimeError(
                "Old leader failed before publication; inspect "
                + str(out / "coordinator-A.stdout.log")
            )
        pointer, ps = zk.get(root + "/pointer")
        pointer = decode(pointer)
        events = rows(out / "receiver.log")
        accepted = [r for r in events if r["event"] == "publication_accepted"]
        rejected = [r for r in events if r["event"] == "publication_rejected"]
        publications = zk.get_children(root + "/publications")
        verify_publications(fencing, accepted, rejected, pointer, ps.version, publications)
        loaded = next(
            r for r in rows(out / "coordinator-B.log") if r["event"] == "checkpoint_loaded"
        )
        if loaded["next_chunk"] < 10 or loaded["next_chunk"] != snapshot["next_chunk"]:
            raise RuntimeError("Backup did not resume at the paused checkpoint")
        ready = [
            r
            for coord in ["A", "B"]
            for r in rows(out / f"coordinator-{coord}.log")
            if r["event"] == "result_ready"
        ]
        if (
            len(ready) != 2
            or {r["coordinator"] for r in ready} != {"A", "B"}
            or any(r["chunks"] != 230 or r["source_rows"] != 229388 for r in ready)
        ):
            raise RuntimeError("Both coordinators must finish all 230 chunks and 229388 rows")
        with duckdb.connect(config={"threads": 1, "memory_limit": "1GB"}) as connection:
            configure_s3(connection, get_s3_settings())
            comparisons = [compare_pairs(connection, r["pairs_path"], baseline) for r in ready]
        summary = {
            "job_id": job_id,
            "fencing": fencing,
            "passed": True,
            "session_timeout_ms": lead["session_timeout_ms"],
            "pause_checkpoint": snapshot["next_chunk"],
            "restored_checkpoint": loaded["next_chunk"],
            "leader_change_seconds": round(new_lead["monotonic"] - paused, 3),
            "pause_seconds": round(resumed - paused, 3),
            "publications": len(accepted),
            "rejections": len(rejected),
            "pointer_version": ps.version,
            "pointer": pointer,
            "accepted": accepted,
            "rejected": rejected,
            "comparisons": comparisons,
        }
        (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2))
        print(
            json.dumps(
                {
                    k: summary[k]
                    for k in [
                        "fencing",
                        "leader_change_seconds",
                        "pause_seconds",
                        "publications",
                        "rejections",
                        "pointer_version",
                        "restored_checkpoint",
                    ]
                }
            ),
            flush=True,
        )
        return summary
    finally:
        run.stop()
        zk.stop()
        zk.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--skip-infrastructure", action="store_true")
    p.add_argument("--baseline-run-id", default="alias-mr-20261030T180112Z")
    a = p.parse_args()
    env = os.environ.copy()
    file = ROOT / ".env"
    if file.exists():
        for line in file.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                if key.startswith(("S3_", "RUSTFS_")):
                    env.setdefault(key, value.strip().strip("\"'"))
    for key in ("ACCESS_KEY", "SECRET_KEY"):
        value = env.get(f"S3_{key}") or env.get(f"RUSTFS_{key}")
        if not value:
            p.error(f"Set S3_{key} or RUSTFS_{key} in .env or the environment")
        env[f"S3_{key}"] = value
    env.update(
        S3_ENDPOINT=env.get("S3_ENDPOINT") or "http://127.0.0.1:9000",
        CELERY_BROKER_URL="redis://127.0.0.1:16381/0",
        CELERY_RESULT_BACKEND="redis://127.0.0.1:16381/1",
        CELERY_VISIBILITY_TIMEOUT="120",
        ZK_HOSTS=HOSTS,
        POLARS_MAX_THREADS="1",
    )
    os.environ.update(env)
    stamp = "zk-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out = ROOT / "lab4/logs" / stamp
    out.mkdir(parents=True)
    (out.parent / "latest-run.txt").write_text(stamp)
    if not a.skip_infrastructure:
        subprocess.run(
            [
                sys.executable,
                "-m",
                "lab4.probe_ensemble",
                "--out",
                str(out / "infrastructure"),
            ],
            cwd=ROOT,
            env=env,
            check=True,
        )
    run = Run(out, env)
    try:
        redis = run.spawn(
            [
                "redis-server",
                "--bind",
                "127.0.0.1",
                "--port",
                "16381",
                "--save",
                "",
                "--appendonly",
                "no",
            ],
            "redis",
        )
        time.sleep(1)
        if redis.poll() is not None:
            raise RuntimeError("Dedicated Redis failed to start")
        for n in [1, 2]:
            run.spawn(
                [
                    sys.executable,
                    "-m",
                    "celery",
                    "-A",
                    "app.celery_app:celery_app",
                    "worker",
                    "--queues=map",
                    "--pool=solo",
                    "--concurrency=1",
                    "--prefetch-multiplier=1",
                    f"--hostname=lab4-mapper-{n}@%h",
                    "--loglevel=INFO",
                ],
                f"mapper-{n}",
            )
        time.sleep(6)
        if any(p.poll() is not None for p in run.procs):
            raise RuntimeError("Celery worker failed")
        s = get_s3_settings()
        baseline = (
            f"s3://{s.s3_bucket}/{s.s3_output_prefix.strip('/')}/{a.baseline_run_id}/pairs.csv"
        )
        scenarios = [
            scenario(out, False, env, baseline),
            scenario(out, True, env, baseline),
        ]
        (out / "summary.json").write_text(
            json.dumps(
                {"passed": True, "baseline": baseline, "scenarios": scenarios},
                ensure_ascii=False,
                indent=2,
            )
        )
        print("ALL SCENARIOS PASSED: " + str(out.relative_to(ROOT)), flush=True)
    finally:
        run.stop()


if __name__ == "__main__":
    main()
