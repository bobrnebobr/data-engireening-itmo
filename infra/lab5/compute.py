"""Run the memory and parallel Jobs, then compare their results with lab 3."""

import argparse
import base64
import csv
import hashlib
import heapq
import json
import math
import re
import time
from pathlib import Path
from string import Template

from infra.lab5.kube import KUBECONFIG, ROOT, Kubectl, now, require, run_directory, save
from infra.s3 import S3

NAMESPACE = "lab5-compute"
JOBS = ROOT / "manifests/jobs"
MIB = 1024 * 1024


def render_job(stage, command, run_id, memory, args, source, parts=None):
    template = JOBS / ("map.yaml" if command == "map" else "job.yaml")
    argv = [command, "--run-id", run_id]
    if parts:
        argv.extend(["--parts", str(parts)])
    return Template(template.read_text()).substitute(
        name=f"{args.run_prefix}-{stage}",
        prefix=json.dumps(args.run_prefix),
        timeout=args.timeout,
        image=json.dumps(args.image),
        args=json.dumps(argv),
        request=min(128, memory),
        limit=memory,
        bucket=json.dumps(source["bucket"]),
        key=json.dumps(source["key"], ensure_ascii=False),
    )


def memory_limit(peak, profile_limit):
    require(peak and 0 < peak < profile_limit * MIB, f"Invalid memory.peak: {peak}")
    return math.ceil(peak / MIB * 1.35 / 16) * 16


def verify_maps(mapped, rows):
    summaries = [item for item in mapped["runner_events"] if item["event"] == "mapped"]
    indices = sorted(item["part_index"] for item in summaries)
    require(indices == [0, 1, 2, 3], f"Invalid partition indices: {indices}")
    require(sum(item["vacancies_read"] for item in summaries) == rows, "Incomplete map input")
    intervals = mapped["intervals"]
    require(
        sorted(t["index"] for t in intervals) == ["0", "1", "2", "3"]
        and all(t["exit_code"] == 0 for t in intervals),
        "Missing or unsuccessful map Pods",
    )
    nodes = sorted({item["node"] for item in intervals})
    overlap = any(
        a["node"] != b["node"] and a["started_at"] < b["finished_at"] and b["started_at"] < a["finished_at"]
        for i, a in enumerate(intervals)
        for b in intervals[i + 1 :]
    )
    require(nodes == ["worker1", "worker2"] and overlap, "Maps did not overlap across two workers")
    return {
        "completion_indices": indices,
        "parallelism": 2,
        "nodes": nodes,
        "overlap_across_workers": overlap,
        "intervals": intervals,
    }


class Compute(Kubectl):
    def __init__(self, args):
        super().__init__(args.kubeconfig, args.evidence)
        self.args = args
        self.base = json.loads(args.baseline.read_text())
        self.jobs = {}

    def bootstrap(self):
        self.run("apply", "-f", JOBS / "namespace.yaml")
        secret = json.loads(
            self.run("-n", "data-lab", "get", "secret", "rustfs-credentials", "-o", "json", private=True).stdout
        )
        payload = {
            "apiVersion": "v1",
            "kind": "Secret",
            "type": "Opaque",
            "metadata": {"name": "rustfs-credentials", "namespace": NAMESPACE},
            "data": {key: secret["data"][key] for key in ("access-key", "secret-key")},
        }
        self.run("apply", "-f", "-", stdin=json.dumps(payload), private=True)
        self.s3 = S3(
            self.args.s3_endpoint,
            base64.b64decode(secret["data"]["access-key"]).decode(),
            base64.b64decode(secret["data"]["secret-key"]).decode(),
        )

    def launch(self, stage, command, run_id, memory, *, parts=None):
        path = self.evidence / "manifests" / f"{stage}.yaml"
        path.parent.mkdir(exist_ok=True)
        path.write_text(render_job(stage, command, run_id, memory, self.args, self.base["source"], parts))
        print(f"{stage}: {memory}Mi, run_id={run_id}", flush=True)
        # Reusing a completed Job would silently replay the old measurements.
        self.run("create", "-f", path)
        name = f"{self.args.run_prefix}-{stage}"
        deadline = time.monotonic() + self.args.timeout + 60
        while time.monotonic() < deadline:
            job = self.json("-n", NAMESPACE, "get", "job", name)
            conditions = job.get("status", {}).get("conditions", [])
            if any(c["type"] in {"Complete", "Failed"} and c["status"] == "True" for c in conditions):
                self.jobs[stage] = self.collect(name, stage, conditions)
                if stage != "oom":
                    require(
                        any(c["type"] == "Complete" and c["status"] == "True" for c in conditions),
                        f"Job {name} failed, see {self.evidence}",
                    )
                return self.jobs[stage]
            time.sleep(2)
        raise TimeoutError(f"Job {name} did not finish in time")

    def collect(self, name, stage, conditions):
        directory = self.evidence / stage
        directory.mkdir(exist_ok=True)
        pods = self.json("-n", NAMESPACE, "get", "pods", "-l", f"job-name={name}")
        events, intervals = [], []
        for pod in pods["items"]:
            pod_name = pod["metadata"]["name"]
            if stage == "oom":
                description = self.run("-n", NAMESPACE, "describe", "pod", pod_name).stdout
                (directory / "oom-describe.txt").write_text(description)
            logs = self.run("-n", NAMESPACE, "logs", pod_name, "--timestamps=true", check=stage != "oom")
            if logs.stdout:
                (directory / f"{pod_name}.log").write_text(logs.stdout)
            for line in logs.stdout.splitlines():
                try:
                    event = json.loads(line.partition(" ")[2])
                except ValueError:
                    continue
                if isinstance(event, dict) and "event" in event:
                    events.append(event)
            for status in pod.get("status", {}).get("containerStatuses", []):
                term = status["state"].get("terminated")
                if term and status["name"] == "analytics":
                    intervals.append(
                        {
                            "pod": pod_name,
                            "node": pod["spec"]["nodeName"],
                            "index": pod["metadata"]
                            .get("annotations", {})
                            .get("batch.kubernetes.io/job-completion-index"),
                            "started_at": term["startedAt"],
                            "finished_at": term["finishedAt"],
                            "reason": term["reason"],
                            "exit_code": term["exitCode"],
                        }
                    )
        return {"name": name, "runner_events": events, "intervals": intervals, "conditions": conditions}

    def one_event(self, result, event):
        values = [item for item in result["runner_events"] if item["event"] == event]
        require(len(values) == 1, f"Expected one {event} event in {result['name']}")
        return values[0]

    def validate_summary(self, summary):
        source, baseline = self.base["source"], self.base["baseline"]
        expected = {
            "vacancies_read": source["rows"],
            "matched_vacancies": source["matched_analyst_rows"],
            "input_sha256": source["sha256"],
            "input_bytes": source["bytes"],
            "skill_aliases_sha256": self.base["skill_aliases"]["sha256"],
            "distinct_pairs": baseline["distinct_pairs"],
            "pair_occurrences": baseline["frequency_sum"],
        }
        for key, value in expected.items():
            require(summary[key] == value, f"Lab 3 mismatch: {key}")
        top = [
            {"skill_1": pair["skills"][0], "skill_2": pair["skills"][1], "count": pair["count"]}
            for pair in summary["top10_pairs"]
        ]
        require(top == baseline["top10"], "Top ten differs from lab 3")
        return top

    def download_pairs(self, summary, name):
        path = self.evidence / f"{name}-pairs.csv"
        uri = summary["output"]["pairs"]
        bucket, key = uri.removeprefix("s3://").split("/", 1)
        digest = hashlib.sha256()
        with self.s3.request("GET", bucket, key) as response, path.open("wb") as stream:
            while data := response.read(64 * 1024):
                stream.write(data)
                digest.update(data)
        baseline = self.base["baseline"]
        require(digest.hexdigest() == baseline["sha256"], "Full pairs.csv SHA differs from lab 3")
        with path.open(encoding="utf-8", newline="") as stream:
            rows = csv.DictReader(stream)
            top = heapq.nsmallest(10, rows, key=lambda row: (-int(row["count"]), row["skill_1"], row["skill_2"]))
        top = [{**row, "count": int(row["count"])} for row in top]
        require(top == baseline["top10"], "CSV top ten differs from lab 3")
        return {"file": path.name, "sha256": digest.hexdigest(), "bytes": path.stat().st_size, "top10": top}

    def experiments(self):
        prefix = self.args.run_prefix
        limit = self.args.profile_memory
        source = self.base["source"]
        overall = {
            "started_at": now(),
            "image": self.args.image,
            "namespace": NAMESPACE,
            "run_prefix": prefix,
            "source": source,
            "complete": False,
        }
        try:
            self.bootstrap()
            oom = self.launch("oom", "single", f"{prefix}-oom", 32)
            require(
                any(t["reason"] == "OOMKilled" and t["exit_code"] == 137 for t in oom["intervals"]),
                "Expected actual OOMKilled/137",
            )
            overall["oom"] = {"limit_mib": 32, "reason": "OOMKilled", "exit_code": 137}
            profile = self.one_event(self.launch("profile", "single", f"{prefix}-profile", limit), "result")
            self.validate_summary(profile)
            peak = profile["telemetry"]["cgroup_memory_peak_bytes"]
            tuned = memory_limit(peak, limit)
            overall["memory_tuning"] = {
                "profile_limit_mib": limit,
                "profile_peak_bytes": peak,
                "headroom_factor": 1.35,
                "rounding_mib": 16,
                "selected_limit_mib": tuned,
            }
            save(self.evidence / "memory-tuning.json", overall["memory_tuning"])
            single = self.one_event(self.launch("tuned", "single", f"{prefix}-tuned", tuned), "result")
            self.validate_summary(single)
            overall["single_csv"] = self.download_pairs(single, "single")

            pipeline = f"{prefix}-parallel"
            prepared = self.one_event(self.launch("prepare", "prepare", pipeline, limit, parts=4), "prepared")
            require(
                prepared["total_rows"] == source["rows"] and prepared["source_sha256"] == source["sha256"],
                "Source differs from lab 3",
            )
            require(len(prepared["partitions"]) == 4, "Expected four partitions")
            mapped = self.launch("map", "map", pipeline, tuned)
            overall["map_parallelism"] = verify_maps(mapped, source["rows"])
            parallel = self.one_event(self.launch("reduce", "reduce", pipeline, limit), "result")
            top = self.validate_summary(parallel)
            require(
                profile["pair_counts_sha256"] == single["pair_counts_sha256"] == parallel["pair_counts_sha256"],
                "Pair counts differ between runs",
            )
            overall["parallel_csv"] = self.download_pairs(parallel, "parallel")
            overall["comparison"] = {
                "lab3_top10_match": True,
                "full_csv_sha256_match": True,
                "full_pair_counts_single_parallel_match": True,
                "top10": top,
                "pair_counts_sha256": parallel["pair_counts_sha256"],
            }
            save(self.evidence / "top10.json", top)
            overall["complete"] = True
            print(f"All comparisons passed: {self.evidence}")
        finally:
            overall.update({"finished_at": now(), "jobs": self.jobs})
            save(self.evidence / "summary.json", overall)


def main():
    directory = run_directory("compute")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubeconfig", type=Path, default=KUBECONFIG)
    parser.add_argument("--baseline", type=Path, default=ROOT / "baseline.json")
    parser.add_argument("--evidence", type=Path, default=directory)
    parser.add_argument("--run-prefix", default="lab5-" + directory.name.lower())
    parser.add_argument("--image", default="lab5-analytics:v2")
    parser.add_argument("--s3-endpoint", default="http://127.0.0.1:19000")
    parser.add_argument(
        "--profile-memory", type=int, default=512, help="MiB for profile, prepare and reducer Jobs"
    )
    parser.add_argument("--timeout", type=int, default=600, help="Per-Job active deadline seconds")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", args.run_prefix):
        parser.error("--run-prefix must use at most 40 lowercase letters/digits/hyphens")
    if args.profile_memory < 128 or args.timeout < 30:
        parser.error("profile memory must be >=128Mi and timeout >=30s")
    Compute(args).experiments()


if __name__ == "__main__":
    main()
