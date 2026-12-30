"""Run CPU, priority and quota experiments against the lab cluster."""

import argparse
import time
from pathlib import Path

if __package__:
    from .kube import KUBECONFIG, ROOT, Kubectl, now, require, run_directory, save
else:
    from kube import KUBECONFIG, ROOT, Kubectl, now, require, run_directory, save

MANIFESTS = ROOT / "manifests/scheduling"
SCHED = "lab5-scheduling"
QUOTA = "lab5-quota"


class Experiment(Kubectl):
    def apply(self, name):
        self.run("apply", "-f", MANIFESTS / f"{name}.yaml")

    def snapshot(self, filename, *args):
        (self.evidence / filename).write_text(self.run(*args).stdout)

    def ready(self, name, namespace=SCHED):
        self.run("-n", namespace, "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=90s")

    def wait_for(self, name, reason, message=""):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            pod = self.json("-n", SCHED, "get", "pod", name)
            status = pod["status"]
            if any(
                c.get("reason") == reason and message in c.get("message", "") for c in status.get("conditions", [])
            ):
                return pod
            if reason == "PreemptionByScheduler" and status.get("reason") == "Preempted":
                return pod
            time.sleep(1)
        raise TimeoutError(f"{name}: expected {reason}")

    def clean_pods(self, namespace):
        self.run(
            "-n",
            namespace,
            "delete",
            "pods",
            "-l",
            "lab5-experiment=scheduling",
            "--ignore-not-found",
            "--wait=true",
            "--timeout=90s",
        )

    def cpu_wait(self):
        self.apply("cpu-blocker")
        self.ready("cpu-blocker")
        self.apply("cpu-waiter")
        pending = self.wait_for("cpu-waiter", "Unschedulable", "Insufficient cpu")
        save(self.evidence / "cpu-pending.json", pending)
        self.snapshot("cpu-pending-describe.txt", "-n", SCHED, "describe", "pod", "cpu-waiter")
        self.run("-n", SCHED, "delete", "pod", "cpu-blocker", "--wait=true", "--timeout=90s")
        self.ready("cpu-waiter")
        running = self.json("-n", SCHED, "get", "pod", "cpu-waiter")
        save(self.evidence / "cpu-running.json", running)
        require(pending["metadata"]["uid"] == running["metadata"]["uid"], "Waiting Pod was replaced")
        return {
            "pending_reason": "Insufficient cpu",
            "same_pod_uid": True,
            "scheduled_node": running["spec"]["nodeName"],
        }

    def preemption(self):
        self.apply("lab5-scheduling-low")
        self.apply("lab5-scheduling-high")
        self.apply("priority-low")
        self.ready("priority-low")
        self.apply("priority-high")
        low = self.wait_for("priority-low", "PreemptionByScheduler")
        self.ready("priority-high")
        high = self.json("-n", SCHED, "get", "pod", "priority-high")
        save(self.evidence / "preemption-high.json", high)
        self.snapshot("preemption-low-describe.txt", "-n", SCHED, "describe", "pod", "priority-low")
        self.snapshot("preemption-events.json", "-n", SCHED, "get", "events", "-o", "json")
        return {
            "low_priority": low["spec"]["priority"],
            "high_priority": high["spec"]["priority"],
            "low_status": low["status"],
            "high_ready": True,
        }

    def quota(self):
        self.apply("quota")
        self.apply("quota-allowed")
        self.ready("quota-allowed", QUOTA)
        result = self.run("create", "-f", MANIFESTS / "quota-rejected.yaml", check=False)
        (self.evidence / "quota-rejection.txt").write_text(result.stderr)
        require(
            result.returncode and all(s in result.stderr for s in ("Forbidden", "exceeded quota", "requests.cpu")),
            f"Expected a CPU quota rejection, got {result.stderr!r}",
        )
        self.snapshot("quota-used.txt", "-n", QUOTA, "describe", "resourcequota", "lab5-quota")
        return {"rejected_exit_code": result.returncode, "reason": result.stderr.strip()}

    def experiments(self):
        summary = {"started_at": now(), "complete": False}
        try:
            for name in (SCHED, QUOTA):
                self.apply(f"{name}-namespace")
                self.clean_pods(name)
            summary["cpu_waiting"] = self.cpu_wait()
            self.clean_pods(SCHED)
            summary["priority_preemption"] = self.preemption()
            self.clean_pods(SCHED)
            summary["quota"] = self.quota()
            summary["complete"] = True
        finally:
            summary["finished_at"] = now()
            save(self.evidence / "summary.json", summary)
            for name in (SCHED, QUOTA):
                self.clean_pods(name)
            self.run("delete", "priorityclass", "-l", "lab5-experiment=scheduling", "--ignore-not-found")
        print(f"Scheduling tests passed: {self.evidence}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubeconfig", type=Path, default=KUBECONFIG)
    parser.add_argument("--evidence", type=Path, default=run_directory("scheduling"))
    args = parser.parse_args()
    Experiment(args.kubeconfig, args.evidence).experiments()


if __name__ == "__main__":
    main()
