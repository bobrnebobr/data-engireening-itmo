import json
import tempfile
import unittest
from pathlib import Path
from subprocess import CompletedProcess
from types import SimpleNamespace
from unittest.mock import patch

from infra.lab5.compute import Compute, memory_limit, render_job, verify_maps
from infra.lab5.kube import ROOT, Kubectl


class ExperimentTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.args = SimpleNamespace(
            kubeconfig=Path("test"),
            evidence=Path(self.temp.name) / "run",
            baseline=ROOT / "baseline.json",
            run_prefix="check",
            image="example:v1",
            timeout=600,
        )
        self.compute = Compute(self.args)
        self.recorded = json.loads((ROOT / "logs/compute/summary.json").read_text())

    def test_limit_rounding_and_invalid_peak(self):
        self.assertEqual(memory_limit(134221824, 512), 176)
        self.assertEqual(memory_limit(64 * 1024**2, 512), 96)
        for peak in (None, 0, 512 * 1024**2):
            with self.assertRaises(RuntimeError):
                memory_limit(peak, 512)

    def test_job_resources_and_indexed_map(self):
        source = self.compute.base["source"]
        single = render_job("oom", "single", "check-oom", 32, self.args, source)
        self.assertEqual(single.count("memory: 32Mi"), 2)
        self.assertNotIn("completionMode", single)
        mapped = render_job("map", "map", "check-parallel", 176, self.args, source)
        self.assertIn("completionMode: Indexed", mapped)
        self.assertIn("parallelism: 2", mapped)
        self.assertIn("memory: 176Mi", mapped)
        self.assertNotIn("${", mapped)

    def test_incorrect_top_ten_fails(self):
        event = next(e for e in self.recorded["jobs"]["tuned"]["runner_events"] if e["event"] == "result")
        self.compute.validate_summary(event)
        with self.assertRaisesRegex(RuntimeError, "Top ten"):
            self.compute.validate_summary({**event, "top10_pairs": []})

    def test_parallelism_requires_two_workers_and_every_part(self):
        mapped = self.recorded["jobs"]["map"]
        rows = self.recorded["source"]["rows"]
        verify_maps(mapped, rows)
        with self.assertRaises(RuntimeError):
            verify_maps({**mapped, "intervals": mapped["intervals"][:-1]}, rows)
        for interval in mapped["intervals"]:
            interval["node"] = "worker1"
        with self.assertRaisesRegex(RuntimeError, "overlap"):
            verify_maps(mapped, rows)

    def test_private_command_keeps_secrets_out_of_logs(self):
        response = CompletedProcess([], 0, stdout="sensitive", stderr="sensitive")
        with patch("subprocess.run", return_value=response):
            self.compute.run("apply", "-f", "-", private=True, stdin="sensitive")
        self.assertNotIn("sensitive", self.compute.transcript.read_text())
        with self.assertRaises(FileExistsError):
            Kubectl(self.args.kubeconfig, self.args.evidence)
