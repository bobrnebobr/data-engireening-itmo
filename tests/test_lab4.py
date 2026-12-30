"""Protocol tests without a running ensemble; real failover is exercised separately."""

import unittest
from copy import deepcopy
from types import SimpleNamespace

from kazoo.client import KazooClient
from kazoo.exceptions import (
    BadVersionError,
    NodeExistsError,
    NoNodeError,
    RolledBackError,
)

from app.mapper import Mapper
from app.models import Chunk, Vacancy
from lab4.publisher import ResultReceiver
from lab4.run_tests import verify_publications
from lab4.state import JobAlreadyCompleted, JobState, check_transaction, decode


class AtomicTransaction:
    """Small atomic ZooKeeper model: a failed check cannot apply any writes."""

    def __init__(self, server):
        self.server = server
        self.operations = []

    def check(self, path, version):
        self.operations.append(("check", path, None, version))

    def set_data(self, path, value, version=-1):
        self.operations.append(("set", path, value, version))

    def create(self, path, value):
        self.operations.append(("create", path, value, -1))

    def commit(self):
        staged = deepcopy(self.server.nodes)
        results = []
        for index, (kind, path, value, version) in enumerate(self.operations):
            if kind == "create":
                error = NodeExistsError() if path in staged else None
            elif path not in staged:
                error = NoNodeError()
            elif version != -1 and staged[path][1] != version:
                error = BadVersionError()
            else:
                error = None
            if error:
                return [
                    RolledBackError() if i != index else error for i in range(len(self.operations))
                ]
            if kind == "create":
                staged[path] = (value, 0)
                results.append(path)
            elif kind == "set":
                staged[path] = (value, staged[path][1] + 1)
                results.append(SimpleNamespace(version=staged[path][1]))
            else:
                results.append(True)
        self.server.nodes = staged
        return results


class FakeZooKeeper:
    def __init__(self):
        self.nodes = {}
        self.sequence = 0
        self.ephemeral = set()

    def ensure_path(self, path):
        self.nodes.setdefault(path, (b"", 0))

    def create(self, path, value, ephemeral=False, sequence=False):
        if sequence:
            path += f"{self.sequence:010d}"
            self.sequence += 1
        if path in self.nodes:
            raise NodeExistsError()
        self.nodes[path] = (value, 0)
        if ephemeral:
            self.ephemeral.add(path)
        return path

    def get_children(self, parent):
        prefix = parent + "/"
        return [
            name[len(prefix) :]
            for name in self.nodes
            if name.startswith(prefix) and "/" not in name[len(prefix) :]
        ]

    def get(self, path):
        if path not in self.nodes:
            raise NoNodeError()
        value, version = self.nodes[path]
        return value, SimpleNamespace(version=version)

    def transaction(self):
        return AtomicTransaction(self)

    def expire(self, candidate):
        self.nodes.pop(candidate)
        self.ephemeral.remove(candidate)


class KazooApiContractTests(unittest.TestCase):
    def test_transaction_builder_matches_real_kazoo_nonfluent_api(self):
        # Building a real transaction does not connect to a server.
        client = KazooClient(hosts="127.0.0.1:1")
        try:
            for tx in [client.transaction(), FakeZooKeeper().transaction()]:
                with self.subTest(transaction=type(tx).__name__):
                    self.assertIsNone(tx.check("/epoch", version=0))
                    self.assertIsNone(tx.set_data("/pointer", b"{}", version=0))
                    self.assertIsNone(tx.create("/publication", b"{}"))
        finally:
            client.close()


class JobStateProtocolTests(unittest.TestCase):
    def setUp(self):
        self.zk = FakeZooKeeper()
        self.state = JobState(self.zk, "example-job")
        self.state.initialize()

    def test_ephemeral_sequential_election_and_next_epoch_after_expiration(self):
        first = self.state.enter_election("first")
        second = self.state.enter_election("second")
        self.assertIn(first, self.zk.ephemeral)
        self.assertIn(second, self.zk.ephemeral)
        self.assertTrue(self.state.is_first(first))
        self.assertFalse(self.state.is_first(second))
        lease_a = self.state.claim(first)
        self.assertEqual((lease_a.epoch, lease_a.version, lease_a.pointer_version), (1, 1, 0))
        with self.assertRaisesRegex(RuntimeError, "Not the first"):
            self.state.claim(second)
        self.zk.expire(first)
        lease_b = self.state.claim(second)
        self.assertEqual((lease_b.epoch, lease_b.version), (2, 2))

    def test_stale_lease_cannot_overwrite_new_leader_checkpoint(self):
        a = self.state.enter_election("A")
        b = self.state.enter_election("B")
        lease_a = self.state.claim(a)
        checkpoint = {
            "next_chunk": 10,
            "rows": 10000,
            "mapped": [{"chunk_id": 9, "path": "s3://bucket/chunk-9"}],
        }
        version = self.state.save_checkpoint(checkpoint, lease_a, 0)
        self.zk.expire(a)
        lease_b = self.state.claim(b)
        new_checkpoint = {"next_chunk": 11, "rows": 11000, "mapped": []}
        version = self.state.save_checkpoint(new_checkpoint, lease_b, version)
        # Even supplying the CURRENT checkpoint version cannot bypass an OLD epoch.
        with self.assertRaises(BadVersionError):
            self.state.save_checkpoint({"next_chunk": 99}, lease_a, version)
        self.assertEqual(self.state.checkpoint(), (new_checkpoint, version))

    def test_same_epoch_stale_checkpoint_version_is_rejected(self):
        candidate = self.state.enter_election("A")
        lease = self.state.claim(candidate)
        self.state.save_checkpoint({"next_chunk": 1}, lease, 0)
        with self.assertRaises(BadVersionError):
            self.state.save_checkpoint({"next_chunk": 2}, lease, 0)
        self.assertEqual(self.state.checkpoint(), ({"next_chunk": 1}, 1))

    def test_expired_candidate_cannot_claim_epoch_after_election_read(self):
        candidate = self.state.enter_election("A")
        original = self.state.is_first

        def expire_after_read(path):
            first = original(path)
            self.zk.expire(candidate)
            return first

        self.state.is_first = expire_after_read
        with self.assertRaises(NoNodeError):
            self.state.claim(candidate)
        raw, stat = self.zk.get(self.state.root + "/epoch")
        self.assertEqual((decode(raw)["epoch"], stat.version), (0, 0))

    def test_reinitialization_preserves_durable_progress(self):
        lease = self.state.claim(self.state.enter_election("A"))
        self.state.save_checkpoint({"next_chunk": 17, "mapped": []}, lease, 0)
        self.state.initialize()
        self.assertEqual(self.state.checkpoint(), ({"next_chunk": 17, "mapped": []}, 1))
        self.assertEqual(decode(self.zk.get(self.state.root + "/epoch")[0]), {"epoch": 1})

    def test_completed_job_cannot_acquire_another_epoch(self):
        a = self.state.enter_election("A")
        b = self.state.enter_election("B")
        lease_a = self.state.claim(a)
        payload = {
            "job_id": "example-job",
            "coordinator": "A",
            "epoch": lease_a.epoch,
            "epoch_version": lease_a.version,
            "pointer_version": lease_a.pointer_version,
            "pairs_path": "s3://bucket/result/epoch-1/pairs.csv",
            "sha256": "checksum",
        }
        ResultReceiver(self.state, MemoryJournal(), fencing=True).publish(payload)
        self.zk.expire(a)
        with self.assertRaises(JobAlreadyCompleted):
            self.state.claim(b)
        raw, stat = self.zk.get(self.state.root + "/epoch")
        self.assertEqual((decode(raw)["epoch"], stat.version), (1, 1))
        self.assertEqual(self.zk.get(self.state.root + "/pointer")[1].version, 1)

    def test_publication_between_pointer_read_and_claim_blocks_epoch_increment(self):
        a = self.state.enter_election("A")
        b = self.state.enter_election("B")
        lease_a = self.state.claim(a)
        self.zk.expire(a)
        receiver = ResultReceiver(self.state, MemoryJournal(), fencing=False)
        payload = {
            "job_id": "example-job",
            "coordinator": "A",
            "epoch": lease_a.epoch,
            "epoch_version": lease_a.version,
            "pointer_version": lease_a.pointer_version,
            "pairs_path": "s3://bucket/result/epoch-1/pairs.csv",
            "sha256": "checksum",
        }
        original_get = self.zk.get
        raced = False

        def publish_after_pointer_read(path):
            nonlocal raced
            value, stat = original_get(path)
            if path == self.state.root + "/pointer" and not raced:
                raced = True
                receiver.publish(payload)
            return value, stat

        self.zk.get = publish_after_pointer_read
        with self.assertRaises(BadVersionError):
            self.state.claim(b)
        self.assertTrue(raced)
        raw, stat = self.zk.get(self.state.root + "/epoch")
        self.assertEqual((decode(raw)["epoch"], stat.version), (1, 1))
        raw, stat = self.zk.get(self.state.root + "/pointer")
        self.assertEqual((decode(raw), stat.version), (payload, 1))
        self.assertEqual(len(self.zk.get_children(self.state.root + "/publications")), 1)

    def test_multi_error_surfaces_bad_version_instead_of_rollback(self):
        with self.assertRaises(BadVersionError):
            check_transaction([RolledBackError(), BadVersionError(), RolledBackError()])

    def test_invalid_job_id_cannot_escape_namespace(self):
        for name in ["", "..", "another/job", "another\\job"]:
            with self.subTest(name=name), self.assertRaises(ValueError):
                JobState(self.zk, name)


class PairCompatibilityTests(unittest.TestCase):
    def test_existing_mapper_canonicalizes_aliases_before_counting_pairs(self):
        chunk = Chunk(
            0,
            [
                Vacancy(
                    1,
                    "Системный аналитик",
                    ("Docker", " докер ", "PYTHON", "питон", " SQL "),
                ),
                Vacancy(2, "Analyst", ("python", "DOCKER", "docker")),
                Vacancy(3, "Backend developer", ("docker", "python", "sql")),
            ],
        )
        result = Mapper.map(chunk)
        pairs = {item.skills: item.count for item in result.pairs}
        self.assertEqual(
            pairs, {("docker", "python"): 2, ("docker", "sql"): 1, ("python", "sql"): 1}
        )
        self.assertEqual(result.singles, {"docker": 2, "python": 2, "sql": 1})
        self.assertEqual(
            [(row.skills, row.count) for row in result.triples],
            [(("docker", "python", "sql"), 1)],
        )


class MemoryJournal:
    def __init__(self):
        self.events = []

    def write(self, event, **fields):
        self.events.append({"event": event, **fields})


class ReceiverFencingTests(unittest.TestCase):
    def setUp(self):
        self.zk = FakeZooKeeper()
        self.state = JobState(self.zk, "receiver-job")
        self.state.initialize()
        a = self.state.enter_election("A")
        b = self.state.enter_election("B")
        self.lease_a = self.state.claim(a)
        self.zk.expire(a)
        self.lease_b = self.state.claim(b)
        self.journal = MemoryJournal()

    def payload(self, lease, identity):
        return {
            "job_id": "receiver-job",
            "coordinator": identity,
            "epoch": lease.epoch,
            "epoch_version": lease.version,
            "pointer_version": lease.pointer_version,
            "pairs_path": f"s3://bucket/results/job/epoch-{lease.epoch}/pairs.csv",
            "sha256": "test-checksum",
        }

    def publications(self):
        return self.zk.get_children(self.state.root + "/publications")

    def pointer(self):
        raw, stat = self.zk.get(self.state.root + "/pointer")
        return decode(raw), stat.version

    def test_unfenced_receiver_accepts_stale_writer_and_advances_pointer_to_two(self):
        receiver = ResultReceiver(self.state, self.journal, fencing=False)
        current = self.payload(self.lease_b, "B")
        stale = self.payload(self.lease_a, "A")
        self.assertEqual(receiver.publish(current)["pointer_version"], 1)
        self.assertEqual(receiver.publish(stale)["pointer_version"], 2)
        self.assertEqual(self.pointer(), (stale, 2))
        self.assertEqual(len(self.publications()), 2)
        self.assertEqual(
            [e["event"] for e in self.journal.events],
            ["publication_accepted", "publication_accepted"],
        )

    def test_stale_epoch_rejected_even_with_current_pointer_version(self):
        receiver = ResultReceiver(self.state, self.journal, fencing=True)
        current = self.payload(self.lease_b, "B")
        receiver.publish(current)
        stale = self.payload(self.lease_a, "A")
        stale["pointer_version"] = 1  # CAS alone would now succeed; epoch must fence it.
        with self.assertRaises(BadVersionError):
            receiver.publish(stale)
        self.assertEqual(self.pointer(), (current, 1))
        self.assertEqual(len(self.publications()), 1)
        self.assertEqual(self.journal.events[-1]["event"], "publication_rejected")
        self.assertEqual(self.journal.events[-1]["error"], "BadVersionError")

    def test_duplicate_publication_of_current_epoch_does_not_create_second_audit_record(
        self,
    ):
        receiver = ResultReceiver(self.state, self.journal, fencing=True)
        payload = self.payload(self.lease_b, "B")
        receiver.publish(payload)
        with self.assertRaises(BadVersionError):
            receiver.publish(payload)
        self.assertEqual(self.pointer(), (payload, 1))
        self.assertEqual(len(self.publications()), 1)

    def test_rejected_publication_does_not_create_audit_or_modify_pointer(self):
        receiver = ResultReceiver(self.state, self.journal, fencing=True)
        with self.assertRaises(BadVersionError):
            receiver.publish(self.payload(self.lease_a, "A"))
        self.assertEqual(self.pointer(), ({}, 0))
        self.assertEqual(self.publications(), [])

    def test_fenced_receiver_rejects_wildcard_and_inconsistent_versions(self):
        receiver = ResultReceiver(self.state, self.journal, fencing=True)
        for field, value in [
            ("epoch_version", -1),
            ("pointer_version", -1),
            ("epoch_version", 1),
            ("pointer_version", False),
        ]:
            payload = self.payload(self.lease_b, "B")
            payload[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                receiver.publish(payload)
        self.assertEqual(self.pointer(), ({}, 0))
        self.assertEqual(self.publications(), [])

    def test_publication_check_detects_inconsistent_results(self):
        receiver = ResultReceiver(self.state, self.journal, fencing=True)
        receiver.publish(self.payload(self.lease_b, "B"))
        with self.assertRaises(BadVersionError):
            receiver.publish(self.payload(self.lease_a, "A"))
        accepted, rejected = self.journal.events
        pointer, version = self.pointer()
        ids = self.publications()
        verify_publications(True, [accepted], [rejected], pointer, version, ids)
        with self.assertRaises(RuntimeError):
            verify_publications(True, [accepted], [], pointer, version, ids)
        with self.assertRaises(RuntimeError):
            verify_publications(True, [accepted], [rejected], pointer, version, ["unknown"])
        with self.assertRaises(RuntimeError):
            verify_publications(True, [accepted], [rejected], pointer, 2, ids)

    def test_wrong_job_and_non_epoch_output_are_rejected_before_transaction(self):
        receiver = ResultReceiver(self.state, self.journal, fencing=True)
        for field, value in [
            ("job_id", "different-job"),
            ("pairs_path", "s3://bucket/result.csv"),
        ]:
            payload = self.payload(self.lease_b, "B")
            payload[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                receiver.publish(payload)
        self.assertEqual(self.pointer(), ({}, 0))
        self.assertEqual(self.publications(), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
