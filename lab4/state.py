import json
from dataclasses import dataclass

from kazoo.client import KazooClient
from kazoo.exceptions import BadVersionError, NodeExistsError

from app.storage import validate_run_id


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True).encode()


def decode(raw):
    return json.loads(raw)


def check_transaction(results):
    # Failed multi() returns one error per operation; prefer the actual cause.
    for result in results:
        if isinstance(result, BadVersionError):
            raise result
    for result in results:
        if isinstance(result, Exception):
            raise result
    return results


class JobAlreadyCompleted(RuntimeError):
    pass


@dataclass(frozen=True)
class Lease:
    epoch: int
    version: int
    pointer_version: int
    candidate: str


class JobState:
    def __init__(self, zk: KazooClient, job_id: str):
        validate_run_id(job_id)
        self.zk = zk
        self.root = f"/vacancy-lab4/jobs/{job_id}"

    def initialize(self):
        self.zk.ensure_path(self.root + "/election")
        self.zk.ensure_path(self.root + "/publications")
        for name, value in [
            ("epoch", {"epoch": 0}),
            ("pointer", {}),
            ("checkpoint", {"next_chunk": 0, "rows": 0, "mapped": []}),
        ]:
            try:
                self.zk.create(self.root + "/" + name, encode(value))
            except NodeExistsError:
                pass

    def enter_election(self, identity):
        return self.zk.create(
            self.root + "/election/candidate-",
            encode({"coordinator": identity}),
            ephemeral=True,
            sequence=True,
        )

    def is_first(self, candidate):
        children = sorted(self.zk.get_children(self.root + "/election"))
        return bool(children) and candidate.rsplit("/", 1)[1] == children[0]

    def claim(self, candidate):
        if not self.is_first(candidate):
            raise RuntimeError("Not the first election candidate")
        raw, stat = self.zk.get(self.root + "/epoch")
        epoch = decode(raw)["epoch"] + 1
        _, pointer_stat = self.zk.get(self.root + "/pointer")
        if pointer_stat.version > 0:
            raise JobAlreadyCompleted("Result already published")
        tx = self.zk.transaction()
        tx.check(candidate, version=0)
        tx.check(self.root + "/pointer", version=pointer_stat.version)
        tx.set_data(self.root + "/epoch", encode({"epoch": epoch}), version=stat.version)
        results = tx.commit()
        check_transaction(results)
        return Lease(epoch, results[-1].version, pointer_stat.version, candidate)

    def checkpoint(self):
        raw, stat = self.zk.get(self.root + "/checkpoint")
        return decode(raw), stat.version

    def save_checkpoint(self, value, lease, expected_version):
        tx = self.zk.transaction()
        tx.check(self.root + "/epoch", version=lease.version)
        tx.set_data(self.root + "/checkpoint", encode(value), version=expected_version)
        results = tx.commit()
        check_transaction(results)
        return results[1].version
