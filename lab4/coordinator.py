"""Checkpointed coordinator. Stale in-flight work is fenced by the receiver."""

import argparse
import csv
import hashlib
import json
import os
import time
import urllib.error
import urllib.request
from collections import Counter
from dataclasses import asdict
from tempfile import NamedTemporaryFile

import polars as pl
from kazoo.client import KazooClient
from kazoo.exceptions import (
    BadVersionError,
    ConnectionLoss,
    NoNodeError,
    SessionExpiredError,
)

from app.intermediate import IntermediateStore
from app.reader import Reader
from app.settings import get_s3_settings
from app.skills import aliases_sha256
from app.storage import storage_options
from app.tasks import map_vacancies
from lab4.journal import Journal
from lab4.state import JobAlreadyCompleted, JobState


def publish_pairs(settings, store, refs, job_id, epoch):
    # Reuse the prior lab's mapper output. Reduce only pairs required in this lab.
    pairs = Counter()
    for ref in refs:
        if ref["path"] != store.path(job_id, ref["chunk_id"]):
            raise ValueError("Foreign chunk reference")
        for skills, count in store.read(ref["path"]):
            if len(skills) == 2:
                pairs[skills] += count
    with NamedTemporaryFile(mode="w+", encoding="utf-8", newline="", suffix=".csv") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["skill_1", "skill_2", "count"])
        for skills, count in sorted(pairs.items()):
            writer.writerow([*skills, count])
        f.flush()
        with open(f.name, "rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        prefix = settings.s3_output_prefix.strip("/")
        path = f"s3://{settings.s3_bucket}/{prefix}/{job_id}/epoch-{epoch}/pairs.csv"
        pl.scan_csv(
            f.name,
            schema={"skill_1": pl.String, "skill_2": pl.String, "count": pl.Int64},
        ).sink_csv(path, storage_options=storage_options(settings))
    return path, digest, len(pairs), sum(pairs.values())


def calculate(state, lease, identity, journal, receiver):
    settings = get_s3_settings()
    store = IntermediateStore(settings)
    checkpoint, cp_version = state.checkpoint()
    next_chunk = checkpoint["next_chunk"]
    mapped = list(checkpoint["mapped"])
    rows = checkpoint["rows"]
    stale = False
    signature = {
        "source": f"s3://{settings.s3_bucket}/{settings.s3_input_key}",
        "chunk_size": 1000,
        "aliases_sha256": aliases_sha256(),
    }
    if checkpoint.get("signature", signature) != signature:
        raise ValueError("Checkpoint input configuration changed")
    if len(mapped) != next_chunk or [r["chunk_id"] for r in mapped] != list(range(next_chunk)):
        raise ValueError("Checkpoint has missing/duplicate chunks")
    journal.write(
        "checkpoint_loaded",
        epoch=lease.epoch,
        next_chunk=next_chunk,
        completed=len(mapped),
        rows=rows,
        checkpoint_version=cp_version,
    )
    pending = []

    def collect():
        nonlocal cp_version, rows, stale
        for chunk, task in pending:
            ref = task.get(timeout=300)
            if ref["chunk_id"] != chunk.chunk_id:
                raise ValueError("Unexpected chunk result")
            mapped.append(ref)
            rows += len(chunk.vacancies)
            task.forget()
        cp = {
            "next_chunk": mapped[-1]["chunk_id"] + 1,
            "rows": rows,
            "mapped": mapped,
            "signature": signature,
            "epoch": lease.epoch,
            "coordinator": identity,
        }
        if not stale:
            try:
                cp_version = state.save_checkpoint(cp, lease, cp_version)
                journal.write(
                    "checkpoint_saved",
                    epoch=lease.epoch,
                    next_chunk=cp["next_chunk"],
                    checkpoint_version=cp_version,
                )
            except (BadVersionError, ConnectionLoss, SessionExpiredError) as error:
                stale = True
                journal.write(
                    "stale_checkpoint_rejected",
                    epoch=lease.epoch,
                    error=type(error).__name__,
                )
        pending.clear()

    # Reading the CSV again is allowed: completed chunks are not mapped again.
    iterator = Reader(settings).read_chunks(1000)
    try:
        for chunk in iterator:
            if chunk.chunk_id < next_chunk:
                continue
            pending.append(
                (
                    chunk,
                    map_vacancies.delay(asdict(chunk), state.root.rsplit("/", 1)[1]),
                )
            )
            if len(pending) == 2:
                collect()
        if pending:
            collect()
    finally:
        close = getattr(iterator, "close", None)
        if close:
            close()
    if len({r["chunk_id"] for r in mapped}) != len(mapped):
        raise ValueError("Duplicate mapped chunks")
    path, digest, count, total = publish_pairs(
        settings, store, mapped, state.root.rsplit("/", 1)[1], lease.epoch
    )
    payload = {
        "job_id": state.root.rsplit("/", 1)[1],
        "coordinator": identity,
        "epoch": lease.epoch,
        "epoch_version": lease.version,
        "pointer_version": lease.pointer_version,
        "pairs_path": path,
        "sha256": digest,
        "distinct_pairs": count,
        "frequency_sum": total,
        "chunks": len(mapped),
        "source_rows": rows,
    }
    journal.write("result_ready", **payload)
    request = urllib.request.Request(
        receiver + "/publish",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            accepted = json.load(response)
    except urllib.error.HTTPError as e:
        error = json.load(e)
        if e.code != 409 or error.get("error") != "BadVersionError":
            raise
        journal.write(
            "publication_rejected",
            epoch=lease.epoch,
            error="BadVersionError",
            message="BadVersionError: устаревшая запись отклонена",
        )
        return
    journal.write(
        "publication_accepted",
        epoch=lease.epoch,
        message="записал результат",
        **accepted,
    )


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--job-id", required=True)
    p.add_argument("--identity", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--receiver", default="http://127.0.0.1:18089")
    a = p.parse_args()
    journal = Journal(a.log, a.identity)
    zk = KazooClient(
        hosts=os.getenv("ZK_HOSTS", "127.0.0.1:12181,127.0.0.1:12182,127.0.0.1:12183"),
        timeout=10,
    )
    zk.add_listener(lambda s: journal.write("session_state", state=s))
    zk.start(timeout=20)
    state = JobState(zk, a.job_id)
    state.initialize()
    candidate = state.enter_election(a.identity)
    journal.write("candidate_created", candidate=candidate, session_timeout_ms=zk._session_timeout)
    try:
        while not state.is_first(candidate):
            _, pointer = zk.get(state.root + "/pointer")
            if pointer.version > 0:
                raise JobAlreadyCompleted("Result already published")
            time.sleep(0.1)
        lease = state.claim(candidate)
        journal.write(
            "became_leader",
            epoch=lease.epoch,
            epoch_version=lease.version,
            pointer_version=lease.pointer_version,
            session_timeout_ms=zk._session_timeout,
        )
        calculate(state, lease, a.identity, journal, a.receiver)
    except JobAlreadyCompleted:
        journal.write("job_already_completed")
    except Exception as e:
        journal.write("coordinator_error", error=type(e).__name__, message=str(e))
        raise
    finally:
        try:
            zk.delete(candidate)
        except NoNodeError:
            pass
        zk.stop()
        zk.close()


if __name__ == "__main__":
    main()
