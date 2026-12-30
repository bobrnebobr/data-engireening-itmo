"""Stream analyst skill pairs through Kubernetes Jobs, without a Celery broker.

The existing Mapper determines the analyst filter, skill aliases and combinations.
Only pairs are retained globally: lab 5 asks for the top ten pairs. Reader CSV
conversion, Reducer validation and Writer CSV layout follow lab 3. CSV partitions
contain the three columns used by that calculation and preserve record boundaries.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import resource
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path
from time import perf_counter

from app.mapper import Mapper
from app.models import AggregatedCounts, Chunk, Vacancy
from app.reducer import Reducer
from app.settings import S3Settings
from app.skills import aliases_sha256
from app.storage import validate_run_id
from app.writer import Writer
from infra.s3 import S3, sha_file

COLUMNS = ("vacancy_id", "name", "key_skills")
BLOCK = 64 * 1024
csv.field_size_limit(16 * 1024 * 1024)


def emit(event: str, **fields) -> None:
    print(json.dumps({"event": event, **fields}, ensure_ascii=False), flush=True)


def telemetry(started: float) -> dict:
    def cgroup(name):
        try:
            return int((Path("/sys/fs/cgroup") / name).read_text().strip())
        except OSError, ValueError:
            return None

    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "elapsed_seconds": round(perf_counter() - started, 6),
        "process_peak_rss_bytes": int(rss if sys.platform == "darwin" else rss * 1024),
        "cgroup_memory_peak_bytes": cgroup("memory.peak"),
        "cgroup_memory_current_bytes": cgroup("memory.current"),
        "cgroup_memory_limit_bytes": cgroup("memory.max"),
    }


class HashingReader(io.RawIOBase):
    """Hash the actual source bytes while TextIOWrapper parses logical CSV rows."""

    def __init__(self, source):
        self.source = source
        self.digest = hashlib.sha256()
        self.byte_count = 0

    def readable(self):
        return True

    def readinto(self, buffer):
        data = self.source.read(len(buffer))
        if data:
            self.digest.update(data)
            self.byte_count += len(data)
            buffer[: len(data)] = data
        return len(data)


def csv_rows(stream) -> csv.DictReader:
    reader = csv.DictReader(stream)
    if not reader.fieldnames or any(name not in reader.fieldnames for name in COLUMNS):
        raise ValueError(f"Input CSV must contain {COLUMNS}")
    return reader


def split_csv(stream, directory: Path, parts: int, block_rows: int = 1000) -> dict:
    """Assign blocks of complete CSV records to partitions in round-robin order."""
    if parts < 1 or block_rows < 1:
        raise ValueError("parts and block_rows must be positive")
    files = [directory / f"part-{index:05d}.csv" for index in range(parts)]
    handles = [path.open("w", encoding="utf-8", newline="") for path in files]
    writers = [csv.DictWriter(handle, fieldnames=COLUMNS, extrasaction="ignore") for handle in handles]
    counts = [0] * parts
    try:
        for writer in writers:
            writer.writeheader()
        for index, row in enumerate(csv_rows(stream)):
            partition = (index // block_rows) % parts
            writers[partition].writerow(row)
            counts[partition] += 1
    finally:
        for handle in handles:
            handle.close()
    return {
        "total_rows": sum(counts),
        "partitions": [
            {
                "index": index,
                "file": path.name,
                "rows": counts[index],
                "sha256": sha_file(path)[0],
                "bytes": path.stat().st_size,
            }
            for index, path in enumerate(files)
        ],
    }


def chunks_from_csv(stream, chunk_size: int, stats: dict) -> Iterator[Chunk]:
    if chunk_size < 1:
        raise ValueError("chunk_size must be positive")
    chunk_id, vacancies = 0, []
    for row in csv_rows(stream):
        skills = tuple(skill.strip() for skill in (row["key_skills"] or "").split(";") if skill.strip())
        vacancy = Vacancy(int(row["vacancy_id"]), row["name"] or "", skills)
        stats["vacancies_read"] = stats.get("vacancies_read", 0) + 1
        name = vacancy.name.casefold()
        stats["matched_vacancies"] = stats.get("matched_vacancies", 0) + int(
            "аналитик" in name or "analyst" in name
        )
        vacancies.append(vacancy)
        if len(vacancies) == chunk_size:
            stats["chunks"] = chunk_id + 1
            yield Chunk(chunk_id, vacancies)
            chunk_id, vacancies = chunk_id + 1, []
    if vacancies:
        stats["chunks"] = chunk_id + 1
        yield Chunk(chunk_id, vacancies)


def aggregate_pairs(chunks: Iterator[Chunk]) -> AggregatedCounts:
    """Merge full counts before selecting the global top ten."""
    return Reducer.reduce(((item.skills, item.count) for item in Mapper.map(chunk).pairs) for chunk in chunks)


def pair_rows(counts: AggregatedCounts):
    for skills in sorted(counts.pairs):
        yield skills, counts.pairs[skills]


def result_summary(counts: AggregatedCounts, stats: dict) -> dict:
    digest = hashlib.sha256()
    for skills, count in pair_rows(counts):
        digest.update(
            (json.dumps([list(skills), count], ensure_ascii=False, separators=(",", ":")) + "\n").encode()
        )
    return {
        **stats,
        "scope": "analyst skill pairs only",
        "skill_aliases_sha256": aliases_sha256(),
        "distinct_pairs": len(counts.pairs),
        "pair_occurrences": sum(counts.pairs.values()),
        "pair_counts_sha256": digest.hexdigest(),
        "top10_pairs": [
            {"skills": list(skills), "count": count}
            for skills, count in sorted(counts.pairs.items(), key=lambda item: (-item[1], item[0]))[:10]
        ],
    }


def client(settings: S3Settings) -> S3:
    return S3(
        str(settings.s3_endpoint).rstrip("/"),
        settings.s3_access_key,
        settings.s3_secret_key.get_secret_value(),
        settings.s3_region,
    )


def put_file(s3: S3, bucket: str, key: str, path: Path, content_type: str):
    digest, length = sha_file(path)
    with (
        path.open("rb") as stream,
        s3.request(
            "PUT",
            bucket,
            key,
            body=stream,
            payload_hash=digest,
            length=length,
            headers={"content-type": content_type},
        ) as response,
    ):
        response.read()


def put_json(s3: S3, bucket: str, key: str, value):
    data = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()
    with s3.request(
        "PUT",
        bucket,
        key,
        body=data,
        payload_hash=hashlib.sha256(data).hexdigest(),
        length=len(data),
        headers={"content-type": "application/json"},
    ) as response:
        response.read()


def get_json(s3: S3, bucket: str, key: str):
    with s3.request("GET", bucket, key) as response:
        return json.load(response)


def input_stream(s3, bucket, key):
    response = s3.request("GET", bucket, key)
    raw = HashingReader(response)
    return response, raw, io.TextIOWrapper(io.BufferedReader(raw, buffer_size=BLOCK), encoding="utf-8", newline="")


def prepare(settings: S3Settings, run_id: str, parts: int, chunk_size: int) -> dict:
    s3, started = client(settings), perf_counter()
    response, raw, stream = input_stream(s3, settings.s3_bucket, settings.s3_input_key)
    with response, stream, tempfile.TemporaryDirectory(prefix="lab5-inputs-") as temporary:
        directory = Path(temporary)
        manifest = split_csv(stream, directory, parts, chunk_size)
        manifest.update(
            {
                "run_id": run_id,
                "source_bucket": settings.s3_bucket,
                "source_key": settings.s3_input_key,
                "source_sha256": raw.digest.hexdigest(),
                "source_bytes": raw.byte_count,
                "skill_aliases_sha256": aliases_sha256(),
                "partition_method": f"logical CSV records in round-robin blocks of {chunk_size}",
                "projected_columns": list(COLUMNS),
            }
        )
        for part in manifest["partitions"]:
            part["key"] = f"lab5/{run_id}/inputs/{part['file']}"
            put_file(s3, settings.s3_bucket, part["key"], directory / part["file"], "text/csv")
            emit("partition_uploaded", **part)
        manifest["telemetry"] = telemetry(started)
        put_json(s3, settings.s3_bucket, f"lab5/{run_id}/inputs/manifest.json", manifest)
    emit("prepared", **manifest)
    return manifest


def compute_input(settings: S3Settings, input_key: str, chunk_size: int):
    s3 = client(settings)
    stats = {"vacancies_read": 0, "matched_vacancies": 0, "chunks": 0}
    response, raw, stream = input_stream(s3, settings.s3_bucket, input_key)
    with response, stream:
        counts = aggregate_pairs(chunks_from_csv(stream, chunk_size, stats))
    stats.update({"input_key": input_key, "input_sha256": raw.digest.hexdigest(), "input_bytes": raw.byte_count})
    return counts, stats


def publish(settings, run_id, counts, stats, started):
    # Writer's unchanged CSV schema/sorting; unused singles/triples are headers only.
    output_settings = settings.model_copy(update={"s3_output_prefix": "lab5/results"})
    paths = Writer(output_settings).write(counts, run_id)
    summary = {"run_id": run_id, **result_summary(counts, stats), "output": paths, "telemetry": telemetry(started)}
    put_json(client(settings), settings.s3_bucket, f"lab5/{run_id}/summary.json", summary)
    emit("result", **summary)
    return summary


def single(settings, run_id, chunk_size):
    started = perf_counter()
    counts, stats = compute_input(settings, settings.s3_input_key, chunk_size)
    return publish(settings, run_id, counts, stats, started)


def map_partition(settings, run_id, part_index, chunk_size):
    started, s3 = perf_counter(), client(settings)
    manifest = get_json(s3, settings.s3_bucket, f"lab5/{run_id}/inputs/manifest.json")
    if manifest["skill_aliases_sha256"] != aliases_sha256():
        raise ValueError("Prepared skill alias version differs")
    if not 0 <= part_index < len(manifest["partitions"]):
        raise ValueError("Partition index is outside the prepared manifest")
    part = manifest["partitions"][part_index]
    counts, stats = compute_input(settings, part["key"], chunk_size)
    if stats["input_sha256"] != part["sha256"] or stats["vacancies_read"] != part["rows"]:
        raise ValueError("Partition data does not match prepared manifest")
    key = f"lab5/{run_id}/partials/part-{part_index:05d}.jsonl"
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".jsonl") as file:
        for skills, count in pair_rows(counts):
            file.write(json.dumps({"skills": list(skills), "count": count}, ensure_ascii=False) + "\n")
        file.flush()
        put_file(s3, settings.s3_bucket, key, Path(file.name), "application/x-ndjson")
    summary = {
        "run_id": run_id,
        "part_index": part_index,
        "partial_key": key,
        **result_summary(counts, stats),
        "telemetry": telemetry(started),
    }
    put_json(s3, settings.s3_bucket, f"lab5/{run_id}/partials/part-{part_index:05d}.summary.json", summary)
    emit("mapped", **summary)
    return summary


def partial_rows(s3, bucket, key):
    with s3.request("GET", bucket, key) as response, io.TextIOWrapper(response, encoding="utf-8") as stream:
        for line in stream:
            item = json.loads(line)
            if len(item["skills"]) != 2:
                raise ValueError("Lab 5 partials must contain pairs")
            yield tuple(item["skills"]), item["count"]


def reduce_partitions(settings, run_id):
    started, s3 = perf_counter(), client(settings)
    manifest = get_json(s3, settings.s3_bucket, f"lab5/{run_id}/inputs/manifest.json")
    if manifest["skill_aliases_sha256"] != aliases_sha256():
        raise ValueError("Prepared skill alias version differs")
    summaries = [
        get_json(s3, settings.s3_bucket, f"lab5/{run_id}/partials/part-{index:05d}.summary.json")
        for index in range(len(manifest["partitions"]))
    ]
    for index, summary in enumerate(summaries):
        if (
            summary["run_id"] != run_id
            or summary["part_index"] != index
            or summary["skill_aliases_sha256"] != aliases_sha256()
            or summary["input_sha256"] != manifest["partitions"][index]["sha256"]
            or summary["vacancies_read"] != manifest["partitions"][index]["rows"]
            or summary["partial_key"] != f"lab5/{run_id}/partials/part-{index:05d}.jsonl"
        ):
            raise ValueError("Invalid mapper provenance")
    counts = Reducer.reduce(partial_rows(s3, settings.s3_bucket, summary["partial_key"]) for summary in summaries)
    stats = {
        "vacancies_read": sum(item["vacancies_read"] for item in summaries),
        "matched_vacancies": sum(item["matched_vacancies"] for item in summaries),
        "chunks": sum(item["chunks"] for item in summaries),
        "partitions": len(summaries),
        "input_key": manifest["source_key"],
        "input_sha256": manifest["source_sha256"],
        "input_bytes": manifest["source_bytes"],
    }
    if stats["vacancies_read"] != manifest["total_rows"]:
        raise ValueError("Reduced row count does not match original input")
    return publish(settings, run_id, counts, stats, started)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "single", "map", "reduce"))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--parts", type=int, default=4)
    parser.add_argument("--part-index", type=int, default=None)
    parser.add_argument("--chunk-size", type=int, default=1000)
    args = parser.parse_args()
    validate_run_id(args.run_id)
    settings = S3Settings()
    emit(
        "started",
        command=args.command,
        run_id=args.run_id,
        scope="analyst skill pairs only",
        hostname=os.environ.get("HOSTNAME"),
        skill_aliases_sha256=aliases_sha256(),
    )
    if args.command == "prepare":
        prepare(settings, args.run_id, args.parts, args.chunk_size)
    elif args.command == "single":
        single(settings, args.run_id, args.chunk_size)
    elif args.command == "map":
        index = args.part_index if args.part_index is not None else int(os.environ["JOB_COMPLETION_INDEX"])
        map_partition(settings, args.run_id, index, args.chunk_size)
    else:
        reduce_partitions(settings, args.run_id)


if __name__ == "__main__":
    main()
