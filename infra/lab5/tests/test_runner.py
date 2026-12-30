import csv
import io
import tempfile
import unittest
from pathlib import Path

from app.reducer import Reducer
from infra.lab5.runner import (
    aggregate_pairs,
    chunks_from_csv,
    result_summary,
    split_csv,
)


class BatchRunnerTests(unittest.TestCase):
    def source(self):
        stream = io.StringIO(newline="")
        writer = csv.writer(stream)
        writer.writerow(["vacancy_id", "name", "key_skills", "description"])
        writer.writerows(
            [
                [1, 'Системный аналитик\n"данные"', "Python; SQL; пайтон", "long\ntext"],
                [2, "Data Analyst", "Docker; DOCKER; докер; SQL", "quoted, value"],
                [3, "Developer", "SQL; Java", "skip"],
                [4, "Аналитик", "SQL; Python", ""],
                [5, "ANALYST", "Python; Docker", ""],
                [6, "Аналитик", "SQL; Docker", ""],
            ]
        )
        stream.seek(0)
        return stream

    def test_partitioned_aggregation_equals_whole_csv_with_quoted_newlines(self):
        original_stats = {}
        expected = aggregate_pairs(chunks_from_csv(self.source(), 2, original_stats))
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            manifest = split_csv(self.source(), directory, 4, block_rows=2)
            partials, ids = [], []
            for part in manifest["partitions"]:
                path = directory / part["file"]
                with path.open(newline="", encoding="utf-8") as stream:
                    rows = list(csv.DictReader(stream))
                ids.extend(int(row["vacancy_id"]) for row in rows)
                self.assertEqual(len(rows), part["rows"])
                with path.open(newline="", encoding="utf-8") as stream:
                    counts = aggregate_pairs(chunks_from_csv(stream, 1, {}))
                    partials.append(list(counts.pairs.items()))
            actual = Reducer.reduce(partials)
        self.assertEqual(actual, expected)
        self.assertEqual(sorted(ids), [1, 2, 3, 4, 5, 6])
        self.assertEqual(manifest["total_rows"], 6)
        self.assertEqual(original_stats["matched_vacancies"], 5)
        self.assertEqual(actual.pairs[("python", "sql")], 2)
        self.assertEqual(actual.pairs[("docker", "sql")], 2)
        self.assertEqual(actual.pairs[("docker", "python")], 1)

    def test_top10_ties_are_lexicographic_and_full_digest_is_order_independent(self):
        first = Reducer.reduce([[(("b", "c"), 2), (("a", "c"), 2), (("a", "b"), 3)]])
        second = Reducer.reduce([[(("a", "b"), 3), (("a", "c"), 1)], [(("b", "c"), 2), (("a", "c"), 1)]])
        result = result_summary(first, {})
        self.assertEqual(result["pair_counts_sha256"], result_summary(second, {})["pair_counts_sha256"])
        self.assertEqual(
            result["top10_pairs"],
            [
                {"skills": ["a", "b"], "count": 3},
                {"skills": ["a", "c"], "count": 2},
                {"skills": ["b", "c"], "count": 2},
            ],
        )

    def test_global_top_pair_can_be_absent_from_each_chunk_top_one(self):
        counts = Reducer.reduce(
            [
                [(("a", "x"), 6), (("common", "pair"), 5)],
                [(("b", "y"), 6), (("common", "pair"), 5)],
            ]
        )
        self.assertEqual(result_summary(counts, {})["top10_pairs"][0], {"skills": ["common", "pair"], "count": 10})

    def test_empty_input_partitions_keep_schema(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            result = split_csv(io.StringIO("vacancy_id,name,key_skills\n"), directory, 3)
            self.assertEqual(result["total_rows"], 0)
            self.assertEqual([part["rows"] for part in result["partitions"]], [0, 0, 0])
            for part in result["partitions"]:
                self.assertEqual((directory / part["file"]).read_text(), "vacancy_id,name,key_skills\n")

    def test_missing_columns_fail_before_processing(self):
        with self.assertRaisesRegex(ValueError, "must contain"):
            list(chunks_from_csv(io.StringIO("id,name\n1,analyst\n"), 1000, {}))


if __name__ == "__main__":
    unittest.main()
