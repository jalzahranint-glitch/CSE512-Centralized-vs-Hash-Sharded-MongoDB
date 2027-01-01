import ast
import csv
import unittest
from pathlib import Path
from importlib.util import find_spec

ROOT = Path(__file__).resolve().parents[1]


class ProjectQualityTests(unittest.TestCase):

    def test_dependencies(self):
        for module in ["pandas", "pymongo",
                       "requests", "matplotlib"]:
            with self.subTest(module=module):
                self.assertIsNotNone(find_spec(module))

    def test_python_syntax(self):
        for folder in ["Centralized", "Distributed",
                       "verification"]:
            for file in (ROOT / folder).rglob("*.py"):
                with self.subTest(file=str(file)):
                    ast.parse(file.read_text())

    def test_performance_results(self):
        path = ROOT / "Distributed/results/comparison/performance_comparison.csv"

        with path.open(newline="") as f:
            rows = list(csv.DictReader(f))

        self.assertEqual(len(rows), 15)

        expected = {
            (f"Q{i}", size)
            for i in range(1, 6)
            for size in ["100K", "500K", "1M"]
        }

        self.assertEqual(
            {(r["Query"], r["Dataset"]) for r in rows},
            expected
        )

        for row in rows:
            for mode in ["Centralized", "Distributed"]:
                median = float(row[f"{mode} Median (ms)"])
                p95 = float(row[f"{mode} P95 (ms)"])
                self.assertGreaterEqual(median, 0)
                self.assertGreaterEqual(p95, median)


if __name__ == "__main__":
    unittest.main()
