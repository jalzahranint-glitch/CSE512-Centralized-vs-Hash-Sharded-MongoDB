import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

source = (
    ROOT / "Distributed/results/recovery/all_queries_after_recovery.js"
).read_text()

definitions = source.split("let passed = 0;")[0]

script = definitions + """
const output = {};

for (const size of ["100k", "500k", "1m"]) {
    const col = d.getCollection("violations_" + size);

    for (let q = 2; q <= 5; q++) {
        const rows = col.aggregate(
            pipelines[q],
            {allowDiskUse: true, maxTimeMS: 120000}
        ).toArray();

        if (q === 3) {
            rows.forEach(r => r.boroughs.sort());
        }

        output[size + "_Q" + q] = rows;
    }
}

print(EJSON.stringify(output));
"""

def fetch(container):
    result = subprocess.run(
        ["docker", "exec", container,
         "mongosh", "--quiet", "--eval", script],
        capture_output=True,
        text=True,
        check=True,
        timeout=1800
    )
    return json.loads(result.stdout.strip())


print("Checking centralized database...", flush=True)
central = fetch("nyc-mongo-central")

print("Checking distributed database...", flush=True)
distributed = fetch("nyc-mongo-distributed-mongos-1")

passed = 0

for size in ["100k", "500k", "1m"]:
    for q in range(2, 6):
        key = f"{size}_Q{q}"
        a = central[key]
        b = distributed[key]
        ok = a == b and len(a) == 10
        passed += int(ok)
        print(f"{key}: {'PASS' if ok else 'FAIL'}")

print(f"Tests passed: {passed}/12")
print("Overall:", "PASS" if passed == 12 else "FAIL")

raise SystemExit(0 if passed == 12 else 1)
