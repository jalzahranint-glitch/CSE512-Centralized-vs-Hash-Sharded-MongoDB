import subprocess
import json
import sys

CENTRAL = "nyc-mongo-central"
DISTRIBUTED = "nyc-mongo-distributed-mongos-1"

def mongo(container, script):
    result = subprocess.run(
        ["docker", "exec", container, "mongosh",
         "--quiet", "--eval", script],
        capture_output=True,
        text=True,
        check=True
    )
    return json.loads(result.stdout.strip())

def get_records(container, collection, vehicle_hash):
    script = f'''
    const c = db.getSiblingDB("nyc_traffic")
        .getCollection({json.dumps(collection)});
    const filter = {{vehicle_hash: {json.dumps(vehicle_hash)}}};
    const total = c.countDocuments(filter);
    const records = c.find(filter)
        .sort({{_id: 1}})
        .limit(10)
        .toArray();
    print(EJSON.stringify({{total, records}}));
    '''
    return mongo(container, script)

def verify(label, collection, vehicle_hash, expected_count=None):
    a = get_records(CENTRAL, collection, vehicle_hash)
    b = get_records(DISTRIBUTED, collection, vehicle_hash)

    same_count = a["total"] == b["total"]
    same_records = a["records"] == b["records"]
    expected_ok = (
        expected_count is None or
        a["total"] == expected_count
    )

    passed = same_count and same_records and expected_ok

    print(label)
    print("Centralized total:", a["total"])
    print("Distributed total:", b["total"])
    print("Centralized returned:", len(a["records"]))
    print("Distributed returned:", len(b["records"]))
    print("Record comparison:", "PASS" if same_records else "FAIL")
    print("Count comparison:", "PASS" if same_count else "FAIL")
    print("Result:", "PASS" if passed else "FAIL")
    print()

    return passed

results = []

for size in ["100k", "500k", "1m"]:
    collection = f"violations_{size}"

    script = f'''
    const c = db.getSiblingDB("nyc_traffic")
        .getCollection("{collection}");
    const doc = c.findOne(
        {{vehicle_hash: {{$type: "string"}}}},
        {{_id: 0, vehicle_hash: 1}}
    );
    print(EJSON.stringify(doc ? doc.vehicle_hash : null));
    '''

    vehicle_hash = mongo(CENTRAL, script)

    if vehicle_hash is None:
        print(size, "FAIL: No vehicle found")
        results.append(False)
        continue

    results.append(
        verify("Q1 " + size.upper(), collection, vehicle_hash)
    )

results.append(
    verify(
        "Q1 Repeated Vehicle",
        "violations_1m",
        "214bb051c6081b98aa541727e569ab9c6640d8c7468e37a232ad0f391b6fe6bd",
        2
    )
)

results.append(
    verify(
        "Q1 Top 10 Records",
        "violations_1m",
        "516db70d5cc57f091724efdde8bf390a1af447a8a7653b51c3661c4877967394",
        113
    )
)

print("Tests passed:", sum(results), "of", len(results))
print("Overall:", "PASS" if all(results) else "FAIL")

sys.exit(0 if all(results) else 1)
