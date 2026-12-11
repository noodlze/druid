#!/usr/bin/env python3

# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import json
from collections import Counter
from pathlib import Path


PATTERNS = ("C*", "S*", "K*,U*,Z*,Y*,X*", "N*,Q*", "I*,L*,J*",
            "M*,A*,V*,W*", "E*,G*,F*", "R*,B*,P*", "H*,D*,T*,O*")
EXPECTED = {
    "static-checks-maven", "strict-compilation", "packaging-check-jdk25",
    "web-checks", "docker-tests", "coverage-jacoco",
    *(f"unit-tests-jdk25-[{pattern}]" for pattern in PATTERNS),
    *(f"quidem-tests-[{split}/4]" for split in range(4)),
}


def manifest(path):
    return dict(
        (name, int(size))
        for name, size in (line.rsplit("\t", 1) for line in path.read_text().splitlines())
    )


def external(path):
    return path.endswith((".jar", ".pom")) and not path.startswith("org/apache/druid/")


def report(root):
    jobs = {}
    for metadata in sorted(root.rglob("job.json")):
        job = json.loads(metadata.read_text())
        key = job["job"]
        if key in jobs:
            raise ValueError(f"Duplicate footprint for {key}; select one attempt before analysis")
        directory = metadata.parent
        before = manifest(directory / "m2-before.txt")
        after = manifest(directory / "m2-after.txt")
        job["added"] = {
            path: after[path] for path in after.keys() - before.keys() if external(path)
        }
        job["unresolved_paths"] = sorted(
            path.removesuffix(".lastUpdated")
            for path in after.keys() - before.keys()
            if path.endswith((".jar.lastUpdated", ".pom.lastUpdated"))
            and path.removesuffix(".lastUpdated") not in after
            and not path.startswith("org/apache/druid/")
        )
        job["before"] = {path: size for path, size in before.items() if external(path)}
        job["after"] = {path: size for path, size in after.items() if external(path)}
        jobs[key] = job

    producer = jobs.get("compile")
    problems = []
    producer_valid = bool(producer and producer["status"] == "success" and producer["producer"])
    if not producer_valid:
        problems.append("No successful compile producer footprint")
    missing = EXPECTED - jobs.keys()
    problems.extend(f"Missing consumer: {key}" for key in sorted(missing))
    unexpected = jobs.keys() - (EXPECTED | {"compile"})
    problems.extend(f"Unexpected footprint: {key}" for key in sorted(unexpected))
    successful = {}
    for key in sorted(EXPECTED & jobs.keys()):
        job = jobs[key]
        valid = producer_valid and job["status"] == "success" and job["exact_hit"] and not job["producer"]
        if not valid:
            problems.append(f"Partial or invalid consumer: {key} ({job['status']}, exact={job['exact_hit']})")
        if producer and job["before"] != producer["after"]:
            valid = False
            problems.append(f"Consumer repository does not match compile's saved JAR/POM manifest: {key}")
        if job["unresolved_paths"]:
            valid = False
            problems.append(f"Unresolved artifact markers: {key}")
        if valid:
            successful[key] = job["added"]

    occurrences = Counter(path for additions in successful.values() for path in additions)
    total = sum(occurrences.values())
    totals = {
        "successful_consumers": len(successful),
        "expected_consumers": len(EXPECTED),
        "additions": total,
        "distinct_paths": len(occurrences),
        "repeated_additions": total - len(occurrences),
        "bytes": sum(sum(additions.values()) for additions in successful.values()),
    }
    print("# Sequential master Maven cache measurements")
    print("\nCompile is the producer; its initial downloads are excluded from consumer totals.")
    print("Counts are new external JAR/POM paths, not HTTP transfers, checksums, metadata or retries.")
    print("Failed or invalid jobs are partial measurements and excluded from totals.")
    print("\n| Job | Result | Exact hit | New JAR/POM paths | MiB | Unresolved markers |")
    print("|---|---|---|---:|---:|---:|")
    for key, job in sorted(jobs.items()):
        print(f"| `{key}` | {job['status']} | {job['exact_hit']} | {len(job['added'])}"
              f" | {sum(job['added'].values()) / 2**20:.2f} | {len(job['unresolved_paths'])} |")
    print(f"\n**Successful consumers: {len(successful)}/{len(EXPECTED)}.** "
          f"{total} additions, {len(occurrences)} distinct paths, "
          f"{total - len(occurrences)} repeats beyond the first per path.")
    print("All additions may recur on the next run if the shared cache remains unchanged.")
    if problems:
        print("\n**Incomplete measurement:**")
        for problem in problems:
            print(f"- {problem}")
    return {"jobs": jobs, "totals": totals, "problems": problems}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("artifacts", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    result = report(args.artifacts)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return int(bool(result["problems"]))


if __name__ == "__main__":
    raise SystemExit(main())
