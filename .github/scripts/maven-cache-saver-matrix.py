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
from pathlib import Path


EXPECTED_JOBS = 19
COVERAGE = "coverage-jacoco"


def external_files(manifest):
    return {
        path
        for line in manifest.read_text().splitlines()
        if (path := line.split("\t", 1)[0]).endswith((".jar", ".pom"))
        and not path.startswith("org/apache/druid/")
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("artifacts", type=Path)
    args = parser.parse_args()
    footprints = {}
    rejected = []
    for metadata in sorted(args.artifacts.glob("*/job.txt")):
        job, status = metadata.read_text().splitlines()
        if job in footprints:
            raise ValueError(f"Duplicate footprint: {job}")
        if status != "success":
            rejected.append(f"{job} ({status})")
            continue
        missing = [name for name in ("m2-before.txt", "m2-after.txt") if not metadata.with_name(name).is_file()]
        if missing:
            rejected.append(f"{job} (missing {', '.join(missing)})")
            continue
        if external_files(metadata.with_name("m2-before.txt")):
            rejected.append(f"{job} (Maven repository was not empty at start)")
            continue
        footprints[job] = external_files(metadata.with_name("m2-after.txt"))

    complete = len(footprints) == EXPECTED_JOBS and not rejected
    print("# Maven cache saver matrix")
    print(f"\n{'Complete' if complete else 'Partial'}: {len(footprints)}/{EXPECTED_JOBS} cold job footprints.")
    if rejected:
        print("\nExcluded:", "; ".join(rejected))
    print("\nEstimated newly downloaded external JAR/POM files on a warm run, not HTTP requests. "
          "Each consumer runs independently, including each shard. Quidem uses four filtered subsets, "
          "not the full CI shards.")

    names = sorted(footprints)
    print("\n| Saving job | Files in saver | Java PR | Java push (no coverage) | No Java changes |")
    print("|---|---:|---:|---:|---:|")
    for saver in names:
        misses = {consumer: len(footprints[consumer] - footprints[saver]) for consumer in names}
        push = sum(count for consumer, count in misses.items() if consumer != COVERAGE)
        non_java = sum(count for consumer, count in misses.items()
                       if consumer.startswith(("packaging-check-", "web-checks")))
        print(f"| `{saver}` | {len(footprints[saver]):,} | {sum(misses.values()):,} | {push:,} | {non_java:,} |")

    print("\n<details><summary>Per-consumer counts</summary>\n")
    print("| Saver ↓ / consumer → | " + " | ".join(f"`{name}`" for name in names) + " |")
    print("|---|" + "---:|" * len(names))
    for saver in names:
        print(f"| `{saver}` | " + " | ".join(str(len(footprints[c] - footprints[saver])) for c in names) + " |")
    print("\n</details>")
    return 0 if complete else 1


if __name__ == "__main__":
    raise SystemExit(main())
