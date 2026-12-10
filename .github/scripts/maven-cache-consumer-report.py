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
from collections import Counter
from pathlib import Path



def external_files(manifest, suffixes=(".jar", ".pom")):
    return {
        path
        for line in manifest.read_text().splitlines()
        if (path := line.split("\t", 1)[0]).endswith(suffixes)
        and not path.startswith("org/apache/druid/")
    }


MEASURE_PREFIX = "measure-"


def print_section(title, reports):
    completed = [(job, files) for job, status, files, _ in reports if status == "success"]
    occurrences = Counter(path for _, files in completed for path in files)
    total_additions = sum(occurrences.values())
    repeat_count = total_additions - len(occurrences)
    print(f"\n## {title}")
    print(f"\nFootprints: {len(reports)} Maven jobs; {len(completed)} successful.")
    print("\n| Consumer | Job result | New JAR/POM files | New JARs | New unresolved markers |")
    print("|---|---|---:|---:|---:|")
    for job, status, files, unresolved in reports:
        jars = sum(path.endswith(".jar") for path in files)
        print(f"| `{job}` | {status} | {len(files):,} | {jars:,} | {unresolved:,} |")
    print(f"\n**Across successful consumers:** {total_additions:,} JAR/POM additions "
          f"for {len(occurrences):,} distinct paths; "
          f"**{repeat_count:,} repeated additions** beyond the first per path.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("artifacts", type=Path)
    args = parser.parse_args()
    reports = []
    for metadata in sorted(args.artifacts.rglob("job.txt")):
        if not (metadata.parent.name == "ci-debug" or metadata.parent.name.endswith("docker-tests-maven-footprint")):
            continue
        job, status = metadata.read_text().splitlines()
        before = metadata.with_name("m2-before.txt")
        after = metadata.with_name("m2-after.txt")
        if not before.is_file() or not after.is_file():
            continue
        added = external_files(after) - external_files(before)
        marker_suffixes = (".jar.lastUpdated", ".pom.lastUpdated")
        markers = external_files(after, marker_suffixes) - external_files(before, marker_suffixes)
        unresolved = sum(path.removesuffix(".lastUpdated") not in added for path in markers)
        reports.append((job, status, added, unresolved))

    seed = [r for r in reports if not r[0].startswith(MEASURE_PREFIX)]
    measure = [r for r in reports if r[0].startswith(MEASURE_PREFIX)]
    print("# Maven cache consumer downloads")
    print("\nCounts are newly present external JAR/POM files after each job; "
          "they do not count repeated transfers within a job or HTTP retries. "
          "Failed jobs are partial and excluded from totals; new unresolved markers "
          "are shown separately and are not counts of failed HTTP requests.")
    if measure:
        print("\nSeed pass: static-checks saves the base cache and the first successful job in each family "
              "saves its delta, so later shards in the same family already measure a warm delta. "
              "Measure pass: every family restores base + delta.")
    for title, group in (("Seed pass", seed), ("Measure pass", measure)):
        if group:
            print_section(title if measure else "Jobs", group)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
