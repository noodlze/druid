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
    reports = []
    for metadata in sorted(args.artifacts.glob("*/target/ci-debug/job.txt")):
        job, status = metadata.read_text().splitlines()
        before = metadata.with_name("m2-before.txt")
        after = metadata.with_name("m2-after.txt")
        if not before.is_file() or not after.is_file():
            continue
        added = external_files(after) - external_files(before)
        reports.append((job, status, len(added), sum(path.endswith(".jar") for path in added)))

    print("# Maven cache consumer downloads")
    print(f"\nFootprints: {len(reports)}/{EXPECTED_JOBS} CI Maven jobs.")
    print("\nCounts are newly present external JAR/POM files after each job; "
          "they estimate artifact downloads, not all HTTP requests.")
    print("\n| Consumer | Job result | New JAR/POM files | New JARs |")
    print("|---|---|---:|---:|")
    for job, status, files, jars in reports:
        print(f"| `{job}` | {status} | {files:,} | {jars:,} |")
    print(f"\n**Total:** {sum(row[2] for row in reports):,} JAR/POM files "
          f"({sum(row[3] for row in reports):,} JARs) across {len(reports)} consumers.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
