#!/usr/bin/env python3
"""Summarize timing samples from goofys and a comparison filesystem."""

import os
import re
import statistics
import sys

IO_SIZE = "100MB" if os.environ.get("FAST") == "true" else "1GB"
OPERATIONS = {
    "create_files": "Create 100 files",
    "create_files_parallel": "Create 100 files (parallel)",
    "rm_files": "Unlink 100 files",
    "rm_files_parallel": "Unlink 100 files (parallel)",
    "ls_files": "ls with 1000 files",
    "find_files": "`find' with 1000 dirs/files",
    "write_md5": f"Write {IO_SIZE}",
    "read_md5": f"Read {IO_SIZE}",
    "read_first_byte": "Time to 1st byte",
}
SAMPLE = re.compile(r"^([a-z0-9_]+) ([0-9]+(?:\.[0-9]+)?)$")


def read_samples(path):
    samples = {}
    with open(path) as source:
        for line in source:
            match = SAMPLE.fullmatch(line.strip())
            if match and match[1] in OPERATIONS:
                samples.setdefault(match[1], []).append(float(match[2]))
    return samples


def summarize(values):
    mean = statistics.mean(values)
    deviation = statistics.pstdev(values)
    # Constant samples (including a single FAST sample) are all valid.
    filtered = [v for v in values if abs(v - mean) <= 2 * deviation]
    return statistics.mean(filtered), min(filtered), max(filtered)


def main():
    if len(sys.argv) != 3:
        sys.exit(f"Usage: {sys.argv[0]} <goofys timings> <comparison timings>")
    tables = [read_samples(path) for path in sys.argv[1:]]
    if not all(tables):
        sys.exit("No benchmark timing samples found")
    if tables[0].keys() != tables[1].keys():
        sys.exit("The two files contain different benchmark operations")
    print("#operation,time")
    for operation, label in OPERATIONS.items():
        if operation in tables[0]:
            columns = [label]
            for table in tables:
                columns.extend(str(value) for value in summarize(table[operation]))
            print("\t".join(columns))


if __name__ == "__main__":
    main()
