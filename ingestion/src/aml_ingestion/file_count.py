"""How many files one write of a table makes (doc 08 s3.4).

Spark writes one file for each partition of the frame, and a frame that a job persisted keeps Spark's 200 partitions (adaptive execution does not merge
them). So a writer sets the count itself: one file for each ROWS_PER_FILE rows, at most MAX_FILES (the jobs run on 1 or 2 executors of 2 cores).
"""
import math

ROWS_PER_FILE = 1_000_000
MAX_FILES = 4


def files_for(rows: int) -> int:
    return max(1, min(MAX_FILES, math.ceil(rows / ROWS_PER_FILE)))
