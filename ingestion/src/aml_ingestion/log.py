"""Logging of the jobs: one line per event, in English, with the fields that a person debugging a job looks for.

Inside Spark the lines go through the log4j of the JVM, so they have the same format as every other line of the driver
(deploy/images/spark/log4j2.properties: time, level, job, identity, role, thread). Without Spark (tests) they go through Python logging.
"""
import logging

# Every part of a job starts with this line and a heading in capitals, so that the few lines of the job stand out among those of Spark.
SEPARATOR = "=" * 80


def render(message: str, **fields) -> str:
    """`message: key=value key=value`. A value with spaces is quoted; a line break never reaches the log."""
    parts = []
    for key, value in fields.items():
        text = " ".join(str(value).split())
        parts.append(f'{key}="{text}"' if (" " in text or not text) else f"{key}={text}")
    return f"{message}: {' '.join(parts)}" if parts else message


def section_lines(title: str) -> list[str]:
    return [SEPARATOR, title.upper()]


class Log:
    def __init__(self, spark=None, name: str = "aml.ingestion"):
        self._jvm_logger = spark._jvm.org.apache.logging.log4j.LogManager.getLogger(name) if spark is not None else None
        self._python = logging.getLogger(name)

    def info(self, message: str, **fields) -> None:
        (self._jvm_logger.info if self._jvm_logger else self._python.info)(render(message, **fields))

    def warn(self, message: str, **fields) -> None:
        (self._jvm_logger.warn if self._jvm_logger else self._python.warning)(render(message, **fields))

    def error(self, message: str, **fields) -> None:
        (self._jvm_logger.error if self._jvm_logger else self._python.error)(render(message, **fields))

    def section(self, title: str) -> None:
        """Start a part of the job: a line of `=` and the heading in capitals (two events, so that each line has its own prefix)."""
        for line in section_lines(title):
            self.info(line)
