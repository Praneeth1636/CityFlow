"""Filesystem helpers that work for local paths, hdfs:// and gs:// alike.

Spark reads and writes every scheme natively. For the few things Python
itself must do on the lake (list raw files, read a small text file, write a
JSON report), these helpers go through Hadoop's FileSystem API inside the
Spark JVM, so a job behaves the same on a laptop and on Dataproc.
"""
from __future__ import annotations

import re
from pathlib import Path

_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")


def qualify(uri: str) -> str:
    """Hadoop needs an absolute URI; turn a bare local path into file://...

    Already-qualified URIs pass through, including Hadoop's own `file:/x` form.
    (Not Path.as_uri(): it would percent-encode glob characters such as *.)
    """
    return uri if _SCHEME.match(uri) else "file://" + str(Path(uri).absolute())


def _fs(spark, uri: str):
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(qualify(uri))
    return path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), path


def glob(spark, pattern: str) -> list[str]:
    """Paths matching a glob such as gs://bucket/raw/*_tripdata_*.parquet, sorted."""
    fs, path = _fs(spark, pattern)
    found = fs.globStatus(path) or []
    return sorted(str(s.getPath().toString()) for s in found)


def exists(spark, uri: str) -> bool:
    fs, path = _fs(spark, uri)
    return bool(fs.exists(path))


def read_text(spark, uri: str) -> str:
    fs, path = _fs(spark, uri)
    stream = fs.open(path)
    try:
        jvm = spark.sparkContext._jvm
        out = jvm.java.io.ByteArrayOutputStream()
        jvm.org.apache.hadoop.io.IOUtils.copyBytes(stream, out, 65536, False)
        return out.toString("UTF-8")
    finally:
        stream.close()


def write_text(spark, uri: str, text: str) -> None:
    fs, path = _fs(spark, uri)
    out = fs.create(path, True)  # overwrite
    try:
        out.write(bytearray(text.encode("utf-8")))
    finally:
        out.close()


def basename(uri: str) -> str:
    return uri.rstrip("/").rsplit("/", 1)[-1]
