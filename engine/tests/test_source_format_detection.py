# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Source format detection in the Spark rewrite scripts.

The scripts run standalone on EMR Serverless, so each carries its own copy of
the classifier. Both copies are exercised here with the same cases. pyspark is
not needed: the scripts import it at module level, so it is stubbed.
"""

import importlib.util
import sys
import unittest
from pathlib import Path
from unittest import mock

SPARK_DIR = Path(__file__).resolve().parents[1] / "src" / "spark"


def _load(name):
    sys.path.insert(0, str(SPARK_DIR))
    stubs = {"pyspark": mock.MagicMock(), "pyspark.sql": mock.MagicMock()}
    try:
        with mock.patch.dict(sys.modules, stubs):
            spec = importlib.util.spec_from_file_location(
                f"_t_{name}", SPARK_DIR / f"{name}.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
    finally:
        sys.path.remove(str(SPARK_DIR))


def _describe(location, serde, input_format, params, columns=("driver_id",)):
    rows = [(c, "bigint", "") for c in columns]
    rows += [
        ("", "", ""),
        ("# Detailed Table Information", "", ""),
        ("Database:", "icebound_src", ""),
        ("Location:", location, ""),
        ("Table Type:", "EXTERNAL_TABLE", ""),
        ("Table Parameters:", "", ""),
    ]
    rows += [("", k, v) for k, v in params.items()]
    rows += [
        ("", "", ""),
        ("# Storage Information", "", ""),
        ("SerDe Library:", serde, ""),
        ("InputFormat:", input_format, ""),
        ("OutputFormat:", "x", ""),
    ]
    return rows


PARQUET = ("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
           "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat")


class ClassifyFormat(unittest.TestCase):
    def test_all(self):
        for name in ("rewrite_ctas", "incremental_rewrite"):
            mod = _load(name)
            with self.subTest(script=name, case="parquet under iceberg/ path"):
                rows = _describe(
                    "s3://b/iceberg/icebound_src.db/dim_drivers", *PARQUET,
                    {"EXTERNAL": "TRUE", "classification": "parquet"})
                self.assertEqual(mod._classify_format(rows), "parquet")
            with self.subTest(script=name, case="column names are ignored"):
                rows = _describe("s3://b/delta/hudi/t", *PARQUET,
                                 {"classification": "parquet"},
                                 columns=("orc_id", "json_payload", "delta"))
                self.assertEqual(mod._classify_format(rows), "parquet")
            with self.subTest(script=name, case="iceberg table_type"):
                rows = _describe("s3://b/t", *PARQUET,
                                 {"table_type": "ICEBERG"})
                self.assertEqual(mod._classify_format(rows), "iceberg")
            with self.subTest(script=name, case="delta provider"):
                rows = _describe("s3://b/t", *PARQUET,
                                 {"spark.sql.sources.provider": "delta"})
                self.assertEqual(mod._classify_format(rows), "delta")
            with self.subTest(script=name, case="delta symlink manifest"):
                rows = _describe(
                    "s3://b/t/_symlink_format_manifest",
                    "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                    "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat", {})
                self.assertEqual(mod._classify_format(rows), "delta")
            with self.subTest(script=name, case="hudi input format"):
                rows = _describe(
                    "s3://b/t", PARQUET[0],
                    "org.apache.hudi.hadoop.HoodieParquetInputFormat", {})
                self.assertEqual(mod._classify_format(rows), "hudi")
            with self.subTest(script=name, case="orc"):
                rows = _describe(
                    "s3://b/t", "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
                    "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat", {})
                self.assertEqual(mod._classify_format(rows), "orc")
            with self.subTest(script=name, case="unknown"):
                self.assertEqual(mod._classify_format([]), "")


if __name__ == "__main__":
    unittest.main()
