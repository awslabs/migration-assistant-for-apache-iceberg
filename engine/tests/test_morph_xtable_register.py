# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Morph (Hudi/Delta via XTable) must fail loudly when registration fails.

Before, a missing metadata file or a Glue error was logged and ignored, so the
pipeline finished "completed" with no table in Glue.
"""

import unittest
from unittest import mock

from src.strategies.morph import MorphStrategy, _glue_region

SRC = "s3://bucket/iceberg/db.db/tbl/"
PIPELINE = {"id": "2ddb99c1-6ff7-4877-96c8-a8a6c91f5cce",
            "source_region": "us-east-1", "target_region": "us-west-2"}


def _strategy():
    # Bypass __init__, which opens database repositories.
    return MorphStrategy.__new__(MorphStrategy)


class GlueRegion(unittest.TestCase):
    def test_prefers_target_region(self):
        self.assertEqual(_glue_region(PIPELINE), "us-west-2")

    def test_falls_back_to_source_then_default(self):
        self.assertEqual(_glue_region({"source_region": "eu-west-1"}), "eu-west-1")
        self.assertEqual(_glue_region({}), "us-east-1")


class RegisterIcebergTable(unittest.TestCase):
    def test_missing_metadata_raises(self):
        s = _strategy()
        with mock.patch.object(s, "_find_latest_metadata", return_value=None):
            with self.assertRaisesRegex(ValueError, "no Iceberg metadata"):
                s._register_iceberg_table(PIPELINE, SRC, "tgt_db", "tbl")

    def test_glue_error_propagates(self):
        s = _strategy()
        glue = mock.Mock()
        glue.exceptions.EntityNotFoundException = type("NF", (Exception,), {})
        glue.get_table.side_effect = glue.exceptions.EntityNotFoundException()
        glue.create_table.side_effect = RuntimeError("AccessDenied")
        with mock.patch.object(s, "_find_latest_metadata",
                               return_value=SRC + "metadata/v1.metadata.json"), \
             mock.patch.object(s, "_ensure_athena_compatible_metadata",
                               return_value=SRC + "metadata/v1.metadata.json"), \
             mock.patch.object(s, "_read_columns_from_metadata", return_value=[]), \
             mock.patch("boto3.client", return_value=glue) as client:
            with self.assertRaisesRegex(RuntimeError, "AccessDenied"):
                s._register_iceberg_table(PIPELINE, SRC, "tgt_db", "tbl")
        client.assert_called_with("glue", region_name="us-west-2")

    def test_success_creates_table(self):
        s = _strategy()
        glue = mock.Mock()
        glue.exceptions.EntityNotFoundException = type("NF", (Exception,), {})
        glue.get_table.side_effect = glue.exceptions.EntityNotFoundException()
        meta = SRC + "metadata/v1.metadata.json"
        with mock.patch.object(s, "_find_latest_metadata", return_value=meta), \
             mock.patch.object(s, "_ensure_athena_compatible_metadata", return_value=meta), \
             mock.patch.object(s, "_read_columns_from_metadata", return_value=[]), \
             mock.patch("boto3.client", return_value=glue):
            s._register_iceberg_table(PIPELINE, SRC, "tgt_db", "tbl")
        glue.create_table.assert_called_once()
        self.assertEqual(glue.create_table.call_args.kwargs["DatabaseName"], "tgt_db")


class UpdateMetadataPointer(unittest.TestCase):
    def test_missing_metadata_raises(self):
        s = _strategy()
        with mock.patch.object(s, "_find_latest_metadata", return_value=None):
            with self.assertRaisesRegex(ValueError, "No Iceberg metadata"):
                s._update_iceberg_metadata_pointer(PIPELINE, SRC, "tgt_db", "tbl")

    def test_glue_error_propagates(self):
        s = _strategy()
        glue = mock.Mock()
        glue.update_table.side_effect = RuntimeError("EntityNotFound")
        meta = SRC + "metadata/v2.metadata.json"
        with mock.patch.object(s, "_find_latest_metadata", return_value=meta), \
             mock.patch.object(s, "_ensure_athena_compatible_metadata", return_value=meta), \
             mock.patch.object(s, "_read_columns_from_metadata", return_value=[]), \
             mock.patch("boto3.client", return_value=glue):
            with self.assertRaisesRegex(RuntimeError, "EntityNotFound"):
                s._update_iceberg_metadata_pointer(PIPELINE, SRC, "tgt_db", "tbl")


if __name__ == "__main__":
    unittest.main()
