# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The engine creates a missing Glue target database for Iceberg on S3."""

import json
import unittest
from unittest import mock

import boto3
from botocore.stub import Stubber

from src.core.engine import MigrationEngine
from src.strategies.common import DatabaseError, ensure_glue_database


def _glue():
    client = boto3.client("glue", region_name="us-east-1",
                          aws_access_key_id="x", aws_secret_access_key="x")
    return client, Stubber(client)


class EnsureGlueDatabase(unittest.TestCase):
    def _run(self, stubber, client, *args):
        with stubber, mock.patch("boto3.client", return_value=client):
            return ensure_glue_database(*args)

    def test_existing_database_is_left_alone(self):
        client, st = _glue()
        st.add_response("get_database", {"Database": {"Name": "tgt"}}, {"Name": "tgt"})
        self.assertFalse(self._run(st, client, "tgt", "us-east-1", "s3://b/wh"))
        st.assert_no_pending_responses()

    def test_missing_database_is_created_at_location(self):
        client, st = _glue()
        st.add_client_error("get_database", "EntityNotFoundException")
        st.add_response("create_database", {}, {
            "DatabaseInput": {"Name": "tgt", "LocationUri": "s3://b/wh"}})
        self.assertTrue(self._run(st, client, "tgt", "us-east-1", "s3://b/wh"))
        st.assert_no_pending_responses()

    def test_missing_database_without_location_is_not_created(self):
        client, st = _glue()
        st.add_client_error("get_database", "EntityNotFoundException")
        with self.assertRaises(DatabaseError) as cm:
            self._run(st, client, "tgt", "us-east-1")
        self.assertIn("needs a location", str(cm.exception))
        st.assert_no_pending_responses()  # create_database was never called

    def test_existing_database_without_location_is_fine(self):
        client, st = _glue()
        st.add_response("get_database", {"Database": {"Name": "tgt"}}, {"Name": "tgt"})
        self.assertFalse(self._run(st, client, "tgt", "us-east-1"))

    def test_concurrent_creation_is_not_an_error(self):
        client, st = _glue()
        st.add_client_error("get_database", "EntityNotFoundException")
        st.add_client_error("create_database", "AlreadyExistsException")
        self.assertFalse(self._run(st, client, "tgt", "us-east-1", "s3://b/wh"))

    def test_create_failure_has_detailed_message(self):
        client, st = _glue()
        st.add_client_error("get_database", "EntityNotFoundException")
        st.add_client_error("create_database", "AccessDeniedException", "no permission")
        with self.assertRaises(DatabaseError) as cm:
            self._run(st, client, "tgt", "us-east-1", "s3://b/wh")
        msg = str(cm.exception)
        self.assertIn("'tgt'", msg)
        self.assertIn("could not be created", msg)
        self.assertIn("s3://b/wh", msg)

    def test_empty_database_name_rejected(self):
        with self.assertRaises(DatabaseError):
            ensure_glue_database("", "us-east-1")


class SubmitHook(unittest.TestCase):
    def _pipeline(self, target_type):
        return {"id": "abcdef12-0000", "target_type": target_type,
                "target_database": "tgt", "target_region": "us-east-1",
                "migration_type": "rewrite", "source_format": "parquet",
                "spec_json": json.dumps({"target": {"database_location": "s3://b/wh"}})}

    def test_iceberg_on_s3_ensures_database_with_plan_path(self):
        engine = MigrationEngine()
        with mock.patch("src.core.engine.ensure_glue_database") as ens, \
                mock.patch.object(engine, "get_strategy") as gs:
            gs.return_value.submit.return_value = {"status": "running"}
            self.assertEqual(engine.submit(self._pipeline("s3_iceberg")), {"status": "running"})
        ens.assert_called_once_with("tgt", "us-east-1", "s3://b/wh")

    def test_database_failure_fails_the_pipeline(self):
        engine = MigrationEngine()
        repo = mock.Mock()
        repo.update_status.return_value = {"status": "failed"}
        with mock.patch("src.core.engine.ensure_glue_database",
                        side_effect=DatabaseError("boom")), \
                mock.patch("src.db.PipelineRepo", return_value=repo), \
                mock.patch.object(engine, "get_strategy") as gs:
            engine.submit(self._pipeline("s3_iceberg"))
        gs.return_value.submit.assert_not_called()
        repo.update_status.assert_called_once_with(
            "abcdef12-0000", "failed", error_message="boom")

    def test_s3_tables_skips_glue_database(self):
        engine = MigrationEngine()
        with mock.patch("src.core.engine.ensure_glue_database") as ens, \
                mock.patch.object(engine, "get_strategy"):
            engine.submit(self._pipeline("s3_tables"))
        ens.assert_not_called()


if __name__ == "__main__":
    unittest.main()
