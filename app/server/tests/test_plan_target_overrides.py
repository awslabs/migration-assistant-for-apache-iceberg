# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Plan-level target overrides: table prefix, target database, target S3 path."""

import pytest

from tests.conftest import auth


def _create(client, **over):
    body = {"name": "p", "target": "s3_iceberg", "migration_types": ["rewrite"],
            "owners": ["team-a"], "target_database": "tgt",
            "target_location": "s3://bkt/warehouse", **over}
    return client.post("/api/plans", json=body, **auth("editor_a"))


class TestCreateAndUpdate:
    def test_overrides_round_trip(self, client, seed):
        r = _create(client, target_prefix="mig2_", target_database="tgt",
                    target_location="s3://bkt/warehouse")
        assert r.status_code == 201, r.text
        plan = r.json()
        assert (plan["target_prefix"], plan["target_database"], plan["target_location"]) == (
            "mig2_", "tgt", "s3://bkt/warehouse")
        got = client.get(f"/api/plans/{plan['id']}", **auth("editor_a")).json()
        assert got["target_database"] == "tgt"

    def test_s3_tables_overrides_are_optional(self, client, seed):
        plan = _create(client, target="s3_tables", target_database="", target_location="",
                       table_bucket_arn="arn:aws:s3tables:us-east-1:1:bucket/b").json()
        assert plan["target_prefix"] == plan["target_database"] == plan["target_location"] == ""

    def test_update_persists_overrides(self, client, seed):
        pid = _create(client).json()["id"]
        r = client.put(f"/api/plans/{pid}", **auth("editor_a"), json={
            "name": "p", "target": "s3_iceberg", "migration_types": ["rewrite"],
            "owners": ["team-a"], "target_prefix": "x_", "target_database": "other",
            "target_location": "s3://b2/p/"})
        assert r.status_code == 200, r.text
        assert r.json()["target_location"] == "s3://b2/p/"

    @pytest.mark.parametrize("field", ["target_database", "target_location"])
    def test_iceberg_on_s3_requires_database_and_path(self, client, seed, field):
        r = _create(client, **{field: ""})
        assert r.status_code == 422
        assert field in r.text

    def test_iceberg_on_s3_prefix_is_optional(self, client, seed):
        assert _create(client, target_prefix="").status_code == 201

    def test_update_cannot_clear_required_fields(self, client, seed):
        pid = _create(client).json()["id"]
        r = client.put(f"/api/plans/{pid}", **auth("editor_a"), json={
            "name": "p", "target": "s3_iceberg", "migration_types": ["rewrite"],
            "owners": ["team-a"], "target_database": "", "target_location": ""})
        assert r.status_code == 422

    @pytest.mark.parametrize("field,value", [
        ("target_prefix", "bad prefix"), ("target_database", "a-b"),
        ("target_location", "http://x/y"), ("target_location", "s3://"),
        ("target_location", "s3://b/has space")])
    def test_invalid_values_rejected(self, client, seed, field, value):
        assert _create(client, **{field: value}).status_code == 422


class TestAddTables:
    def test_add_table_applies_plan_database_and_prefix(self, client, seed):
        pid = _create(client, target_prefix="mig2_", target_database="tgt").json()["id"]
        r = client.post(f"/api/plans/{pid}/tables", **auth("editor_a"), json={
            "source_database": "srcdb", "source_table": "orders",
            "target_database": "srcdb", "target_table": "orders"})
        assert r.status_code == 200, r.text
        t = r.json()["tables"][0]
        assert (t["target_database"], t["target_table"]) == ("tgt", "mig2_orders")

    def test_batch_applies_plan_database_and_prefix(self, client, seed):
        pid = _create(client, target_prefix="mig2_", target_database="tgt").json()["id"]
        r = client.post(f"/api/plans/{pid}/tables/batch", **auth("editor_a"), json={
            "tables": [{"source_database": "srcdb", "source_table": "orders",
                        "target_database": "srcdb", "target_table": "ima__orders"}]})
        assert r.json()["added"] == 1
        t = client.get(f"/api/plans/{pid}", **auth("editor_a")).json()["tables"][0]
        assert (t["target_database"], t["target_table"]) == ("tgt", "mig2_orders")

    def test_without_prefix_requested_table_name_is_kept(self, client, seed):
        pid = _create(client, target_database="srcdb").json()["id"]
        client.post(f"/api/plans/{pid}/tables", **auth("editor_a"), json={
            "source_database": "srcdb", "source_table": "orders",
            "target_database": "srcdb", "target_table": "ima__orders"})
        t = client.get(f"/api/plans/{pid}", **auth("editor_a")).json()["tables"][0]
        assert (t["target_database"], t["target_table"]) == ("srcdb", "ima__orders")


class TestSpecLocation:
    def _row(self, **over):
        row = {"source_database": "s", "source_table": "orders", "target_database": "d",
               "target_table": "mig2_orders", "migration_type": "rewrite"}
        return {**row, **over}

    def test_plan_location_builds_table_path(self):
        from app.services.plan_service import _build_spec
        spec = _build_spec(self._row(), {"target": "s3_iceberg", "target_location": "s3://bkt/wh/"})
        assert spec["target"]["location"] == "s3://bkt/wh/mig2_orders/"

    def test_table_location_wins(self):
        from app.services.plan_service import _build_spec
        spec = _build_spec(self._row(target_location="s3://x/y/"),
                           {"target": "s3_iceberg", "target_location": "s3://bkt/wh"})
        assert spec["target"]["location"] == "s3://x/y/"

    def test_plan_location_is_the_database_location(self):
        from app.services.plan_service import _build_spec
        spec = _build_spec(self._row(target_location="s3://x/y/"),
                           {"target": "s3_iceberg", "target_location": "s3://bkt/wh"})
        assert spec["target"]["database_location"] == "s3://bkt/wh"

    def test_no_database_location_without_plan_location(self):
        from app.services.plan_service import _build_spec
        spec = _build_spec(self._row(), {"target": "s3_iceberg"})
        assert "database_location" not in spec["target"]

    def test_s3_tables_ignores_plan_location(self):
        from app.services.plan_service import _build_spec
        spec = _build_spec(self._row(), {"target": "s3_tables", "target_location": "s3://bkt/wh"})
        assert "location" not in spec["target"]


class TestSameDatabaseRequiresPrefix:
    PLAN = {"target_database": "srcdb", "target_location": "s3://bkt/wh"}

    def _spec(self, target="s3_iceberg", tgt_db="srcdb"):
        from app.services.plan_service import _build_spec
        row = {"source_database": "srcdb", "source_table": "orders", "target_database": tgt_db,
               "target_table": "orders", "migration_type": "rewrite",
               "source_format": "parquet", "source_location": "s3://b/orders/"}
        plan = {"target": target, "table_bucket_arn": "arn:aws:s3tables:us-east-1:1:bucket/b"}
        return _build_spec(row, plan), row

    def test_same_database_without_prefix_fails_with_detail(self):
        from app.services.plan_service import _validate_spec
        spec, row = self._spec()
        err = _validate_spec(spec, row, {**self.PLAN, "target_prefix": ""})
        assert "srcdb" in err and "target table prefix" in err and "orders" in err

    def test_different_database_without_prefix_passes(self):
        from app.services.plan_service import _validate_spec
        spec, row = self._spec(tgt_db="other")
        assert _validate_spec(spec, row, {**self.PLAN, "target_database": "other"}) is None

    def test_same_database_with_prefix_passes(self):
        from app.services.plan_service import _validate_spec
        spec, row = self._spec()
        assert _validate_spec(spec, row, {**self.PLAN, "target_prefix": "ima__"}) is None

    def test_s3_tables_is_not_affected(self):
        from app.services.plan_service import _validate_spec
        spec, row = self._spec(target="s3_tables")
        assert _validate_spec(spec, row, {**self.PLAN, "target_prefix": ""}) is None

    def test_missing_plan_database_and_path_fail_with_detail(self):
        from app.services.plan_service import _validate_spec
        spec, row = self._spec(tgt_db="other")
        err = _validate_spec(spec, row, {"target_prefix": "p_"})
        assert "target database" in err and "target S3 path" in err

    def test_missing_plan_path_alone_fails(self):
        from app.services.plan_service import _validate_spec
        spec, row = self._spec(tgt_db="other")
        err = _validate_spec(spec, row, {"target_database": "other", "target_prefix": "p_"})
        assert "target S3 path" in err and "target database" not in err

    def test_s3_tables_does_not_need_database_or_path(self):
        from app.services.plan_service import _validate_spec
        spec, row = self._spec(target="s3_tables")
        assert _validate_spec(spec, row, {}) is None


class TestEditingPlanMovesExistingTables:
    def _add(self, client, pid, table="orders"):
        client.post(f"/api/plans/{pid}/tables", **auth("editor_a"), json={
            "source_database": "srcdb", "source_table": table,
            "target_database": "srcdb", "target_table": table})

    def _edit(self, client, pid, **over):
        body = {"name": "p", "target": "s3_iceberg", "migration_types": ["rewrite"],
                "owners": ["team-a"], "target_database": "tgt",
                "target_location": "s3://bkt/warehouse", **over}
        r = client.put(f"/api/plans/{pid}", **auth("editor_a"), json=body)
        assert r.status_code == 200, r.text
        return {t["source_table"]: (t["target_database"], t["target_table"])
                for t in r.json()["tables"]}

    def test_changing_database_from_same_as_source_updates_tables(self, client, seed):
        # The reported case: target database first set equal to the source database.
        pid = _create(client, target_database="srcdb", target_prefix="").json()["id"]
        self._add(client, pid)
        assert self._edit(client, pid, target_database="other") == {"orders": ("other", "orders")}

    def test_changing_prefix_renames_tables(self, client, seed):
        pid = _create(client, target_prefix="a_").json()["id"]
        self._add(client, pid)
        assert self._edit(client, pid, target_prefix="b_")["orders"] == ("tgt", "b_orders")
        assert self._edit(client, pid, target_prefix="")["orders"] == ("tgt", "orders")

    def test_hand_edited_targets_are_left_alone(self, client, seed):
        from app.database import get_conn, _run_sql, _commit
        pid = _create(client, target_prefix="a_").json()["id"]
        self._add(client, pid)
        conn = get_conn()
        _run_sql(conn, "UPDATE plan_tables SET target_database=?, target_table=? WHERE plan_id=?",
                 ("custom_db", "custom_tbl", pid))
        _commit(conn); conn.close()
        assert self._edit(client, pid, target_prefix="b_", target_database="x") == {
            "orders": ("custom_db", "custom_tbl")}

    def test_edited_plan_then_passes_same_database_check(self, client, seed):
        from app.services.plan_service import _build_spec, _validate_spec
        pid = _create(client, target_database="srcdb").json()["id"]
        self._add(client, pid)
        self._edit(client, pid, target_database="other")
        from app.database import get_conn, _fetchone
        conn = get_conn()
        row = _fetchone(conn, "SELECT * FROM plan_tables WHERE plan_id=?", (pid,))
        plan = _fetchone(conn, "SELECT * FROM migration_plans WHERE id=?", (pid,))
        conn.close()
        row = {**row, "migration_type": "rewrite", "source_format": "parquet",
               "source_location": "s3://b/orders/"}
        assert _validate_spec(_build_spec(row, plan), row, plan) is None
