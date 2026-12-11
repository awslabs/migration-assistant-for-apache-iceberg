# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Guards that keep concurrent pipeline status writes from clobbering each other.

Two writers change a pipeline's status at the same time: the background
reconcile loop (many threads, each working from a snapshot it read earlier) and
the API routes that handle user actions (complete, pause, cancel, ...). Without
guards, a reconcile that read the old state can overwrite a user's action.

Both repository backends apply these rules in `update_status`:

* Terminal statuses are sticky. Once a pipeline is `completed` or `cancelled`,
  a status write is refused unless the caller passes ``force=True``. The same
  goes for `archived`.
* Compare-and-set. If an expected status is given (explicitly, or through the
  reconcile context below), the write only happens when the stored status still
  matches it.

A refused write is not an error: `update_status` returns the pipeline as it is
now, so callers see the real state instead of the one they tried to write.
"""
import threading
from contextlib import contextmanager

TERMINAL_STATUSES = frozenset({"completed", "cancelled", "archived"})

# A pipeline in one of these statuses no longer blocks a new pipeline for the
# same source. `create_from_spec` deletes it and creates a fresh one.
# "archived" is set by POST /pipeline/{id}/archive when its plan is archived.
REPLACEABLE_STATUSES = frozenset({"cancelled", "failed", "archived"})


def discard_replaceable(repo, existing: dict) -> None:
    """Delete a replaceable pipeline (and its S3 event tracker) so a new one
    can take over its source. Shared by the SQL and DynamoDB repos."""
    import logging
    log = logging.getLogger(__name__)
    pid = existing["id"]
    location = existing.get("source_location", "")
    if location and existing.get("migration_type") in (
            "incremental", "morph", "add_files"):
        try:
            from ..tracking import TrackingManager
            TrackingManager().destroy_tracker(pid, location)
        except Exception as e:
            log.warning("Failed to destroy tracker for pipeline %s: %s",
                        pid[:8], e)
    log.info("Replacing %s pipeline %s for %s.%s",
             existing.get("status"), pid[:8],
             existing.get("source_database"), existing.get("source_table"))
    repo.delete(pid)

# pipeline_id -> expected status, per thread. Set by the reconcile loop around a
# single pipeline's reconcile so every status write it makes is compare-and-set
# against the status the reconcile started from.
_local = threading.local()


def _expectations() -> dict:
    exp = getattr(_local, "expected", None)
    if exp is None:
        exp = _local.expected = {}
    return exp


@contextmanager
def expect_status(pipeline_id: str, status: str):
    """Make status writes for `pipeline_id` on this thread compare-and-set.

    Writes inside the block only succeed while the stored status equals the
    tracked expectation. After each successful write the expectation moves to
    the new status, so a reconcile can still make several transitions in a row.
    """
    exp = _expectations()
    previous = exp.get(pipeline_id)
    exp[pipeline_id] = status
    try:
        yield
    finally:
        if previous is None:
            exp.pop(pipeline_id, None)
        else:
            exp[pipeline_id] = previous


def expected_status(pipeline_id: str):
    """The status this thread expects for `pipeline_id`, or None."""
    return _expectations().get(pipeline_id)


def record_write(pipeline_id: str, status: str) -> None:
    """Advance this thread's expectation after a successful status write."""
    exp = _expectations()
    if pipeline_id in exp:
        exp[pipeline_id] = status
