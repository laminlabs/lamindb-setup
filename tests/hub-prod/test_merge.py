"""Tests for ln.setup.merge."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import lamindb as ln
import pytest


@pytest.fixture
def merge_request(tmp_path):
    """A branch in review whose artifact revises the latest version on main."""
    from django.db import connections

    main = ln.Branch.get(name="main")
    source = ln.Branch(name="test_merge_failure_source")
    source.status = "review"
    source.save()
    records = []
    for version, branch in enumerate([main, source]):
        path = tmp_path / f"v{version}.txt"
        path.write_text(f"version {version}")
        records.append(
            ln.Artifact(
                path,
                key="test-merge-failure.txt",
                revises=records[0] if records else None,
                branch=branch,
            ).save()
        )
    records += [
        ln.ULabel(name=f"test_merge_failure_{i}", branch=source).save()
        for i in range(2)
    ]
    main_artifact, *source_records = records

    def read_state():
        """Return the moved rows, latest versions on main, and source status."""
        with (
            closing(connections.create_connection("default")) as connection,
            connection.cursor() as cursor,
        ):
            moved = 0
            for record in source_records:
                table = connection.ops.quote_name(record._meta.db_table)
                cursor.execute(
                    f"SELECT branch_id FROM {table} WHERE id = %s", [record.id]
                )
                moved += cursor.fetchone()[0] == main.id
            cursor.execute(
                "SELECT count(*) FROM lamindb_artifact "
                "WHERE branch_id = %s AND is_latest AND uid LIKE %s",
                [main.id, f"{main_artifact.stem_uid}%"],
            )
            latest = cursor.fetchone()[0]
            cursor.execute(
                "SELECT _status_code FROM lamindb_branch WHERE id = %s", [source.id]
            )
            return moved, latest, cursor.fetchone()[0]

    try:
        yield source, main, main_artifact, source_records, read_state
    finally:
        for record in reversed(records):
            record.refresh_from_db()
            record.delete(permanent=True)
        source.delete(permanent=True)


@pytest.fixture
def reject_update():
    """Make the database reject updates that give a row the described values."""
    from django.db import connection

    undo = []

    def reject(table, condition):
        if connection.vendor == "postgresql":
            create = (
                f"ALTER TABLE {table} ADD CONSTRAINT reject_update "
                f"CHECK (NOT ({condition.format(new='')}))"
            )
            undo.append(f"ALTER TABLE {table} DROP CONSTRAINT reject_update")
        else:
            create = (
                f"CREATE TRIGGER reject_update BEFORE UPDATE ON {table} "
                f"WHEN {condition.format(new='NEW.')} "
                "BEGIN SELECT RAISE(ABORT, 'reject_update'); END"
            )
            undo.append("DROP TRIGGER reject_update")
        with connection.cursor() as cursor:
            cursor.execute(create)

    yield reject
    with connection.cursor() as cursor:
        for statement in undo:
            cursor.execute(statement)


@pytest.mark.parametrize("step", ["move", "reconcile", "status"])
def test_failed_merge_changes_nothing(merge_request, reject_update, step):
    from django.db import IntegrityError

    source, main, main_artifact, source_records, read_state = merge_request
    if step == "move":
        reject_update(
            "lamindb_artifact",
            f"{{new}}id = {source_records[0].id} AND {{new}}branch_id = {main.id}",
        )
    elif step == "reconcile":
        reject_update(
            "lamindb_artifact",
            f"{{new}}id = {main_artifact.id} AND NOT {{new}}is_latest",
        )
    else:
        reject_update(
            "lamindb_branch", f"{{new}}id = {source.id} AND {{new}}_status_code = -1"
        )

    with pytest.raises(IntegrityError, match="reject_update"):
        ln.setup.merge(source, target=main)

    assert read_state() == (0, 1, 2)
    assert source.status == "review"


def test_merge_leaves_commit_to_enclosing_transaction(merge_request):
    from django.db import transaction

    source, main, _, _, read_state = merge_request

    with transaction.atomic():
        ln.setup.merge(source, target=main)
        transaction.set_rollback(True)

    assert read_state() == (0, 1, 2)


@pytest.mark.parametrize("first_target", ["main", "source of the second merge"])
def test_concurrent_merges_wait_for_each_other(first_target):
    from django.db import OperationalError, connection, transaction

    if connection.vendor != "postgresql":
        pytest.skip("SQLite allows one writer at a time")

    main = ln.Branch.get(name="main")
    branches, versions = [], []
    for i in range(2):
        branches.append(ln.Branch(name=f"test_concurrent_merge_{i}").save())
        versions.append(
            ln.Transform(
                key="test-concurrent-merge",
                revises=versions[0] if versions else None,
                source_code=f"version {i}",
                kind="pipeline",
                branch=branches[i],
            ).save()
        )

    def merge_second_branch():
        # Django gives this thread its own connection.
        with closing(connection), connection.cursor() as cursor:
            cursor.execute("SET lock_timeout = '100ms'")
            ln.setup.merge(branches[1], target=main)

    with ThreadPoolExecutor() as pool, transaction.atomic():
        ln.setup.merge(
            branches[0], target=main if first_target == "main" else branches[1]
        )
        with pytest.raises(OperationalError, match="lock timeout"):
            pool.submit(merge_second_branch).result()
    ln.setup.merge(branches[1], target=main)

    family = ln.Transform.objects.filter(key="test-concurrent-merge", branch=main)
    assert family.count() == 2
    assert family.get(is_latest=True) == versions[1]

    for version in reversed(versions):
        version.refresh_from_db()
        version.delete(permanent=True)
    for branch in branches:
        branch.delete(permanent=True)


def test_merge_branch_into_main():
    """Merge a branch into main: create branch, add ULabel, switch to main, merge."""
    branch = ln.Branch(name="test_merge_branch").save()
    assert branch.status == "standalone"
    ln.setup.switch(branch.name)
    assert ln.setup.settings.branch == branch
    assert ln.setup.settings.branch.name == "test_merge_branch"

    ulabel = ln.ULabel(name="test_merge_record").save()
    assert ulabel.branch == branch
    assert ulabel.created_on == branch  # created_on set to creation branch

    ln.setup.switch("main")
    assert ln.setup.settings.branch.name == "main"
    assert ln.setup.settings.branch.status == "standalone"
    assert ln.ULabel.filter(name="test_merge_record").count() == 0

    ln.setup.merge("test_merge_branch")
    assert ln.ULabel.filter(name="test_merge_record").count() == 1
    ulabel = ln.ULabel.get(name="test_merge_record")
    assert ulabel.branch.name == "main"
    # created_on still points to the branch on which the record was created
    assert ulabel.created_on == branch
    assert ulabel.created_on.name == "test_merge_branch"
    # merged branch has status "merged"
    branch.refresh_from_db()
    assert branch.status == "merged"
    # this is a merge call to check that branch.describe() works because it
    # has a custom describe method
    branch.describe(return_str=True)

    # Clean up
    ulabel.delete(permanent=True)
    branch.delete(permanent=True)
    ln.setup.switch("main")


def test_merge_without_switch_via_explicit_target():
    main_branch = ln.Branch.get(name="main")
    source_branch = ln.Branch(name="test_merge_explicit_target_source").save()
    ln.setup.switch(source_branch.name)
    ulabel = ln.ULabel(name="test_merge_explicit_target_record").save()
    assert ln.setup.settings.branch.name == source_branch.name
    assert ulabel.branch == source_branch

    ln.setup.merge(source_branch.name, target=main_branch.name)

    ulabel.refresh_from_db()
    assert ln.setup.settings.branch.name == source_branch.name
    assert ulabel.branch.name == main_branch.name
    assert ulabel.created_on == source_branch

    ulabel.delete(permanent=True)
    source_branch.delete(permanent=True)
    ln.setup.switch(main_branch.name)


def test_merge_with_branch_objects():
    main_branch = ln.Branch.get(name="main")
    source_branch = ln.Branch(name="test_merge_target_object_source").save()
    ln.setup.switch(source_branch.name)
    ulabel = ln.ULabel(name="test_merge_target_object_record").save()
    assert ulabel.branch == source_branch

    ln.setup.merge(source_branch, target=main_branch)

    ulabel.refresh_from_db()
    assert ulabel.branch == main_branch
    assert ulabel.created_on == source_branch

    ulabel.delete(permanent=True)
    source_branch.delete(permanent=True)
    ln.setup.switch(main_branch.name)


def test_branch_status_values():
    """Branch status maps codes onto standalone/draft/review/merged/closed."""
    main_branch = ln.Branch.get(name="main")
    assert main_branch.status == "standalone"
    archive_branch = ln.Branch.get(name="archive")
    assert archive_branch.status == "standalone"
    trash_branch = ln.Branch.get(name="trash")
    assert trash_branch.status == "standalone"
    # User-created branch is standalone by default.
    branch = ln.Branch(name="test_status_branch").save()
    assert branch.status == "standalone"
    branch.status = "draft"
    branch.save()
    branch.refresh_from_db()
    assert branch.status == "draft"
    branch.status = "review"
    branch.save()
    branch.refresh_from_db()
    assert branch.status == "review"
    branch.status = "closed"
    branch.save()
    branch.refresh_from_db()
    assert branch.status == "closed"
    branch.delete(permanent=True)


def test_draft_review_and_close_merge_request_status():
    branch = ln.Branch(name="test_mr_draft_review_close").save()
    assert branch.status == "standalone"

    branch.status = "draft"
    branch.save()
    branch.refresh_from_db()
    assert branch.status == "draft"

    branch.status = "review"
    branch.save()
    branch.refresh_from_db()
    assert branch.status == "review"

    branch.status = "closed"
    branch.save()
    branch.refresh_from_db()
    assert branch.status == "closed"

    branch.delete(permanent=True)


def test_merge_nonexistent_branch_raises():
    """Merge a non-existent branch raises ObjectDoesNotExist."""
    with pytest.raises(ln.errors.ObjectDoesNotExist) as exc_info:
        ln.setup.merge("nonexistent_branch_xyz")
    assert "not found" in str(exc_info.value).lower()


def test_merge_nonexistent_target_branch_raises():
    source_branch = ln.Branch(name="test_merge_target_not_found_source").save()
    with pytest.raises(ln.errors.ObjectDoesNotExist) as exc_info:
        ln.setup.merge(source_branch.name, target="nonexistent_target_branch_xyz")
    assert "not found" in str(exc_info.value).lower()
    source_branch.delete(permanent=True)


def test_merge_reconciles_is_latest_for_versioned_records():
    main_branch = ln.Branch.get(name="main")
    ln.setup.switch(main_branch.name)

    transform_v1 = ln.Transform(
        key="test-merge-is-latest",
        source_code="main-v1",
        kind="pipeline",
    ).save()
    branch = ln.Branch(name="test_merge_latest_branch").save()
    ln.setup.switch(branch.name)
    transform_v2 = ln.Transform(
        key="test-merge-is-latest",
        revises=transform_v1,
        source_code="feature-v2",
        kind="pipeline",
    ).save()
    transform_v1.refresh_from_db()
    assert transform_v1.is_latest
    assert transform_v2.is_latest

    ln.setup.switch(main_branch.name)
    ln.setup.merge(branch.name)

    family = ln.Transform.objects.filter(
        uid__startswith=transform_v1.uid[:-4], branch_id=1
    )
    assert family.filter(is_latest=True).count() == 1
    assert family.get(is_latest=True).uid == transform_v2.uid

    for record in family:
        record.delete(permanent=True)
    branch.delete(permanent=True)


def test_merge_updates_recordblock_branch():
    main_branch = ln.Branch.get(name="main")
    ln.setup.switch(main_branch.name)

    source_branch = ln.Branch(name="test_merge_recordblock_branch").save()
    ln.setup.switch(source_branch.name)
    record = ln.Record(name="recordblock-merge-record").save()
    block = ln.models.RecordBlock(
        record=record,
        content="recordblock merge content",
        kind="readme",
        branch=source_branch,
        created_on=source_branch,
    ).save()
    assert block.branch == source_branch
    assert block.created_on == source_branch

    ln.setup.switch(main_branch.name)
    ln.setup.merge(source_branch.name)

    block.refresh_from_db()
    assert block.branch.name == "main"
    assert block.created_on == source_branch

    record.delete(permanent=True)
    source_branch.delete(permanent=True)


def test_merge_with_identical_source_and_target_is_noop():
    source_branch = ln.Branch(name="test_merge_explicit_self_target").save()
    ln.setup.switch(source_branch.name)
    ulabel = ln.ULabel(name="test_merge_explicit_self_target_record").save()

    ln.setup.merge(source_branch.name, target=source_branch.name)

    ulabel.refresh_from_db()
    source_branch.refresh_from_db()
    assert ulabel.branch == source_branch
    assert ulabel.created_on == source_branch
    assert source_branch.status == "standalone"

    ulabel.delete(permanent=True)
    source_branch.delete(permanent=True)
    ln.setup.switch("main")
