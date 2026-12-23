from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import MagicMock, PropertyMock, patch
from uuid import uuid4

import pandas as pd
import pytest
from lamindb_setup.io import (
    _export_full_table,
    _extra_space_warning,
    _fetch_space_rows,
    _get_registries,
    _resolve_export_space_ids,
    compare_record_counts,
    count_instance_records,
    export_db,
    import_db,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from pathlib import Path


@pytest.fixture(scope="session")
def simple_instance():
    import lamindb_setup as ln_setup

    ln_setup.init(storage="./testdb", modules="bionty,pertdb")
    yield
    ln_setup.delete("testdb", force=True)


@pytest.fixture
def cleanup_export_dir(tmp_path) -> Generator[Path, None, None]:
    output_dir = tmp_path / "test_export"
    yield output_dir


def test_get_registries_lamindb(simple_instance: Callable):
    registries = _get_registries("lamindb")

    assert "Artifact" in registries
    assert "Collection" in registries
    assert "Run" in registries
    assert "Transform" in registries
    assert "Record" in registries

    assert "SQLRecord" not in registries


def test_get_registries_bionty(simple_instance: Callable):
    registries = _get_registries("bionty")

    assert "Gene" in registries
    assert "Protein" in registries
    assert "CellType" in registries
    # ... and a few more
    assert len(registries) > 0


def test_exportdb_creates_directory(
    simple_instance: Callable, cleanup_export_dir: Path
):
    export_db(
        module_names=["lamindb"],
        output_dir=cleanup_export_dir,
    )

    assert cleanup_export_dir.exists()
    assert cleanup_export_dir.is_dir()


def test_exportdb_exports_parquet_files(
    simple_instance: Callable, cleanup_export_dir: Path
):
    export_db(
        module_names=["lamindb"],
        output_dir=cleanup_export_dir,
    )

    parquet_files = list(cleanup_export_dir.glob("*.parquet"))
    assert len(parquet_files) > 0

    for file in parquet_files:
        df = pd.read_parquet(file)
        assert isinstance(df, pd.DataFrame)


def test_exportdb_multiple_modules(simple_instance: Callable, cleanup_export_dir: Path):
    import bionty as bt
    import lamindb as ln

    artifact = ln.Artifact.from_dataframe(
        pd.DataFrame({"col": [1, 2, 3]}), key="test_artifact.parquet"
    ).save()
    gene = bt.Gene.from_source(symbol="TCF7", organism="human").save()
    artifact.genes.add(gene)
    feature = ln.Feature(name="temperature", dtype=int).save()
    artifact.features.add_values({"temperature": 10})

    export_db(
        module_names=["lamindb", "bionty"],
        output_dir=cleanup_export_dir,
    )

    lamindb_files = list(cleanup_export_dir.glob("lamindb_*.parquet"))
    bionty_files = list(cleanup_export_dir.glob("bionty_*.parquet"))

    assert len(lamindb_files) > 0
    assert len(bionty_files) > 0

    gene_df = pd.read_parquet(cleanup_export_dir / "bionty_gene.parquet")
    assert "TCF7" in gene_df["symbol"].values

    jsonvalue_df = pd.read_parquet(cleanup_export_dir / "lamindb_jsonvalue.parquet")
    assert len(jsonvalue_df) == 1
    assert jsonvalue_df.iloc[0]["feature_id"] == feature.id
    assert jsonvalue_df.iloc[0]["value"] == "10"

    artifact_df = pd.read_parquet(cleanup_export_dir / "lamindb_artifact.parquet")
    assert artifact.uid in artifact_df["uid"].values

    link_df = pd.read_parquet(cleanup_export_dir / "bionty_artifactgene.parquet")
    assert (
        len(
            link_df[
                (link_df["artifact_id"] == artifact.id)
                & (link_df["gene_id"] == gene.id)
            ]
        )
        == 1
    )

    artifact.delete(permanent=True)
    gene.delete(permanent=True)
    feature.delete(permanent=True)


def test_exportdb_default_module(simple_instance: Callable, cleanup_export_dir: Path):
    export_db(output_dir=cleanup_export_dir)

    lamindb_files = list(cleanup_export_dir.glob("lamindb_*.parquet"))
    assert len(lamindb_files) > 0


def test_exportdb_exports_link_tables(
    simple_instance: Callable, cleanup_export_dir: Path
):
    export_db(module_names=["lamindb"], output_dir=cleanup_export_dir)

    parquet_files = [f.name for f in cleanup_export_dir.glob("*.parquet")]
    link_tables = [f for f in parquet_files if "_" in f and "artifact" in f.lower()]

    assert len(link_tables) > 0


def test_exportdb_handles_mixed_null_and_string_values(
    simple_instance: Callable, cleanup_export_dir: Path
):
    import bionty as bt
    import lamindb_setup as ln_setup

    organism = bt.Organism.get(name="human")

    # Create one gene with ncbi_gene_ids populated
    gene1 = bt.Gene(
        symbol="GENE1",
        ensembl_gene_id="ENSG00000001",
        ncbi_gene_ids="12345,67890",  # String value
        organism=organism,
        source_id=1,
        created_by_id=ln_setup.settings.user.id,
    ).save()

    # Create one gene with ncbi_gene_ids NULL
    gene2 = bt.Gene(
        symbol="GENE2",
        ensembl_gene_id="ENSG00000002",
        ncbi_gene_ids=None,  # NULL value
        organism=organism,
        source_id=1,
        created_by_id=ln_setup.settings.user.id,
    ).save()

    # This would crash with ArrowTypeError without keep_default_na=False
    export_db(module_names=["bionty"], output_dir=cleanup_export_dir)

    gene1.delete(permanent=True)
    gene2.delete(permanent=True)


def _uids(frame: pd.DataFrame) -> set[str]:
    return set(frame["uid"].astype(str))


def test_exportdb_limits_rows_to_all_space(
    simple_instance: Callable, cleanup_export_dir: Path
):
    import lamindb as ln
    from lamindb.models import ULabelBlock

    suffix = uuid4().hex[:8]
    space = ln.Space(name=f"Restricted-{suffix}").save()
    public = ln.ULabel(name=f"public-{suffix}").save()
    private = ln.ULabel(name=f"private-{suffix}", space=space).save()
    secret_branch = ln.Branch(name=f"secret-{suffix}", space=space).save()
    public_block = ULabelBlock(
        ulabel=public, content=f"public-note-{suffix}", kind="comment"
    ).save()
    private_block = ULabelBlock(
        ulabel=private, content=f"secret-note-{suffix}", kind="comment"
    ).save()

    try:
        default_counts = count_instance_records()
        included_counts = count_instance_records(space=space)
        assert included_counts["lamindb.ULabel"] == default_counts["lamindb.ULabel"] + 1

        assert _resolve_export_space_ids(space) == [1, space.id]
        assert _resolve_export_space_ids(space.id) == [1, space.id]
        assert _resolve_export_space_ids(space.uid) == [1, space.id]
        assert _resolve_export_space_ids(space.name.lower()) == [1, space.id]
        assert _resolve_export_space_ids([1, space.uid, space.name]) == [1, space.id]
        with pytest.raises(ValueError, match="not found"):
            _resolve_export_space_ids(f"missing-{suffix}")

        warning = _extra_space_warning(
            [1],
            [(1, "a" * 12, "all"), (space.id, space.uid, space.name)],
        )
        assert warning is not None
        assert space.name in warning
        assert "space_id=1" in warning

        with patch("lamindb_setup.logger.warning") as mocked_warning:
            export_db(module_names=["lamindb"], output_dir=cleanup_export_dir)
        messages = [str(call.args[0]) for call in mocked_warning.call_args_list]
        assert any(space.name in message for message in messages)

        labels = pd.read_parquet(cleanup_export_dir / "lamindb_ulabel.parquet")
        assert public.uid in _uids(labels)
        assert private.uid not in _uids(labels)
        assert labels["space_id"].astype(int).eq(1).all()

        branches = pd.read_parquet(cleanup_export_dir / "lamindb_branch.parquet")
        assert secret_branch.uid not in _uids(branches)
        assert "main" in set(branches["name"].astype(str))

        spaces = pd.read_parquet(cleanup_export_dir / "lamindb_space.parquet")
        assert space.uid not in _uids(spaces)
        assert "all" in set(spaces["name"].astype(str))

        blocks = pd.read_parquet(cleanup_export_dir / "lamindb_ulabelblock.parquet")
        contents = set(blocks["content"].astype(str))
        assert f"public-note-{suffix}" in contents
        assert f"secret-note-{suffix}" not in contents

        users = pd.read_parquet(cleanup_export_dir / "lamindb_user.parquet")
        assert len(users) > 0

        included_dir = cleanup_export_dir / "with-restricted"
        export_db(
            module_names=["lamindb"],
            output_dir=included_dir,
            space=space.uid,
        )
        included_labels = pd.read_parquet(included_dir / "lamindb_ulabel.parquet")
        assert public.uid in _uids(included_labels)
        assert private.uid in _uids(included_labels)
        included_spaces = pd.read_parquet(included_dir / "lamindb_space.parquet")
        assert space.uid in _uids(included_spaces)
        included_blocks = pd.read_parquet(included_dir / "lamindb_ulabelblock.parquet")
        assert f"secret-note-{suffix}" in set(included_blocks["content"].astype(str))

        included_warning = _extra_space_warning(
            [1, space.id],
            [(1, "a" * 12, "all"), (space.id, space.uid, space.name)],
        )
        assert included_warning is not None
        assert "included additional spaces" in included_warning
        assert space.name in included_warning
    finally:
        private_block.delete(permanent=True)
        public_block.delete(permanent=True)
        private.delete(permanent=True)
        public.delete(permanent=True)
        secret_branch.delete(permanent=True)
        space.delete(permanent=True)


def test_export_space_argument_errors(simple_instance: Callable):
    import lamindb as ln

    with pytest.raises(TypeError, match="space id, uid, name"):
        _resolve_export_space_ids(True)
    with pytest.raises(TypeError, match="space id, uid, name"):
        _resolve_export_space_ids(1.5)
    with pytest.raises(TypeError, match="space id, uid, name"):
        _resolve_export_space_ids([True])
    with pytest.raises(TypeError, match="space id, uid, name"):
        _resolve_export_space_ids([object()])
    with pytest.raises(ValueError, match="not saved"):
        _resolve_export_space_ids(ln.Space(name=f"unsaved-{uuid4().hex[:8]}"))
    with pytest.raises(ValueError, match="unknown space id"):
        _resolve_export_space_ids(999_999)
    with pytest.raises(ValueError, match="not found"):
        _resolve_export_space_ids("missing-space", rows=[])


def test_fetch_space_rows_handles_database_error(simple_instance: Callable):
    from django.db.utils import DatabaseError

    with patch("django.db.connection.cursor", side_effect=DatabaseError("missing")):
        assert _fetch_space_rows() == []


def test_compare_record_counts_reports_mismatches():
    original = {"lamindb.ULabel": 3, "lamindb.Artifact": 4}
    clone = {"lamindb.ULabel": 4, "lamindb.Record": 5}

    assert (
        compare_record_counts(original, {"lamindb.ULabel": 3, "lamindb.Artifact": 5})
        == {}
    )
    assert compare_record_counts(original, clone) == {
        "lamindb.Artifact": (4, 0),
        "lamindb.Record": (0, 5),
    }


def test_count_instance_records_handles_query_errors(simple_instance: Callable):
    from django.db import OperationalError

    with patch(
        "lamindb_setup.io._export_where", side_effect=OperationalError("no such table")
    ):
        counts = count_instance_records()

    assert counts
    assert set(counts.values()) == {0}


def test_exportdb_writes_chunked_tables(
    simple_instance: Callable, cleanup_export_dir: Path
):
    import lamindb as ln

    suffix = uuid4().hex[:8]
    first = ln.ULabel(name=f"chunk-a-{suffix}").save()
    second = ln.ULabel(name=f"chunk-b-{suffix}").save()
    try:
        export_db(
            module_names=["lamindb"],
            output_dir=cleanup_export_dir,
            chunk_size=1,
        )
        labels = pd.read_parquet(cleanup_export_dir / "lamindb_ulabel.parquet")
        assert first.uid in set(labels["uid"].astype(str))
        assert second.uid in set(labels["uid"].astype(str))
        assert not list(cleanup_export_dir.glob("*_chunk_*.parquet"))
    finally:
        first.delete(permanent=True)
        second.delete(permanent=True)


def test_export_full_table_postgresql_filters_spaces(
    simple_instance: Callable, cleanup_export_dir: Path
):
    import lamindb_setup as ln_setup

    cleanup_export_dir.mkdir(parents=True, exist_ok=True)
    csv_bytes = b"id,uid,name\n1,aaaaaaaaaaaa,all\n"

    copy_cm = MagicMock()
    copy_cm.__enter__.return_value = [csv_bytes]
    copy_cm.__exit__.return_value = False
    cursor = MagicMock()
    cursor.copy.return_value = copy_cm
    cursor_cm = MagicMock()
    cursor_cm.__enter__.return_value = cursor
    cursor_cm.__exit__.return_value = False

    with (
        patch.object(
            type(ln_setup.settings.instance),
            "dialect",
            new_callable=PropertyMock,
            return_value="postgresql",
        ),
        patch("django.db.connection.cursor", return_value=cursor_cm),
        patch("lamindb_setup.io.transaction.atomic"),
    ):
        _export_full_table(("lamindb", "Space", None), cleanup_export_dir, 500_000, [1])
        _export_full_table(("lamindb", "User", None), cleanup_export_dir, 500_000, [1])

    copy_sql = [call.args[0] for call in cursor.copy.call_args_list]
    assert any("WHERE" in sql for sql in copy_sql)
    assert any("WHERE" not in sql for sql in copy_sql)
    assert (cleanup_export_dir / "lamindb_space.parquet").exists()
    assert (cleanup_export_dir / "lamindb_user.parquet").exists()


def test_import_db_from_parquet(simple_instance: Callable, tmp_path: Path):
    """Tests imports of a parquet file.

    Implicitly also tests whether `import_db` can deal with FK constraints.
    """
    import bionty as bt
    import lamindb as ln
    import lamindb_setup as ln_setup

    export_dir = tmp_path / "export"
    export_dir.mkdir()

    artifact_data = pd.DataFrame(
        {
            "id": [888],
            "uid": ["test_artifact_uid"],
            "key": ["test_key"],
            "_key_is_virtual": [False],
            "_overwrite_versions": [False],
            "description": ["Test artifact"],
            "suffix": [".txt"],
            "kind": ["dataset"],
            "size": [1024],
            "hash": ["testhash123"],
            "is_latest": [True],
            "is_locked": [False],
            "storage_id": [1],
            "created_by_id": [ln_setup.settings.user.id],
            "created_at": [pd.Timestamp.now()],
            "updated_at": [pd.Timestamp.now()],
        }
    )
    artifact_data.to_parquet(export_dir / "lamindb_artifact.parquet", index=False)

    gene_data = pd.DataFrame(
        {
            "id": [999],
            "uid": ["test_uid_999"],
            "symbol": ["TESTGENE"],
            "ensembl_gene_id": ["ENSG00000999"],
            "ncbi_gene_ids": [None],
            "biotype": ["protein_coding"],
            "description": ["Test gene for import"],
            "synonyms": [None],
            "organism_id": [1],
            "source_id": [1],
            "created_by_id": [ln_setup.settings.user.id],
            "created_at": [pd.Timestamp.now()],
            "updated_at": [pd.Timestamp.now()],
        }
    )
    gene_data.to_parquet(export_dir / "bionty_gene.parquet", index=False)

    link_data = pd.DataFrame(
        {
            "id": [1],
            "artifact_id": [888],
            "gene_id": [999],
            "feature_id": [None],
            "created_at": [pd.Timestamp.now()],
            "created_by_id": [ln_setup.settings.user.id],
            "run_id": [None],
        }
    )
    link_data.to_parquet(export_dir / "bionty_artifactgene.parquet", index=False)

    import_db(
        input_dir=export_dir,
        module_names=["lamindb", "bionty"],
        if_exists="append",
    )

    # gene and artifact should exist after the import
    imported_gene = bt.Gene.get(id=999)
    assert imported_gene.symbol == "TESTGENE"
    assert imported_gene.ensembl_gene_id == "ENSG00000999"
    imported_artifact = ln.Artifact.get(id=888)
    assert imported_artifact.key == "test_key"
    assert imported_artifact.genes.count() == 1

    # they should also be linked
    linked_gene = imported_artifact.genes.first()
    assert linked_gene.id == 999
    assert linked_gene.symbol == "TESTGENE"

    # Verify PRIMARY KEY constraint is preserved for "append" mode that we used here
    from django.db import connection

    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='lamindb_artifact'"
        )
        create_stmt = cursor.fetchone()[0]
        assert "PRIMARY KEY" in create_stmt


def test_import_db_converts_boolean_strings(simple_instance: Callable, tmp_path: Path):
    import lamindb as ln
    import lamindb_setup as ln_setup

    export_dir = tmp_path / "export"
    export_dir.mkdir()

    artifact_data = pd.DataFrame(
        {
            "id": [777],
            "uid": ["test_bool_uid"],
            "key": ["test_bool_key"],
            "_key_is_virtual": ["t"],
            "_overwrite_versions": ["f"],
            "description": ["Test boolean conversion"],
            "suffix": [".txt"],
            "kind": ["dataset"],
            "size": [1024],
            "hash": ["testhash456"],
            "is_latest": ["t"],
            "is_locked": ["f"],
            "storage_id": [1],
            "created_by_id": [ln_setup.settings.user.id],
            "created_at": [pd.Timestamp.now()],
            "updated_at": [pd.Timestamp.now()],
        }
    )
    artifact_data.to_parquet(export_dir / "lamindb_artifact.parquet", index=False)

    import_db(input_dir=export_dir, module_names=["lamindb"], if_exists="append")

    imported = ln.Artifact.get(id=777)
    assert imported._key_is_virtual is True
    assert imported._overwrite_versions is False
    assert imported.is_latest is True
    assert imported.is_locked is False


def test_import_db_converts_empty_strings_to_none(
    simple_instance: Callable, tmp_path: Path
):
    import lamindb as ln
    import lamindb_setup as ln_setup

    export_dir = tmp_path / "export"
    export_dir.mkdir()

    artifact_data = pd.DataFrame(
        {
            "id": [666],
            "uid": ["test_empty_str_uid"],
            "key": ["test_empty_str_key"],
            "_key_is_virtual": ["f"],
            "_overwrite_versions": ["f"],
            "_real_key": [""],
            "description": [""],
            "suffix": [".txt"],
            "kind": ["dataset"],
            "size": [1024],
            "hash": ["testhash789"],
            "is_latest": ["t"],
            "is_locked": ["f"],
            "storage_id": [1],
            "created_by_id": [ln_setup.settings.user.id],
            "created_at": [pd.Timestamp.now()],
            "updated_at": [pd.Timestamp.now()],
        }
    )
    artifact_data.to_parquet(export_dir / "lamindb_artifact.parquet", index=False)

    import_db(input_dir=export_dir, module_names=["lamindb"], if_exists="append")

    imported = ln.Artifact.get(id=666)
    assert imported._real_key is None
    assert imported.description is None


def test_import_db_converts_numeric_strings(simple_instance: Callable, tmp_path: Path):
    import lamindb as ln
    import lamindb_setup as ln_setup

    export_dir = tmp_path / "export"
    export_dir.mkdir()

    artifact_data = pd.DataFrame(
        {
            "id": ["555"],
            "uid": ["test_numeric_uid"],
            "key": ["test_numeric_key"],
            "_key_is_virtual": ["f"],
            "_overwrite_versions": ["f"],
            "description": ["Test numeric conversion"],
            "suffix": [".txt"],
            "kind": ["dataset"],
            "size": ["2048"],
            "hash": ["testhash999"],
            "is_latest": ["t"],
            "is_locked": ["f"],
            "storage_id": ["1"],
            "created_by_id": [str(ln_setup.settings.user.id)],
            "created_at": [pd.Timestamp.now()],
            "updated_at": [pd.Timestamp.now()],
        }
    )
    artifact_data.to_parquet(export_dir / "lamindb_artifact.parquet", index=False)

    import_db(input_dir=export_dir, module_names=["lamindb"], if_exists="append")

    imported = ln.Artifact.get(id=555)
    assert isinstance(imported.size, int)
    assert imported.size == 2048
