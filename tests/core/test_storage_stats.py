from __future__ import annotations

from unittest.mock import Mock

import pytest
from lamindb_setup.core._aws_options import HOSTED_REGIONS
from lamindb_setup.core._settings_storage import get_storage_region
from lamindb_setup.core.upath import (
    UPath,
    compute_file_tree,
    get_stat_dir_cloud,
    get_stat_file_cloud,
)


def test_get_stat_file_cloud_aws():
    string_path = "s3://bionty-assets/df_all__ncbitaxon__2023-06-20__Organism.parquet"
    path = UPath(string_path, anon=True)
    size, hash, hash_type = get_stat_file_cloud(path.stat().as_info(), "s3")
    assert hash == "zQxieeCkNGNJWhPl3OfM8A"
    assert hash_type == "md5-5"
    assert size == 78148228


def test_get_stat_file_cloud_gcp():
    string_path = "gs://rxrx1-europe-west4/images/test/HEPG2-08/Plate1/B02_s1_w1.png"
    path = UPath(string_path)
    stat = path.stat().as_info()

    size, hash, hash_type = get_stat_file_cloud(stat, "gs")  # has md5 hash
    assert hash == "foEgLjmuUHO62CazxN97rA"
    assert hash_type == "md5"
    assert size == 65122

    size, hash, hash_type = get_stat_file_cloud(stat, "gs", accessor="etag")
    assert hash == "U0nhcxsfh69UcNZ9ITiWhA"
    assert hash_type == "md5-etag"
    assert size == 65122


def test_get_stat_file_cloud_hf():
    string_path = "hf://datasets/Koncopd/lamindb-test/anndata/pbmc68k_test.h5ad"
    path = UPath(string_path)
    size, hash, hash_type = get_stat_file_cloud(path.stat().as_info(), "hf")
    assert hash == "zY4nvir5FtTHY2f0GKn9Ac"
    assert hash_type == "sha1"
    assert size == 267036


def test_get_stat_file_cloud_http():
    string_path = "https://raw.githubusercontent.com/laminlabs/lamindb-setup/refs/heads/main/LICENSE"
    path = UPath(string_path)
    size, hash, hash_type = get_stat_file_cloud(path.stat().as_info(), "https")
    assert hash == "DnlxYbc1JtnILT50zs1HJw"
    assert hash_type == "md5-etag"
    assert size == 11324

    path = UPath("https://zenodo.org/records/16375073/files/spindr_full.zip")
    size, hash, hash_type = get_stat_file_cloud(path.stat().as_info(), "https")
    assert hash == "GFnauD4xmB89EY0YSCvpHw"
    assert hash_type == "md5-etag"
    assert size == 3827866663

    # no ETag
    assert get_stat_file_cloud({"size": 16}, "https") == (16, None, None)


def test_get_stat_dir_cloud_aws():
    string_path = "s3://lamindata/iris_studies/study0_raw_images"
    path = UPath(string_path, anon=True)
    _, n_files_file_tree = compute_file_tree(path)
    size, hash, hash_type, n_files = get_stat_dir_cloud(path)
    assert n_files == n_files_file_tree
    assert hash == "b4mOx8qRVGKmI2-4tw2WCw"
    assert hash_type == "md5-d"
    assert size == 658465
    assert n_files == 51


def test_get_stat_dir_cloud_md5_gcp():
    string_path = "gs://rxrx1-europe-west4/images/test/HEPG2-08"
    path = UPath(string_path)
    size, hash, hash_type, n_files = get_stat_dir_cloud(path)
    assert n_files == 14772
    assert hash == "91wp4sNOCUyeK7kOEz3MiQ"
    assert hash_type == "md5-d"
    assert size == 994441606


def test_get_stat_dir_cloud_md5_etag_mix_gcp():
    string_path = "gs://arc-institute-virtual-cell-atlas/scbasecount/2026-01-12/star_references/Macaca_mulatta/MMUL-10"
    path = UPath(string_path)
    size, hash, hash_type, n_files = get_stat_dir_cloud(path)
    assert n_files == 16
    assert hash == "Fjx0d6ZUx2e6ZMOUFJF0pw"
    assert hash_type == "md5-d"
    assert size == 29900066409


def test_get_stat_dir_cloud_hf():
    string_path = "hf://datasets/Koncopd/lamindb-test@main/sharded_parquet"
    path = UPath(string_path)
    size, hash, hash_type, n_files = get_stat_dir_cloud(path)
    assert n_files == 11
    assert hash == "YgK4yrGwOzZgTejMxR7Gnw"
    assert hash_type == "md5-d"
    assert size == 42767


@pytest.mark.parametrize("protocol", ["s3", "gs", "memory"])
@pytest.mark.parametrize(
    ("entries", "expected_n_files"),
    [
        (
            [
                ("bucket/folder/", 0),
                ("bucket/folder/nested/", 0),
                ("bucket/folder/data.txt", 3),
                ("bucket/folder/empty.txt", 0),
                ("bucket/folder/nonempty/", 3),
            ],
            3,
        ),
        ([("bucket/folder/", 0), ("bucket/folder/nested/", 0)], 0),
    ],
)
def test_get_stat_dir_cloud_excludes_folder_markers_from_count(
    protocol, entries, expected_n_files
):
    path = Mock(protocol=protocol)
    path.as_posix.return_value = f"{protocol}://bucket/folder"
    path.fs.find.return_value = {
        name: {
            "name": name,
            "size": size,
            "ETag": '"d41d8cd98f00b204e9800998ecf8427e"',
            "md5Hash": "1B2M2Y8AsgTpgAmY7PhCfg==",
        }
        for name, size in entries
    }
    _, _, _, n_files = get_stat_dir_cloud(path)
    assert n_files == expected_n_files


def test_get_stat_dir_cloud_http_resolves_missing_sizes_without_etag_coupling():
    class DummyFS:
        def find(self, _path: str):
            # find() without detail=True returns path strings
            return [
                "https://example.org/release/?C=M;O=A",
                "https://example.org/release/a.txt",
                "https://example.org/release/b.txt?download=1",
            ]

        def info(self, path: str):
            # One object has ETag; another has size only (no ETag).
            stats = {
                "https://example.org/release/a.txt": {
                    "name": "https://example.org/release/a.txt",
                    "size": 10,
                    "type": "file",
                    "ETag": '"abc123"',
                },
                "https://example.org/release/b.txt?download=1": {
                    "name": "https://example.org/release/b.txt?download=1",
                    "size": 5,
                    "type": "file",
                },
            }
            assert path in stats
            return stats[path]

    class DummyPath:
        protocol = "https"
        fs = DummyFS()

        def as_posix(self):
            return "https://example.org/release/"

    size, hash, hash_type, n_files = get_stat_dir_cloud(DummyPath())  # type: ignore[arg-type]
    assert size == 15
    assert hash is None
    assert hash_type is None
    assert n_files == 2


def test_get_storage_region():
    for region in HOSTED_REGIONS:
        assert get_storage_region(f"s3://lamin-{region}") == region
    assert get_storage_region("s3://scverse-spatial-eu-central-1") == "eu-central-1"

    assert get_storage_region(UPath("s3://lamindata", endpoint_url=None)) == "us-east-1"
    assert get_storage_region("s3://lamindata/?endpoint_url=") == "us-east-1"
    # private bucket
    assert (
        get_storage_region(UPath("s3://lamindb-setup-private-bucket/some-folder"))
        == "us-east-1"
    )
