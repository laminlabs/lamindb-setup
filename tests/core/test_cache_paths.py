import pytest
from lamindb_setup import settings
from lamindb_setup.core._settings import SetupPaths
from lamindb_setup.core.upath import UPath


def test_lamin_cache_dir_must_be_absolute(monkeypatch):
    monkeypatch.setenv("LAMIN_CACHE_DIR", "relative/cache")
    with pytest.raises(ValueError) as error:
        _ = settings.cache_dir
    assert "LAMIN_CACHE_DIR must be a valid absolute path" in str(error.value)


@pytest.mark.parametrize("symlink", [False, True])
def test_cloud_to_local_no_update(tmp_path, monkeypatch, symlink):
    if symlink:
        real_cache = tmp_path / "real_cache"
        real_cache.mkdir()
        link_cache = tmp_path / "link_cache"
        link_cache.symlink_to(real_cache, target_is_directory=True)
        monkeypatch.setenv("LAMIN_CACHE_DIR", str(link_cache))
    cache_dir = settings.cache_dir.resolve()
    assert (
        SetupPaths.cloud_to_local_no_update("s3://bucket/uid/file.txt")
        == cache_dir / "bucket/uid/file.txt"
    )
    assert (
        SetupPaths.cloud_to_local_no_update(
            "s3://bucket/uid/file.txt", cache_key="instance/data/file.txt"
        )
        == cache_dir / "instance/data/file.txt"
    )
    if symlink:
        assert cache_dir == UPath(real_cache.resolve())


@pytest.mark.parametrize("symlink", [False, True])
@pytest.mark.parametrize(
    "cache_key",
    ["../" * 4 + "tmp/escape.txt", "/tmp/escape.txt", "data/../../../tmp/escape.txt"],
)
def test_cloud_to_local_no_update_outside_cache(
    tmp_path, monkeypatch, cache_key, symlink
):
    if symlink:
        real_cache = tmp_path / "real_cache"
        real_cache.mkdir()
        link_cache = tmp_path / "link_cache"
        link_cache.symlink_to(real_cache, target_is_directory=True)
        monkeypatch.setenv("LAMIN_CACHE_DIR", str(link_cache))
    with pytest.raises(ValueError) as error:
        SetupPaths.cloud_to_local_no_update("s3://bucket/uid/file.txt", cache_key)
    assert "outside the cache directory" in str(error.value)
    if symlink:
        assert str(real_cache.resolve()) in str(error.value)


def test_cloud_to_local_no_update_local_filepath(tmp_path):
    # a local filepath is returned as is, the cache key is ignored
    filepath = tmp_path / "file.txt"
    assert (
        SetupPaths.cloud_to_local_no_update(filepath, "../escape.txt").as_posix()
        == filepath.as_posix()
    )


def test_upath_cache_cloud_path(monkeypatch):
    cached_paths: list[tuple[str, str]] = []

    def fake_sync(self, destination, **kwargs):
        cached_paths.append((self.as_posix(), destination.as_posix()))
        return True

    monkeypatch.setattr(UPath, "synchronize_to", fake_sync, raising=False)
    filepath = UPath("s3://bucket/uid/file.txt")

    local_path = filepath.cache()

    cache_dir = settings.cache_dir.resolve()
    assert local_path == cache_dir / "bucket/uid/file.txt"
    assert cached_paths == [
        (
            "s3://bucket/uid/file.txt",
            (cache_dir / "bucket/uid/file.txt").as_posix(),
        )
    ]
