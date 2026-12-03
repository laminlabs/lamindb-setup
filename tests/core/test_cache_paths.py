from pathlib import Path
from types import SimpleNamespace

import pytest
from lamindb_setup import settings
from lamindb_setup._cache import clear_cache_dir, set_cache_dir
from lamindb_setup.core import _settings as settings_module
from lamindb_setup.core import _settings_store as settings_store
from lamindb_setup.core._settings import SetupPaths, SetupSettings
from lamindb_setup.core._settings_load import load_cache_path_from_settings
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
    cache_dir = settings.cache_dir
    if symlink:
        assert cache_dir == UPath(real_cache.resolve())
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
    assert "resolves outside the cache directory" in str(error.value)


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

    assert local_path == settings.cache_dir / "bucket/uid/file.txt"
    assert cached_paths == [
        (
            "s3://bucket/uid/file.txt",
            (settings.cache_dir / "bucket/uid/file.txt").as_posix(),
        )
    ]


def test_cloud_to_local_no_update_symlinked_ancestor_not_yet_created(
    tmp_path, monkeypatch
):
    # realpath(strict=True) fails until the directory exists, so resolution has to
    # fall back and still land on the symlink target.
    real_parent = tmp_path / "real_parent"
    real_parent.mkdir()
    link_parent = tmp_path / "link_parent"
    link_parent.symlink_to(real_parent, target_is_directory=True)
    monkeypatch.setenv("LAMIN_CACHE_DIR", str(link_parent / "nested" / "cache"))

    result = SetupPaths.cloud_to_local_no_update("s3://bucket/uid/file.txt")
    cache_dir = UPath((real_parent / "nested" / "cache").resolve())

    assert cache_dir.is_dir()
    assert settings.cache_dir == cache_dir
    assert result == cache_dir / "bucket/uid/file.txt"


def test_file_uri_cache_dir_follows_symlink(tmp_path, monkeypatch):
    # A file:// UPath resolves lexically; the cache root has to follow the native path.
    real_cache = tmp_path / "real_cache"
    real_cache.mkdir()
    link_cache = tmp_path / "link_cache"
    link_cache.symlink_to(real_cache, target_is_directory=True)
    monkeypatch.setenv("LAMIN_CACHE_DIR", link_cache.as_uri())

    cache_dir = UPath(real_cache.resolve())
    assert settings.cache_dir == cache_dir
    assert (
        SetupPaths.cloud_to_local_no_update("s3://bucket/uid/file.txt")
        == cache_dir / "bucket/uid/file.txt"
    )


def test_cloud_to_local_no_update_rejects_symlink_inside_cache(tmp_path, monkeypatch):
    real_cache = tmp_path / "real_cache"
    real_cache.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (real_cache / "escape").symlink_to(outside, target_is_directory=True)
    monkeypatch.setenv("LAMIN_CACHE_DIR", str(real_cache))

    with pytest.raises(ValueError, match="resolves outside the cache directory"):
        SetupPaths.cloud_to_local_no_update(
            "s3://bucket/uid/file.txt", cache_key="escape/secret.txt"
        )


def test_lamin_cache_dir_rejects_symlink_loop(tmp_path, monkeypatch):
    a = tmp_path / "a"
    b = tmp_path / "b"
    a.symlink_to(b, target_is_directory=True)
    b.symlink_to(a, target_is_directory=True)
    monkeypatch.setenv("LAMIN_CACHE_DIR", str(a))

    with pytest.raises(ValueError, match="Cache directory contains a symlink loop"):
        _ = settings.cache_dir


@pytest.fixture
def cache_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.delenv("LAMIN_CACHE_DIR", raising=False)
    monkeypatch.setattr(settings, "_cache_dir", None)
    monkeypatch.setattr(settings_store, "settings_dir", tmp_path)
    monkeypatch.setattr(settings_store, "system_settings_dir", tmp_path)
    return tmp_path.resolve()


def test_set_cache_dir_same_directory_through_symlink_is_noop(cache_settings):
    target = cache_settings / "real_cache"
    target.mkdir()
    (target / "data.txt").write_bytes(b"cached bytes")
    alias = cache_settings / "link_cache"
    alias.symlink_to(target, target_is_directory=True)
    settings_store.platform_user_storage_settings_file().write_text(
        f"lamindb_cache_path={alias}"
    )
    assert settings.cache_dir == UPath(target)

    set_cache_dir(alias)
    set_cache_dir(target)

    assert alias.is_symlink()
    assert (target / "data.txt").read_bytes() == b"cached bytes"
    assert load_cache_path_from_settings() == target
    assert settings.cache_dir == UPath(target)


def test_set_cache_dir_preserves_symlinked_default(cache_settings, monkeypatch):
    target = cache_settings / "volume" / "lamindb"
    target.mkdir(parents=True)
    (target / "shared.txt").write_bytes(b"shared cache data")
    ancestor = cache_settings / "dot_cache"
    ancestor.symlink_to(target.parent, target_is_directory=True)
    alias = ancestor / target.name
    monkeypatch.setattr(settings_module, "_default_cache_dir", lambda: UPath(alias))
    assert settings.cache_dir == UPath(target)

    destination = cache_settings / "user_cache"
    set_cache_dir(destination)

    assert (destination / "shared.txt").read_bytes() == b"shared cache data"
    assert (target / "shared.txt").read_bytes() == b"shared cache data"
    assert ancestor.is_symlink()
    assert settings.cache_dir == UPath(destination)


def test_clear_cache_dir_retains_symlink(cache_settings, monkeypatch):
    target = cache_settings / "real_cache"
    target.mkdir()
    (target / "data.txt").write_bytes(b"cached bytes")
    link = cache_settings / "link_cache"
    link.symlink_to(target, target_is_directory=True)
    monkeypatch.setenv("LAMIN_CACHE_DIR", str(link))
    monkeypatch.setattr(
        SetupSettings, "instance", SimpleNamespace(_is_cloud_sqlite=False)
    )

    clear_cache_dir()

    assert link.is_symlink()
    assert link.samefile(target)
    assert list(target.iterdir()) == []
