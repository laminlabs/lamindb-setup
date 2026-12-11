from uuid import UUID

import pytest
from lamindb_setup.core._settings_instance import (
    InstanceSettings,
    sanitize_git_repo_url,
)
from lamindb_setup.core._settings_load import setup_instance_from_store
from lamindb_setup.core._settings_save import save_instance_settings
from lamindb_setup.core._settings_storage import StorageSettings
from lamindb_setup.core._settings_store import InstanceSettingsStore


@pytest.mark.parametrize(
    ("repo_url", "expected"),
    [
        ("https://github.com/org/repo", "https://github.com/org/repo"),
        ("https://github.com/org/repo.git", "https://github.com/org/repo"),
        (
            "https://github.com/org/org.github.io",
            "https://github.com/org/org.github.io",
        ),
        (
            "https://github.com/org/org.github.io.git",
            "https://github.com/org/org.github.io",
        ),
        ("https://my.git.host/org/repo.git", "https://my.git.host/org/repo"),
        ("https://host/org/repo.git.git", "https://host/org/repo.git"),
    ],
)
def test_sanitize_git_repo_url(repo_url, expected):
    assert sanitize_git_repo_url(repo_url) == expected


@pytest.mark.parametrize(
    ("repo_url", "expected"),
    [
        (
            "https://github.com/org/org.github.io",
            "https://github.com/org/org.github.io",
        ),
        (
            "https://github.com/org/org.github.io.git",
            "https://github.com/org/org.github.io",
        ),
    ],
)
def test_instance_settings_git_repo_save_load_roundtrip(tmp_path, repo_url, expected):
    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    instance = InstanceSettings(
        id=UUID(int=1),
        owner="owner",
        name="repo",
        storage=StorageSettings(root=storage_dir.as_posix()),
        git_repo=repo_url,
    )
    assert instance.git_repo == expected
    settings_file = tmp_path / "instance.env"
    save_instance_settings(instance, settings_file)
    reloaded = setup_instance_from_store(
        InstanceSettingsStore.from_env_file(settings_file, "lamindb_instance_")
    )
    assert reloaded.git_repo == expected
