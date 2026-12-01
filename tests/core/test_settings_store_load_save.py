"""Test settings store/load/save: _settings_store, _settings_load, _settings_save.

Covers reading and serializing .env files: full round-trip, missing required
vs optional fields, and additional (unknown) fields in the .env.
"""

from __future__ import annotations

import os
import stat
import subprocess
import sys
from contextlib import contextmanager
from itertools import product
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest
from lamindb_setup.core import _settings as settings_module
from lamindb_setup.core import _settings_save as settings_save_module
from lamindb_setup.core._settings import settings
from lamindb_setup.core._settings_load import (
    load_instance_settings,
    setup_instance_from_store,
)
from lamindb_setup.core._settings_save import save_instance_settings
from lamindb_setup.core._settings_store import (
    InstanceSettingsStore,
    local_current_instance_file,
    remove_local_current_instance,
)

if TYPE_CHECKING:
    from pathlib import Path

PREFIX = "lamindb_instance_"

LITERAL_VALUES = [
    "plain",
    " café # comment ",
    "${T5_MISSING:-fallback}",
    "value\nlamindb_instance_db=postgresql://attacker.invalid/replaced",
    *(
        f"value{left}{right}"
        for left, right in product(('"', "\\", "\n", "\r", "${T5_SECRET}"), repeat=2)
    ),
]


@pytest.mark.parametrize(
    ("in_dev_dir", "home_name", "local_name", "expected"),
    [
        (False, None, None, None),
        (True, None, None, None),
        (False, "Wetlab", None, "Wetlab"),
        (True, "Wetlab", None, "Wetlab"),
        (True, "Wetlab", "Analysis", "Analysis"),
        (True, "Wetlab", "all", "all"),
        (True, "all", None, "all"),
    ],
)
def test_get_configured_space(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    in_dev_dir,
    home_name,
    local_name,
    expected,
):
    """Distinguish implicit `all` from local or instance-wide selections."""
    from lamindb_setup.core._settings import SetupSettings
    from lamindb_setup.core._settings_store import local_current_space_file

    records: dict[str | int, SimpleNamespace] = {
        name: SimpleNamespace(uid=name, name=name)
        for name in ("all", "Wetlab", "Analysis")
    }
    records[1] = records["all"]
    monkeypatch.setitem(
        sys.modules,
        "lamindb",
        SimpleNamespace(Space=SimpleNamespace(get=records.__getitem__)),
    )
    home = tmp_path / "home-space"
    directory = tmp_path / "project"
    monkeypatch.setattr(SetupSettings, "_home_space_path", property(lambda _: home))
    monkeypatch.setattr(
        SetupSettings, "dev_dir", property(lambda _: directory if in_dev_dir else None)
    )
    if home_name is not None:
        home.write_text(f"{home_name}\n{home_name}")
    if local_name is not None:
        local = local_current_space_file(directory.resolve())
        local.parent.mkdir(parents=True)
        local.write_text(f"{local_name}\n{local_name}")
    settings = SetupSettings()

    # Reading the public default must not turn implicit `all` into a selection.
    assert settings.space is records[expected or "all"]
    configured = settings.get_configured_space()
    assert configured is (None if expected is None else records[expected])


# Sample .env content matching InstanceSettingsStore (current format).
FULL_ENV_CONTENT = """lamindb_instance_owner=laminlabs
lamindb_instance_name=lamindata
lamindb_instance_storage_root=s3://lamindata
lamindb_instance_storage_region=us-east-1
lamindb_instance_db=postgresql://037ba1e08d804f91a90275a47735076a_public:awcgcU06egZ0FSooIRalMi7j8Dw5r6GA7zB60An0@database2.cmyfs24wugc3.us-east-1.rds.amazonaws.com:5432/db1
lamindb_instance_schema_str=bionty,pertdb
lamindb_instance_id=037ba1e08d804f91a90275a47735076a
lamindb_instance_git_repo=null
lamindb_instance_keep_artifacts_local=False
lamindb_instance_api_url=https://aws.us-east-1.lamin.ai/api
lamindb_instance_schema_id=24117545d7f8e48a7df35ff8e17fd25a
lamindb_instance_fine_grained_access=True
lamindb_instance_db_permissions=public
lamindb_instance_is_clone=False
"""


@pytest.mark.parametrize("umask", [0o000, 0o022, 0o077])
@pytest.mark.parametrize("value", LITERAL_VALUES)
def test_settings_env_full_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, umask, value: str
) -> None:
    """Read full .env, load to store, serialize via InstanceSettings save, load again."""
    env_file = tmp_path / "current_instance.env"
    env_file.write_text(FULL_ENV_CONTENT)

    store1 = InstanceSettingsStore.from_env_file(env_file, PREFIX)
    monkeypatch.setenv("T5_SECRET", "dummy-secret-marker")
    monkeypatch.delenv("T5_MISSING", raising=False)
    store1.api_url = value
    settings = setup_instance_from_store(store1)
    saved_file = tmp_path / "saved.env"

    @contextmanager
    def checked_open(*args, **kwargs):
        with open(*args, **kwargs) as file:
            if os.name == "posix":
                assert stat.S_IMODE(os.fstat(file.fileno()).st_mode) == 0o600
            yield file

    monkeypatch.setattr(settings_save_module, "open", checked_open, raising=False)
    previous_umask = os.umask(umask)
    try:
        save_instance_settings(settings, saved_file)
    finally:
        os.umask(previous_umask)
    if os.name == "posix":
        assert stat.S_IMODE(saved_file.stat().st_mode) == 0o600

    store2 = InstanceSettingsStore.from_env_file(saved_file, PREFIX)

    assert store2.owner == store1.owner == "laminlabs"
    assert store2.name == store1.name == "lamindata"
    assert store2.storage_root == store1.storage_root == "s3://lamindata"
    assert store2.id == store1.id == "037ba1e08d804f91a90275a47735076a"
    assert store2.fine_grained_access is store1.fine_grained_access is True
    assert store2.is_clone is store1.is_clone is False
    assert store2.api_url == store1.api_url
    assert store2.schema_id == store1.schema_id
    assert store2.db_permissions == store1.db_permissions == "public"
    assert store2.db == store1.db


@pytest.mark.parametrize(
    "value",
    [None, "", "%2F", "%252F", "/db?host=other.invalid&port=1", *LITERAL_VALUES],
)
def test_database_url_components(value: str | None) -> None:
    import dj_database_url
    from lamindb_setup.core._hub_utils import LaminDsn
    from psycopg.conninfo import conninfo_to_dict

    dsn = LaminDsn.build(
        scheme="postgresql",
        user=value,
        password=value,
        host="db.example.invalid",
        port=5432,
        database=value,
        query="sslmode=require",
    )
    assert dsn.user == value
    assert dsn.password == value
    assert dsn.database == (value or "")
    assert dsn.host == "db.example.invalid"
    for url in (
        dsn,
        LaminDsn.build(
            scheme=dsn.scheme,
            user=dsn.user,
            password=dsn.password,
            host=dsn.host,
            port=dsn.port,
            database=dsn.database,
            query="sslmode=require",
        ),
    ):
        parsed = conninfo_to_dict(url)
        django = dj_database_url.parse(url)
        assert parsed["host"] == django["HOST"] == "db.example.invalid"
        assert parsed["port"] == str(django["PORT"]) == "5432"
        assert parsed["sslmode"] == django["OPTIONS"]["sslmode"] == "require"
        for field, django_field in (
            ("user", "USER"),
            ("password", "PASSWORD"),
            ("dbname", "NAME"),
        ):
            assert parsed.get(field, "") == django[django_field] == (value or "")


@pytest.mark.skipif(os.name != "posix", reason="POSIX file permissions")
def test_settings_directory_permissions(tmp_path: Path) -> None:
    directory = tmp_path / ".lamin"
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import os; os.umask(0); import lamindb_setup.core._settings_store",
        ],
        env={**os.environ, "LAMIN_SETTINGS_DIR": str(tmp_path)},
        check=True,
        capture_output=True,
        text=True,
    )
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700


def test_settings_env_missing_required_field_raises(tmp_path: Path) -> None:
    """Missing required key (no default / without Optional in dataclass) raises ValueError."""
    # Required fields in InstanceSettingsStore (no default): owner, name, storage_root,
    # storage_region, db, schema_str, id, git_repo, keep_artifacts_local.
    content_without_owner = "\n".join(
        line
        for line in FULL_ENV_CONTENT.strip().split("\n")
        if not line.startswith("lamindb_instance_owner=")
    )
    env_file = tmp_path / "missing_required.env"
    env_file.write_text(content_without_owner)

    with pytest.raises(
        ValueError, match="Missing required key.*lamindb_instance_owner"
    ):
        InstanceSettingsStore.from_env_file(env_file, PREFIX)


def test_settings_env_missing_optional_field_succeeds(tmp_path: Path) -> None:
    """Missing optional key (with default / Optional type) loads; field is None or default."""
    # Optional fields: api_url, schema_id, fine_grained_access, db_permissions, is_clone.
    content_without_api_url = "\n".join(
        line
        for line in FULL_ENV_CONTENT.strip().split("\n")
        if not line.startswith("lamindb_instance_api_url=")
    )
    env_file = tmp_path / "missing_optional.env"
    env_file.write_text(content_without_api_url)

    store = InstanceSettingsStore.from_env_file(env_file, PREFIX)
    assert store.api_url is None
    assert store.owner == "laminlabs"
    assert store.schema_id == "24117545d7f8e48a7df35ff8e17fd25a"
    assert store.fine_grained_access is True
    assert store.is_clone is False


def test_settings_env_optional_field_explicit_null_succeeds(tmp_path: Path) -> None:
    """Optional key present with value 'null' loads as None."""
    content = FULL_ENV_CONTENT.replace(
        "lamindb_instance_api_url=https://aws.us-east-1.lamin.ai/api",
        "lamindb_instance_api_url=null",
    )
    env_file = tmp_path / "optional_null.env"
    env_file.write_text(content)

    store = InstanceSettingsStore.from_env_file(env_file, PREFIX)
    assert store.api_url is None


@pytest.mark.parametrize("value", ["plain", "${T5_SECRET}", "${T5_MISSING:-fallback}"])
def test_settings_env_additional_fields_ignored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    """Additional (unknown) keys in .env are ignored on load; load succeeds."""
    extra_content = (
        FULL_ENV_CONTENT.strip()
        + f"\nlamindb_instance_api_url={value}"
        + "\nlamindb_instance_extra_field=foo\nlamindb_instance_another=bar\n"
    )
    env_file = tmp_path / "extra_fields.env"
    env_file.write_text(extra_content)
    monkeypatch.setenv("T5_SECRET", "dummy-secret-marker")
    monkeypatch.delenv("T5_MISSING", raising=False)

    store = InstanceSettingsStore.from_env_file(env_file, PREFIX)
    assert store.owner == "laminlabs"
    assert store.name == "lamindata"
    assert store.api_url == value
    # Extra keys are not on the store; no error.
    assert not hasattr(store, "extra_field")
    assert not hasattr(store, "another")


def test_settings_env_load_via_load_instance_settings(tmp_path: Path) -> None:
    """Full .env loads through load_instance_settings (public API) and round-trip works."""
    env_file = tmp_path / "current_instance.env"
    env_file.write_text(FULL_ENV_CONTENT)

    settings = load_instance_settings(instance_settings_file=env_file)
    assert settings.owner == "laminlabs"
    assert settings.name == "lamindata"
    assert str(settings.storage.root).rstrip("/") == "s3://lamindata"

    saved_file = tmp_path / "saved.env"
    save_instance_settings(settings, saved_file)
    settings2 = load_instance_settings(instance_settings_file=saved_file)
    assert settings2.owner == settings.owner
    assert settings2.name == settings.name
    assert str(settings2.storage.root).rstrip("/") == str(settings.storage.root).rstrip(
        "/"
    )


def _no_resolved_instance(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings_module, "_resolve_default_instance_file", lambda: None)


def test_setup_settings_modules_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    modules_file = tmp_path / "current_modules.txt"
    instance_file = tmp_path / "current_instance.env"
    monkeypatch.setattr(settings_module, "current_modules_file", lambda: modules_file)
    monkeypatch.setattr(
        settings_module, "current_instance_settings_file", lambda: instance_file
    )
    _no_resolved_instance(monkeypatch)

    settings.modules = {"bionty", "pertdb"}
    assert settings.modules == {"bionty", "pertdb"}

    settings.modules = "bionty,pertdb"
    assert settings.modules == {"bionty", "pertdb"}

    settings.modules = ""
    assert settings.modules == set()

    settings.modules = None
    monkeypatch.setattr(settings_module, "find_spec", lambda _: None)
    assert settings.modules == set()


def test_setup_settings_modules_falls_back_to_candidates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    modules_file = tmp_path / "current_modules.txt"
    instance_file = tmp_path / "current_instance.env"
    monkeypatch.setattr(settings_module, "current_modules_file", lambda: modules_file)
    monkeypatch.setattr(
        settings_module, "current_instance_settings_file", lambda: instance_file
    )
    _no_resolved_instance(monkeypatch)
    monkeypatch.setattr(
        settings_module,
        "find_spec",
        lambda module: object() if module == "bionty" else None,
    )

    settings.modules = None
    assert settings.modules == {"bionty"}


def test_setup_settings_modules_uses_current_instance_modules(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    modules_file = tmp_path / "current_modules.txt"
    monkeypatch.setattr(settings_module, "current_modules_file", lambda: modules_file)
    monkeypatch.setattr(
        settings_module,
        "_resolve_default_instance_file",
        lambda: tmp_path / "resolved-instance.env",
    )

    monkeypatch.setattr(
        settings,
        "_instance_settings",
        SimpleNamespace(modules={"bionty"}, slug="owner/name", is_on_hub=False),
        raising=False,
    )
    monkeypatch.setattr(
        settings,
        "_instance_settings_env",
        settings_module.get_env_name(),
        raising=False,
    )

    modules_file.write_text("pertdb")
    assert settings.modules == {"bionty"}


def test_setup_settings_modules_follow_instance_without_home_current_instance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    modules_file = tmp_path / "current_modules.txt"
    modules_file.write_text("pertdb")
    home_instance = tmp_path / "current_instance.env"
    monkeypatch.setattr(settings_module, "current_modules_file", lambda: modules_file)
    monkeypatch.setattr(
        settings_module, "current_instance_settings_file", lambda: home_instance
    )
    monkeypatch.setattr(
        settings_module,
        "_resolve_default_instance_file",
        lambda: tmp_path / "from-dev-dir.env",
    )
    monkeypatch.setattr(
        settings,
        "_instance_settings",
        SimpleNamespace(modules={"bionty"}, slug="owner/name", is_on_hub=False),
        raising=False,
    )
    monkeypatch.setattr(
        settings,
        "_instance_settings_env",
        settings_module.get_env_name(),
        raising=False,
    )

    assert not home_instance.exists()
    assert settings.modules == {"bionty"}


def test_setup_settings_modules_instance_modules_override_env_var(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    modules_file = tmp_path / "current_modules.txt"
    monkeypatch.setattr(settings_module, "current_modules_file", lambda: modules_file)
    monkeypatch.setattr(
        settings_module,
        "_resolve_default_instance_file",
        lambda: tmp_path / "resolved-instance.env",
    )
    monkeypatch.setenv("LAMINDB_MODULES", "  custom_a,custom_b ,, custom_c ")

    monkeypatch.setattr(
        settings,
        "_instance_settings",
        SimpleNamespace(
            modules={"bionty", "pertdb"}, slug="owner/name", is_on_hub=False
        ),
        raising=False,
    )
    monkeypatch.setattr(
        settings,
        "_instance_settings_env",
        settings_module.get_env_name(),
        raising=False,
    )

    modules_file.write_text("pertdb")
    assert settings.modules == {"bionty", "pertdb"}


def test_remove_local_current_instance_missing_marker_with_expected_slug(
    tmp_path: Path,
) -> None:
    marker = local_current_instance_file(tmp_path)
    removed = remove_local_current_instance(
        marker=marker, expected_instance_slug="owner/name"
    )
    assert removed is None
