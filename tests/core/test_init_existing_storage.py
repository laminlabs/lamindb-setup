from types import SimpleNamespace
from uuid import uuid4

import pytest
from lamindb_setup import _check_setup, _connect_instance
from lamindb_setup._init_instance import init
from lamindb_setup.core import _hub_core, _settings_instance, _settings_storage
from lamindb_setup.core._settings_storage import (
    StorageSettings,
    init_storage,
    mark_storage_root_file,
)
from lamindb_setup.core.upath import UPath
from lamindb_setup.errors import InstanceNotCreated, StorageAlreadyManaged


@pytest.fixture
def existing_files(tmp_path):
    database = tmp_path / ".lamindb/lamin.db"
    database.parent.mkdir()
    database.write_text("owner's data")
    mark_file = tmp_path / ".lamindb/storage_uid.txt"
    mark_file.write_text("owneruid0000")
    return database, mark_file


@pytest.fixture
def hub_deletes(monkeypatch):
    deletes = []
    for name in ("delete_storage_record", "delete_instance_record"):
        monkeypatch.setattr(
            _hub_core, name, lambda *args, name=name, **kwargs: deletes.append(name)
        )
    return deletes


@pytest.fixture
def init_in_tmp_path(tmp_path, monkeypatch):
    monkeypatch.setattr(
        _connect_instance, "connect", lambda *args, **kwargs: "instance-not-found"
    )
    monkeypatch.setattr(
        _check_setup, "_check_instance_setup", lambda *args, **kwargs: False
    )
    user = SimpleNamespace(handle="owner", _uuid=uuid4(), access_token="token")
    return lambda **kwargs: init(
        storage=tmp_path.as_posix(),
        name="other",
        _user=user,
        _write_settings=False,
        **kwargs,
    )


def register_on_hub(
    monkeypatch, *, instance_created, storage_status, can_write_storage=True
):
    def init_registered_storage(root, instance_id, **kwargs):
        return StorageSettings(
            root,
            uid="owneruid0000",
            uuid=uuid4() if can_write_storage else None,
            instance_id=instance_id if can_write_storage else None,
        ), storage_status

    monkeypatch.setattr(
        _settings_instance, "should_contact_hub_during_init", lambda **kwargs: True
    )
    monkeypatch.setattr(
        _hub_core, "init_instance_hub", lambda *args, **kwargs: instance_created
    )
    monkeypatch.setattr(_settings_storage, "init_storage", init_registered_storage)


@pytest.mark.parametrize("init_instance", [True, False])
def test_only_init_refuses_storage_of_another_instance(
    tmp_path, monkeypatch, init_instance
):
    managing_instance_id = uuid4()

    def retrieve_storage(ssettings, **kwargs):
        ssettings._instance_id = managing_instance_id
        ssettings._uuid_ = uuid4()
        return "hub-record-retrieved"

    monkeypatch.setattr(_hub_core, "init_storage_hub", retrieve_storage)
    kwargs = {
        "root": tmp_path,
        "instance_id": uuid4(),
        "instance_slug": "owner/other",
        "register_hub": True,
        "region": "test-host",
        "init_instance": init_instance,
    }
    if init_instance:
        with pytest.raises(StorageAlreadyManaged):
            init_storage(**kwargs)
    else:
        ssettings, _ = init_storage(**kwargs)
        assert ssettings._instance_id == managing_instance_id
    assert not mark_storage_root_file(UPath(tmp_path)).exists()


def test_init_refused_by_mark_file_leaves_no_hub_record(
    tmp_path, existing_files, hub_deletes, monkeypatch
):
    def create_storage(ssettings, **kwargs):
        ssettings._uuid_ = uuid4()
        return "hub-record-created"

    monkeypatch.setattr(_hub_core, "init_storage_hub", create_storage)
    with pytest.raises(StorageAlreadyManaged):
        init_storage(
            tmp_path,
            instance_id=uuid4(),
            instance_slug="owner/other",
            register_hub=True,
            region="test-host",
            init_instance=True,
        )
    assert hub_deletes == ["delete_storage_record"]
    assert all(file.exists() for file in existing_files)


def test_failed_init_keeps_mark_file_of_storage_it_cannot_write(
    init_in_tmp_path, existing_files, hub_deletes, monkeypatch
):
    register_on_hub(
        monkeypatch,
        instance_created=True,
        storage_status="hub-record-not-created",
        can_write_storage=False,
    )
    with pytest.raises(InstanceNotCreated):
        init_in_tmp_path()
    assert hub_deletes == ["delete_instance_record"]
    assert all(file.exists() for file in existing_files)


def test_failed_init_keeps_hub_records_and_files_it_did_not_create(
    init_in_tmp_path, existing_files, hub_deletes, monkeypatch
):
    register_on_hub(
        monkeypatch, instance_created=False, storage_status="hub-record-retrieved"
    )
    with pytest.raises(ImportError):
        init_in_tmp_path(
            db="postgresql://user:password@localhost/db", modules="misspelled_module"
        )
    assert hub_deletes == []
    assert all(file.exists() for file in existing_files)


# init retrieves its own record if it lost the response that created it
@pytest.mark.parametrize(
    "storage_status", ["hub-record-created", "hub-record-retrieved"]
)
def test_failed_init_deletes_hub_records_and_files_it_created(
    init_in_tmp_path, tmp_path, hub_deletes, monkeypatch, storage_status
):
    register_on_hub(monkeypatch, instance_created=True, storage_status=storage_status)
    mark_file = mark_storage_root_file(UPath(tmp_path))
    mark_file.parent.mkdir()
    mark_file.write_text("owneruid0000")
    with pytest.raises(ImportError):
        init_in_tmp_path(modules="misspelled_module")
    assert hub_deletes == ["delete_storage_record", "delete_instance_record"]
    assert not mark_file.exists()


def test_init_refuses_an_existing_database(init_in_tmp_path, existing_files):
    database, mark_file = existing_files
    mark_file.unlink()
    with pytest.raises(InstanceNotCreated):
        init_in_tmp_path()
    assert database.read_text() == "owner's data"
    assert not mark_file.exists()
