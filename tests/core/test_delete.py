from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING
from uuid import uuid4

import lamindb_setup._delete as delete_module
import pytest
from lamindb_setup.core import _hub_core
from lamindb_setup.core._settings_instance import InstanceSettings
from lamindb_setup.core._settings_storage import StorageSettings
from lamindb_setup.core._settings_store import (
    dev_dir_containing,
    find_dev_dirs,
    local_current_branch_file,
    write_local_current_instance,
)

if TYPE_CHECKING:
    from pathlib import Path


def test_find_dev_dirs_lists_nested_and_skips_home(tmp_path: Path, monkeypatch):
    home = tmp_path / "home"
    workspace = home / "work"
    first = workspace / "one"
    second = workspace / "two"
    hidden = workspace / ".hidden" / "skip"
    for path in (home, first, second, hidden):
        path.mkdir(parents=True)
    write_local_current_instance(home, "owner/global")
    write_local_current_instance(first, "owner/one")
    write_local_current_instance(second, "owner/two")
    write_local_current_instance(hidden, "owner/hidden")
    branch_file = local_current_branch_file(first.resolve())
    branch_file.write_text("uid\narchive")
    monkeypatch.setattr(
        "lamindb_setup.core._settings_store.Path.home",
        classmethod(lambda cls: home),
    )

    assert find_dev_dirs(home) == []
    found = {
        directory: (slug, branch)
        for directory, slug, branch in find_dev_dirs(workspace)
    }
    assert found[first.resolve()] == ("owner/one", "archive")
    assert found[second.resolve()] == ("owner/two", "main")
    assert home.resolve() not in found
    assert hidden.resolve() not in found

    script = first / "analysis" / "script.py"
    script.parent.mkdir()
    script.write_text("print('hello')\n")
    assert dev_dir_containing(script, instance_slug="owner/one") == first.resolve()
    assert dev_dir_containing(script, instance_slug="other/missing") is None

    blank_branch = local_current_branch_file(second.resolve())
    blank_branch.write_text("uid\n")
    found = {
        directory: (slug, branch)
        for directory, slug, branch in find_dev_dirs(workspace)
    }
    assert found[second.resolve()] == ("owner/two", "main")

    monkeypatch.setattr(
        "lamindb_setup.core._settings_store.Path.home",
        classmethod(lambda cls: tmp_path / "not-a-parent"),
    )
    unmarked = tmp_path / "unmarked" / "script.py"
    unmarked.parent.mkdir()
    unmarked.write_text("print('x')\n")
    assert dev_dir_containing(unmarked) is None

    root = tmp_path / "scan-root"
    scanned_home = root / "home"
    inside_home = scanned_home / "inside"
    outside = root / "outside"
    for path in (inside_home, outside):
        path.mkdir(parents=True)
    write_local_current_instance(scanned_home, "owner/home")
    write_local_current_instance(inside_home, "owner/inside")
    write_local_current_instance(outside, "owner/outside")
    monkeypatch.setattr(
        "lamindb_setup.core._settings_store.Path.home",
        classmethod(lambda cls: scanned_home),
    )
    scanned = {directory: slug for directory, slug, _branch in find_dev_dirs(root)}
    assert scanned[outside.resolve()] == "owner/outside"
    assert scanned_home.resolve() not in scanned
    assert inside_home.resolve() not in scanned


@pytest.mark.parametrize("status_code", [200, 401])
def test_delete_managed_instance_through_api(tmp_path: Path, monkeypatch, status_code):
    storage = StorageSettings(tmp_path / "storage")
    mark_file = storage._mark_storage_root
    mark_file.write_text("uid")
    isettings = InstanceSettings(
        id=uuid4(),
        owner="owner",
        name="hosted",
        storage=storage,
        db="postgresql://user:pwd@host:5432/db",
        is_on_hub=True,
        api_url="https://hub.example/api",
    )
    requests = []
    local_cleanups = []

    def request_with_auth(url, method, access_token, renew_token, **kwargs):
        requests.append((method, url, kwargs["params"]))
        if status_code == 200:
            mark_file.unlink()  # the API deletes the mark files
        return SimpleNamespace(status_code=status_code, text="refused")

    monkeypatch.setattr(
        delete_module, "_connect_instance", lambda *args, **kwargs: isettings
    )
    monkeypatch.setattr(delete_module, "delete_by_isettings", local_cleanups.append)
    user = SimpleNamespace(handle="owner", access_token="token")
    monkeypatch.setattr(delete_module, "settings", SimpleNamespace(user=user))
    monkeypatch.setattr(_hub_core, "settings", SimpleNamespace(user=user))
    monkeypatch.setattr(
        _hub_core,
        "get_storage_records_for_instance",
        lambda _: [{"root": storage.root_as_str}],
    )
    monkeypatch.setattr(_hub_core, "request_with_auth", request_with_auth)

    if status_code == 200:
        delete_module.delete("owner/hosted", force=True)
        assert local_cleanups == [isettings]
    else:
        with pytest.raises(RuntimeError, match="401 refused"):
            delete_module.delete("owner/hosted", force=True)
        assert mark_file.exists()
        assert local_cleanups == []

    assert requests == [
        (
            "delete",
            f"https://hub.example/api/instances/{isettings._id}",
            {"instance_name": "hosted"},
        )
    ]
