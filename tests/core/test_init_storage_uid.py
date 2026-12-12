from uuid import UUID

from lamindb_setup.core._settings_storage import (
    init_storage,
    mark_storage_root,
    mark_storage_root_file,
)
from lamindb_setup.core.upath import UPath


def test_init_storage_reuses_existing_uid(tmp_path):
    root = UPath(tmp_path)
    uid = "abcdefghij12"
    instance_id = UUID(int=1)
    mark_storage_root_file(root).parent.mkdir(parents=True)
    assert (
        mark_storage_root(root, uid, instance_id, "owner/instance") == "__is_marked__"
    )
    original_mark = mark_storage_root_file(root).read_text()

    storage, _ = init_storage(
        root,
        instance_id=instance_id,
        instance_slug="owner/instance",
        uid=uid,
    )

    assert storage.uid == uid
    assert storage._instance_id == instance_id
    assert mark_storage_root_file(root).read_text() == original_mark
