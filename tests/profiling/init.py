import uuid

import pytest
from lamindb_setup import delete, init
from lamindb_setup.errors import InstanceNotFoundError
from laminprofiler import laminprofiler


def _delete_instance(name: str) -> None:
    try:
        delete(name, force=True)
    except InstanceNotFoundError:
        return


@pytest.fixture
def local_instance(tmp_path):
    """Local instance name and storage.

    Teardown stays outside the timed `benchmark.pedantic` rounds.
    """
    name = f"init-profile-{uuid.uuid4().hex[:8]}"
    try:
        yield name, tmp_path / "storage"
    finally:
        _delete_instance(name)


@laminprofiler("0FyyX6cnNSWHHK0a", fail_seconds=1.5)
def profile_init(benchmark, local_instance):
    """Time init() of a local instance."""
    name, storage = local_instance

    def create():
        init(storage=storage, name=name)

    def teardown():
        _delete_instance(name)

    benchmark.pedantic(
        create, teardown=teardown, rounds=1, iterations=1, warmup_rounds=1
    )
