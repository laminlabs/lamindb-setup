from types import SimpleNamespace

import pytest
from lamindb_setup.core._hub_core import _update_storage_with_space
from postgrest.exceptions import APIError


class HubClient:
    def __init__(self, *answers):
        self.answers = list(answers)
        self.updates = []

    def update(self, fields):
        self.updates.append(fields)
        return self

    def execute(self):
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return SimpleNamespace(data=answer)

    def table(self, *_):
        return self

    select = eq = table


SPACE = [{"id": "space-id"}]
STORAGE = [{"id": "storage-id"}]


def test_moves_storage_to_a_space():
    client = HubClient(SPACE, STORAGE)
    _update_storage_with_space("storageuid00", "spaceuid0000", client)
    assert client.updates == [{"space_id": "space-id"}]


def test_moves_storage_to_the_all_space():
    client = HubClient(STORAGE)
    _update_storage_with_space("storageuid00", 12 * "a", client)
    assert client.updates == [{"space_id": None}]


@pytest.mark.parametrize("answers", [([],), (SPACE, [])], ids=["space", "storage"])
def test_raises_if_no_record_matches(answers):
    with pytest.raises(PermissionError):
        _update_storage_with_space("storageuid00", "spaceuid0000", HubClient(*answers))


def test_raises_the_error_of_the_hub():
    refusal = APIError({"message": "row-level security", "code": "42501"})
    with pytest.raises(APIError, match="row-level security"):
        _update_storage_with_space(
            "storageuid00", "spaceuid0000", HubClient(SPACE, refusal)
        )
