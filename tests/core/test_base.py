from lamindb_setup import logger
from lamindb_setup.core._settings_instance import sanitize_git_repo_url


def test_logger():
    logger.set_verbosity(2)
    assert logger._verbosity == 2


def test_sanitize_git_repo_url():
    assert (
        sanitize_git_repo_url("https://github.com/laminlabs/lamindb-setup.git")
        == "https://github.com/laminlabs/lamindb-setup"
    )
    assert (
        sanitize_git_repo_url("https://github.com/laminlabs/lamindb-setup")
        == "https://github.com/laminlabs/lamindb-setup"
    )
