from __future__ import annotations

import os

import nox
from laminci import convert_executable_md_files
from laminci.nox import (
    build_docs,
    login_testuser1,
    login_testuser2,
    run,
    run_pre_commit,
)

nox.options.default_venv_backend = "none"

COVERAGE_ARGS = "--cov=lamindb_setup --cov-append --cov-report=term-missing"


@nox.session
def lint(session: nox.Session) -> None:
    run_pre_commit(session)


@nox.session
@nox.parametrize(
    "group",
    ["hub-local", "hub-prod", "hub-cloud", "core", "connectivity", "docs"],
)
def install(session: nox.Session, group: str) -> None:
    no_deps_packages = "git+https://github.com/laminlabs/pertdb git+https://github.com/laminlabs/lamin-cli"
    # Exercise the actual guard migration until lamindb#4044 is merged.
    lamindb_ref = (
        "@4c9304e43cb878aad7ea10947fcb1b6350cadeaa" if group == "hub-cloud" else ""
    )
    modules_deps = f"""uv pip install --system "lamindb-core[full] @ git+https://github.com/laminlabs/lamindb{lamindb_ref}"
uv pip install --system --no-deps {no_deps_packages}
uv pip install --system git+https://github.com/laminlabs/bionty
"""
    if group == "hub-cloud":
        cmds = (
            modules_deps
            + "uv pip install --system ./laminhub/backend"
            + "\nuv pip install --system ./laminhub/backend/utils"
            + "\nuv pip install --system ./laminhub/backend/services/central"
            + "\nuv pip install --system ./laminhub/backend/services/instancedb"
            + "\nuv pip install --system ./laminhub/backend/services/aws"
            + "\nuv pip install --system ./laminhub/backend/services/aws/lambda_functions/lamindb/utils"
            + "\nuv pip install --system --no-deps ./laminhub/backend/services/instancedb/hubmodule"
        )
        cmds += "\nuv pip install --system s3fs==2026.9.0"  # check the upper bound
    elif group == "docs":
        cmds = modules_deps.strip()
    elif group == "core":
        # check the s3fs upper bound
        cmds = (
            modules_deps
            + "uv pip install --system gcsfs s3fs==2026.9.0 huggingface_hub sqlalchemy"
        )
    elif group == "hub-prod":
        cmds = modules_deps.strip()
        # check the s3fs upper bound
        cmds += """\nuv pip install --system gcsfs s3fs==2026.9.0 huggingface_hub"""
    elif group == "hub-local":
        cmds = modules_deps.strip()
        cmds += "\nuv pip install --system s3fs==2026.9.0"  # check the upper bound
    elif group == "connectivity":
        cmds = modules_deps.strip()
    # current package
    extras = "aws,dev,evolve" if group == "core" else "aws,dev"
    cmds += f"\nuv pip install --system -e '.[{extras}]'"

    # above downgrades django
    if group == "hub-local":
        cmds += "\nuv pip install --system -e ./laminhub/backend"
        cmds += "\nuv pip install --system -e ./laminhub/backend/utils"
        cmds += "\nuv pip install --system -e ./laminhub/backend/services/central"
        cmds += "\nuv pip install --system -e ./laminhub/backend/services/instancedb"
        cmds += "\nuv pip install --system -e ./laminhub/backend/services/aws"
        cmds += "\nuv pip install --system -e ./laminhub/backend/services/aws/lambda_functions/lamindb/utils"
        cmds += "\nuv pip install --system --no-deps -e ./laminhub/backend/services/instancedb/hubmodule"
        # force new supabase
        cmds += "\nuv pip install --system 'supabase>=2.20.0,<=2.24.0'"

    if group == "hub-cloud":
        # Later dependency installs can replace the companion migration revision.
        # Install it last without changing the setup package under test.
        cmds += (
            "\nuv pip install --system --no-deps "
            f"git+https://github.com/laminlabs/lamindb{lamindb_ref}"
        )

    [run(session, line) for line in cmds.splitlines()]


@nox.session
@nox.parametrize(
    "group",
    ["hub-prod", "hub-cloud"],
)
@nox.parametrize(
    "lamin_env",
    ["staging", "prod"],
)
def build(session: nox.Session, group: str, lamin_env: str):
    env = {"LAMIN_ENV": lamin_env, "LAMIN_TESTING": "true"}
    login_testuser1(session, env=env)
    login_testuser2(session, env=env)
    # Docs notebooks are stored as markdown; convert them back to ipynb to run.
    convert_executable_md_files(f"./docs/{group}")
    if group == "hub-prod":
        run(session, f"pytest {COVERAGE_ARGS} ./tests/hub-prod", env=env)
        run(session, f"pytest -s {COVERAGE_ARGS} ./docs/hub-prod", env=env)
    elif group == "hub-cloud":
        # Docs are a separate pytest root, so they do not load tests/hub-cloud/conftest.py.
        env["EXTERNAL_CACHE_DISABLED"] = "true"
        run(session, f"pytest {COVERAGE_ARGS} ./tests/hub-cloud", env=env)
        run(session, f"pytest -s {COVERAGE_ARGS} ./docs/hub-cloud", env=env)


@nox.session
def hub_local(session: nox.Session):
    os.environ["AWS_SECRET_ACCESS_KEY_DEV_S3"] = os.environ["AWS_ACCESS_KEY_ID"]
    # the -n 1 is to ensure that supabase thread exits properly
    run(
        session,
        f"pytest {COVERAGE_ARGS} ./tests/hub-local",
        env=os.environ,
    )


@nox.session
def core(session: nox.Session):
    # we need AWS to retrieve credentials for testuser1, but want to eliminate
    # them after that
    os.environ["AWS_ACCESS_KEY_ID"] = os.environ["TMP_AWS_ACCESS_KEY_ID"]
    os.environ["AWS_SECRET_ACCESS_KEY"] = os.environ["TMP_AWS_SECRET_ACCESS_KEY"]
    login_testuser1(session)
    # mimic anonymous access
    del os.environ["AWS_ACCESS_KEY_ID"]
    del os.environ["AWS_SECRET_ACCESS_KEY"]
    run(session, f"pytest {COVERAGE_ARGS} ./tests/core", env=os.environ)


@nox.session
def evolve(session: nox.Session):
    run(session, f"pytest {COVERAGE_ARGS} ./tests/evolve")


@nox.session
def connectivity(session: nox.Session):
    login_testuser1(session)

    env = {
        "HTTP_PROXY": "http://127.0.0.1:8080",
        "HTTPS_PROXY": "http://127.0.0.1:8080",
        "NO_PROXY": "localhost,127.0.0.1",
    }
    run(session, "pytest ./tests/connectivity", env=env)


@nox.session
def docs(session: nox.Session):
    import lamindb_setup as ln_setup

    login_testuser1(session)
    ln_setup.init(storage="./docsbuild")
    # lndocs strips numeric prefixes only from ipynb files.
    convert_executable_md_files()
    build_docs(session, strip_prefix=True, strict=True)
