from __future__ import annotations

import importlib
import os
import sys
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from urllib.parse import unquote, urlparse
from uuid import UUID

from ._disconnect import disconnect
from ._silence_loggers import silence_loggers
from .core._docs import doc_args
from .core._logger import logger
from .core._settings import settings
from .errors import InstanceNotCreated

if TYPE_CHECKING:
    from lamindb.models import Storage
    from pydantic import PostgresDsn

    from .core._settings_instance import InstanceSettings
    from .core._settings_storage import StorageSettings
    from .core._settings_user import UserSettings
    from .types import AnyPathStr
elif "sphinx" in sys.modules:
    # keep docs signature fidelity when Sphinx evaluates type hints
    PostgresDsn = importlib.import_module("pydantic").PostgresDsn
    AnyPathStr = importlib.import_module("lamindb_setup.types").AnyPathStr
    # Resolve nested forward refs inside AnyPathStr aliases.
    UPath = importlib.import_module("upath").UPath


def get_schema_module_name(module_name, raise_import_error: bool = True) -> str | None:
    import importlib.util

    if module_name == "core":
        return "lamindb"
    name_attempts = [f"lnschema_{module_name.replace('-', '_')}", module_name]
    for name in name_attempts:
        module_spec = importlib.util.find_spec(name)
        if module_spec is not None:
            return name
    message = f"schema module '{module_name}' is not installed → resolve via `pip install {module_name}`"
    if raise_import_error:
        raise ImportError(message)
    return None


def register_storage_in_instance(ssettings: StorageSettings) -> Storage:
    from lamindb.models import Storage

    # how do we ensure that this function is only called passing
    # the managing instance?
    kwargs = {
        "root": ssettings.root_as_str,
        "type": ssettings.type,
        "region": ssettings.region,
        "instance_uid": ssettings.instance_uid,
        "run": None,
        "_skip_preparation": True,
    }
    if ssettings._uid is not None:
        kwargs["uid"] = ssettings._uid
    # this checks if the storage already exists under the hood
    storage = Storage(**kwargs).save()
    return storage


def register_user(usettings: UserSettings, update_user: bool = True) -> None:
    # we have to import this here dynamically because otherwise
    # the except below will fail on re-connect due to reset
    from django.core.exceptions import FieldError
    from django.db.utils import IntegrityError, OperationalError, ProgrammingError
    from lamindb.models import User

    if not update_user and User.objects.filter(uid=usettings.uid).exists():
        return

    try:
        # need to have try except because of integer primary key migration
        user, created = User.objects.update_or_create(
            uid=usettings.uid,
            defaults={
                "handle": usettings.handle,
                "name": usettings.name,
            },
        )
    # for users with only read access, except via ProgrammingError
    # ProgrammingError: permission denied for table lamindb_user
    # IntegrityError: when trying to update a user on a fine-grained access instance
    except (OperationalError, FieldError, ProgrammingError, IntegrityError):
        pass


def register_initial_records(
    isettings: InstanceSettings, usettings: UserSettings
) -> None:
    """Register space, user & storage in DB."""
    from django.db.utils import OperationalError
    from lamindb.models import Branch, Space

    try:
        Space.objects.get_or_create(
            uid=12 * "a",
            name="all",
            description="Every team & user with access to the instance has access.",
        )
        register_user(usettings)
        Branch.objects.get_or_create(
            id=-1,
            uid=12 * "t",
            name="trash",
            description="The trash.",
            created_by_id=1,
        )
        Branch.objects.get_or_create(
            id=0,
            uid=12 * "a",
            name="archive",
            description="The archive.",
            created_by_id=1,
        )
        Branch.objects.get_or_create(
            uid=12 * "m",
            name="main",
            description="The main & default branch of the instance.",
            created_by_id=1,
        )
        register_storage_in_instance(isettings.storage)
    except OperationalError as error:
        logger.warning(f"instance seems not set up ({error})")


ERROR_SQLITE_CACHE = """
Your cached local SQLite file exists, while your cloud SQLite file ({}) doesn't.
Either delete your cache ({}) or add it back to the cloud (if delete was accidental).
"""


def process_connect_response(
    response: tuple | str, instance_identifier: str
) -> tuple[
    UUID,
    Literal[
        "instance-corrupted-or-deleted", "account-not-exists", "instance-not-found"
    ],
]:
    # for internal use when creating instances through CICD
    if isinstance(response, tuple) and response[0] == "instance-corrupted-or-deleted":
        hub_result = response[1]
        instance_state = response[0]
        instance_id = UUID(hub_result["id"])
    else:
        instance_id_str = os.getenv("LAMINDB_INSTANCE_ID_INIT")
        if instance_id_str is None:
            instance_id = uuid.uuid5(uuid.NAMESPACE_URL, instance_identifier)
        else:
            instance_id = UUID(instance_id_str)
        instance_state = response
    return instance_id, instance_state


def process_modules_arg(modules: str | None = None) -> str:
    if modules is None or modules == "":
        return ""
    # currently no actual validation, can add back if we see a need
    # the following just strips white spaces
    to_be_validated = [s.strip() for s in modules.split(",")]
    return ",".join(to_be_validated)


def validate_init_args(
    *,
    storage: AnyPathStr,
    name: str | None = None,
    db: PostgresDsn | None = None,
    modules: str | None = None,
    _test: bool = False,
    _write_settings: bool = True,
    _user: UserSettings | None = None,
) -> tuple[
    str,
    UUID,
    Literal[
        "connected",
        "instance-corrupted-or-deleted",
        "account-not-exists",
        "instance-not-found",
    ],
    str,
]:
    from .core._settings_instance import should_contact_hub_during_init
    from .core._settings_store import instance_settings_file

    if storage is None:
        raise SystemExit("✗ `storage` argument can't be `None`")
    # should be called as the first thing
    name_str = infer_instance_name(storage=storage, name=name, db=db)
    owner_str = settings.user.handle if _user is None else _user.handle
    # test whether instance exists by trying to load it
    instance_slug = f"{owner_str}/{name_str}"
    settings_file = instance_settings_file(name_str, owner_str)
    should_skip_hub_contact = (
        not settings_file.exists()
        and not should_contact_hub_during_init(root=storage, db=db)
    )
    response: str | tuple | None
    if should_skip_hub_contact:
        response = "instance-not-found"
    else:
        from ._connect_instance import connect

        response = connect(
            instance_slug,
            _db=db,
            _raise_not_found_error=False,
            _test=_test,
            _write_settings=_write_settings,
            _user=_user,
        )
    instance_id: UUID
    instance_state: Literal[
        "connected",
        "instance-corrupted-or-deleted",
        "account-not-exists",
        "instance-not-found",
    ]
    if response is None:
        instance_state, instance_id = "connected", settings.instance._id
    else:
        instance_id, instance_state = process_connect_response(response, instance_slug)
    modules = process_modules_arg(modules)
    return name_str, instance_id, instance_state, instance_slug


DEFAULT_STORAGE_PATH = "./storage"
DOC_STORAGE_ARG = (
    "A local or remote folder (`'s3://...'` or `'gs://...'`). "
    f"Defaults to `{DEFAULT_STORAGE_PATH}`."
)
DOC_INSTANCE_NAME = "Instance name. If no storage location is passed, uses the current working directory name (like git). Otherwise uses the name of the storage location."
DOC_DB = "PostgreSQL connection URI. Defaults to `None`, which implies an SQLite file in the storage location."
DOC_MODULES = "Comma-separated string of schema modules."
DOC_LOW_LEVEL_KWARGS = "Keyword arguments for low-level control."


def _mark_postgres_db_as_template() -> None:
    from django.db import connection

    database_name = connection.settings_dict["NAME"]
    quoted_database_name = connection.ops.quote_name(database_name)
    with connection.cursor() as cursor:
        template_ready = False
        cursor.execute(
            f"ALTER DATABASE {quoted_database_name} "
            "WITH IS_TEMPLATE TRUE ALLOW_CONNECTIONS FALSE"
        )
        try:
            cursor.execute(
                "SELECT EXISTS ("
                "SELECT 1 FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid <> pg_backend_pid()"
                ")"
            )
            if cursor.fetchone()[0]:
                raise RuntimeError(
                    "The template database has other open connections; close them and retry."
                )
            template_ready = True
        finally:
            if not template_ready:
                cursor.execute(
                    f"ALTER DATABASE {quoted_database_name} "
                    "WITH IS_TEMPLATE FALSE ALLOW_CONNECTIONS TRUE"
                )


def init_template_database(
    *,
    uri: PostgresDsn,
    modules: str | None = None,
) -> None:
    """Initialize an existing PostgreSQL database as a schema-only template.

    Run this in a process without a connected LaminDB instance. On success, the
    database is marked as a PostgreSQL template and further connections are
    disabled.
    """
    from django.conf import settings as django_settings

    from .core import django as django_lamin
    from .core._settings_instance import InstanceSettings

    if django_lamin.IS_SETUP or django_settings.configured:
        raise RuntimeError(
            "init_template_database() requires a process without configured Django settings."
        )
    if uri is None or not str(uri).lower().startswith("postgresql://"):
        raise ValueError("`uri` must be a PostgreSQL connection URI.")
    database_name = unquote(urlparse(str(uri)).path.lstrip("/"))
    if not database_name or database_name in {"postgres", "template0", "template1"}:
        raise ValueError("`uri` must name a dedicated PostgreSQL database.")

    isettings = InstanceSettings(
        id=UUID(int=0),
        owner="none",
        name="none",
        db=uri,
        modules=process_modules_arg(modules),
    )

    previous_isettings = settings._instance_settings
    settings._instance_settings = isettings
    try:
        isettings._init_db()
        _mark_postgres_db_as_template()
    finally:
        settings._instance_settings = previous_isettings
        django_lamin.IS_MIGRATING = False


@doc_args(DOC_STORAGE_ARG, DOC_INSTANCE_NAME, DOC_DB, DOC_MODULES, DOC_LOW_LEVEL_KWARGS)
def init(
    *,
    storage: AnyPathStr = DEFAULT_STORAGE_PATH,
    name: str | None = None,
    db: PostgresDsn | None = None,
    modules: str | None = None,
    **kwargs,
) -> None:
    """Init a LaminDB instance.

    Args:
        storage: {}
        name: {}
        db: {}
        modules: {}
        **kwargs: {}

    See Also:
        Init an instance via the CLI, see `here <https://docs.lamin.ai/cli#init>`__.
    """
    from ._check_setup import _check_instance_setup
    from ._connect_instance import (
        reset_django_module_variables,
        validate_connection_state,
    )
    from .core._settings_instance import (
        InstanceSettings,
        should_register_instance_on_hub,
    )
    from .core._settings_storage import init_storage

    silence_loggers()

    isettings = None
    ssettings = None
    did_reset_django = False
    created_instance_hub_record = False
    storage_hub_status = None
    wrote_instance_files = False

    _write_settings: bool = kwargs.get("_write_settings", True)
    if modules is None:
        modules = kwargs.get("schema", None)
    _test: bool = kwargs.get("_test", False)
    _resource_db_server_id: UUID | None = kwargs.get("_resource_db_server_id", None)
    # Create the hub instance as public before storage is registered.
    _public: bool = kwargs.get("_public", False)

    # use this user instead of settings.user
    # contains access_token
    _user: UserSettings | None = kwargs.get("_user", None)
    user_handle: str = settings.user.handle if _user is None else _user.handle
    user__uuid: UUID = settings.user._uuid if _user is None else _user._uuid  # type: ignore
    access_token: str | None = None if _user is None else _user.access_token

    try:
        name_str, instance_id, instance_state, _ = validate_init_args(
            storage=storage,
            name=name,
            db=db,
            modules=modules,
            _test=_test,
            _write_settings=_write_settings,
            _user=_user,  # will get from settings.user if _user is None
        )
        if instance_state == "connected":
            return None
        if _check_instance_setup() and not _test:
            did_reset_django, _ = validate_connection_state(
                user_handle, name_str, init=True
            )
        elif _write_settings:
            disconnect(mute=True)
        isettings = InstanceSettings(
            id=instance_id,  # type: ignore
            owner=user_handle,
            name=name_str,
            db=db,
            modules=modules,
            # to lock passed user in isettings._cloud_sqlite_locker.lock()
            _locker_user=_user,  # only has effect if cloud sqlite
        )
        register_on_hub = should_register_instance_on_hub(
            root=storage,
            db=db,
            instance_state=instance_state,
        )
        if register_on_hub:
            from .core._hub_core import init_instance_hub

            created_instance_hub_record = init_instance_hub(
                isettings,
                account_id=user__uuid,
                resource_db_server_id=_resource_db_server_id,
                access_token=access_token,
                public=_public,
            )
        ssettings, storage_hub_status = init_storage(
            storage,
            instance_id=instance_id,
            instance_slug=f"{user_handle}/{name_str}",
            init_instance=True,
            register_hub=register_on_hub,
            created_by=user__uuid,
            access_token=access_token,
        )
        isettings._storage = ssettings
        if register_on_hub and not ssettings.is_on_hub:
            raise InstanceNotCreated(
                "Unable to create the instance because failed to register the storage."
            )
        validate_sqlite_state(isettings)
        wrote_instance_files = True
        # why call it here if it is also called in load_from_isettings?
        isettings._persist(
            write_to_disk=_write_settings, write_current_instance_file=False
        )
        dev_dir = None
        if _write_settings:
            dev_dir = Path.cwd().resolve()
            settings.dev_dir = dev_dir
        if _test:
            return None
        isettings._init_db()
        load_from_isettings(
            isettings, init=True, user=_user, write_settings=_write_settings
        )
        if _write_settings and isettings._is_cloud_sqlite:
            isettings._cloud_sqlite_locker.lock()
            logger.warning(
                "locked instance (to unlock and push changes to the cloud SQLite file,"
                " call: lamin disconnect)"
            )
        if did_reset_django:
            reset_django_module_variables()
        if dev_dir is not None:
            logger.important(f"initialized database {isettings.slug} in {dev_dir}")
        else:
            logger.important(f"initialized lamindb: {isettings.slug}")
    except Exception as e:
        from ._delete import (
            _delete_exclusion_dir_if_exists,
            _delete_sqlite_file_if_exists,
            delete_by_isettings,
        )
        from .core._hub_core import delete_instance_record, delete_storage_record

        if isettings is not None and wrote_instance_files:
            try:
                if _write_settings:
                    # deletes also the sqlite file if it exists
                    delete_by_isettings(isettings)
                else:
                    _delete_sqlite_file_if_exists(isettings)
                    settings._instance_settings = None
                _delete_exclusion_dir_if_exists(isettings)
            except Exception as icleanup_err:
                logger.warning(
                    f"internal instance files deletion failed: {icleanup_err}"
                )
        is_authenticated = user_handle != "anonymous" or access_token is not None
        if (
            ssettings is not None
            and ssettings._instance_id is not None
            and (
                created_instance_hub_record
                or storage_hub_status != "hub-record-retrieved"
            )
        ):
            mark_file = "<unresolved mark file>"
            try:
                # uses access_token in ssettings
                mark_file = ssettings._mark_storage_root
                if mark_file.exists():
                    mark_file.unlink(missing_ok=True)
            except Exception as markcleanup_err:
                logger.warning(
                    f"failed to delete mark file {mark_file}: {markcleanup_err}"
                )
            if is_authenticated and ssettings.is_on_hub:
                delete_storage_record(ssettings, access_token=access_token)
        if is_authenticated and isettings is not None and created_instance_hub_record:
            delete_instance_record(isettings._id, access_token=access_token)
        raise e
    return None


def load_from_isettings(
    isettings: InstanceSettings,
    *,
    init: bool = False,
    user: UserSettings | None = None,
    write_settings: bool = True,
) -> None:
    from .core._setup_bionty_sources import write_bionty_sources

    user = settings.user if user is None else user

    if init:
        # during init space, user and storage need to be registered
        register_initial_records(isettings, user)
        write_bionty_sources(isettings)
        isettings._update_cloud_sqlite_file(unlock_cloud_sqlite=False)
    else:
        # when loading, django is already set up
        #
        # only register user if the instance is connected for the first time in an environment
        # this is our best proxy for that the user might not yet be registered
        if not isettings._get_settings_file().exists():
            # do not try to update the user on fine grained access instances
            # this is blocked anyways, only select and insert are allowed
            register_user(user, update_user=not isettings._fine_grained_access)
    isettings._persist(
        write_to_disk=write_settings, write_current_instance_file=not init
    )
    # clear branch & space cache after reconnecting
    settings._branch = None
    settings._space = None


def validate_sqlite_state(isettings: InstanceSettings) -> None:
    if isettings.dialect != "sqlite":
        return None
    if isettings._sqlite_file.exists():
        raise InstanceNotCreated(
            f"{isettings._sqlite_file} already contains the database of an"
            " instance. Pass another storage location, or delete the file if you don't"
            " need its data."
        )
    if isettings._is_cloud_sqlite and isettings._sqlite_file_local.exists():
        raise RuntimeError(
            ERROR_SQLITE_CACHE.format(
                isettings._sqlite_file, isettings._sqlite_file_local
            )
        )


def infer_instance_name(
    *,
    storage: AnyPathStr,
    name: str | None = None,
    db: PostgresDsn | None = None,
) -> str:
    from .core.upath import UPath

    if name is not None:
        if "/" in name:
            raise ValueError("Invalid instance name: '/' delimiter not allowed.")
        return name
    if db is not None:
        logger.warning("using the sql database name for the instance name")
        # this isn't a great way to access the db name
        # could use LaminDsn instead
        return str(db).split("/")[-1]
    if storage == "create-s3":
        raise ValueError("pass name to init if storage = 'create-s3'")
    if str(storage) == DEFAULT_STORAGE_PATH:
        return Path.cwd().resolve().name.lower()
    storage_path = UPath(storage).resolve()
    name = storage_path.path.rstrip("/").split("/")[-1]
    return name.lower()
