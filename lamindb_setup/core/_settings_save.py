from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, get_args, get_type_hints
from uuid import UUID

from ._settings_store import (
    InstanceSettingsStore,
    UserSettingsStore,
    current_user_settings_file,
    platform_user_storage_settings_file,
    user_settings_file_email,
    user_settings_file_handle,
)

if TYPE_CHECKING:
    from ._settings_user import UserSettings


def save_user_settings(settings: UserSettings):
    type_hints = get_type_hints(UserSettingsStore)
    prefix = "lamin_user_"
    save_settings(settings, current_user_settings_file(), type_hints, prefix)
    if settings.email is not None:
        save_settings(
            settings, user_settings_file_email(settings.email), type_hints, prefix
        )
    if settings.handle is not None and settings.handle != "anonymous":
        save_settings(
            settings, user_settings_file_handle(settings.handle), type_hints, prefix
        )


def _coerce_type_for_write(type_: Any) -> Any:
    """Resolve union types to the non-None part for coercion when value is not None."""
    if type_ in (str, bool):
        return type_
    if type_ == (str | None):
        return str
    if type_ == (bool | None):
        return bool
    args = get_args(type_) or ()
    if type(None) in args:
        non_none = next((a for a in args if a is not type(None)), type_)
        return non_none if non_none in (str, bool) else type_
    return type_


def save_settings(
    settings: Any,
    settings_file: Path,
    type_hints: dict[str, Any],
    prefix: str,
):
    with open(
        settings_file, "w", opener=lambda path, flags: os.open(path, flags, 0o600)
    ) as f:
        for store_key, type_ in type_hints.items():
            type_ = _coerce_type_for_write(type_)
            if "__" not in store_key:
                if store_key == "model_config":
                    continue
                if store_key == "storage_root":
                    value = settings.storage.root_as_str
                elif store_key == "storage_region":
                    value = settings.storage.region
                else:
                    if store_key in {
                        "db",
                        "schema_str",
                        "name_",
                        "uuid",
                        "id",
                        "api_url",
                        "schema_id",
                        "fine_grained_access",
                        "db_permissions",
                        "is_clone",
                    }:
                        settings_key = f"_{store_key.rstrip('_')}"
                    else:
                        settings_key = store_key
                    # UserSettings.access_token refreshes; _access_token is the stored value
                    if settings_key == "access_token":
                        value = settings._access_token
                    else:
                        value = getattr(settings, settings_key, None)
                if value is None:
                    value = "null"
                elif isinstance(value, UUID):
                    value = value.hex
                else:
                    value = type_(value)
                if isinstance(value, str):
                    value = (
                        value.replace("\\", "\\\\")
                        .replace('"', '\\"')
                        .replace("\n", "\\n")
                        .replace("\r", "\\r")
                    )
                    value = f'"{value}"'
                f.write(f"{prefix}{store_key}={value}\n")


def save_instance_settings(settings: Any, settings_file: Path):
    type_hints = get_type_hints(InstanceSettingsStore)
    prefix = "lamindb_instance_"
    save_settings(settings, settings_file, type_hints, prefix)


def save_platform_user_storage_settings(
    cache_path: Path | str | None, settings_file: Path | str | None = None
):
    cache_path = "null" if cache_path is None else cache_path
    if isinstance(cache_path, Path):  # also True for local UPath
        cache_path = cache_path.as_posix()
    if settings_file is None:
        settings_file = platform_user_storage_settings_file()
    with open(settings_file, "w") as f:
        f.write(f"lamindb_cache_path={cache_path}")
