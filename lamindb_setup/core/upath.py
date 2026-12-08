"""The `UPath` class."""
# the main class of this module is re-exported and documented as lamindb.UPath
# the location of upath.py in lamindb_setup is for internal use
# or for developers who want to avoid importing lamindb
# this is the same rationale as for the canonical_suffix.py module in lamindb_setup/core

from __future__ import annotations

import builtins
import math
import os
import re
import shutil
import time
import warnings
from collections import defaultdict
from datetime import UTC, datetime
from itertools import chain, islice
from pathlib import Path, PosixPath, PurePosixPath, WindowsPath
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import parse_qs, urlsplit

import fsspec
from upath import UPath
from upath.implementations.cloud import CloudPath, S3Path  # keep CloudPath!
from upath.implementations.local import LocalPath
from upath.registry import register_implementation

from lamindb_setup.errors import StorageNotEmpty

from ._asyncio_write_spin import repair_spurious_write_errors
from ._aws_options import (
    HOSTED_BUCKETS,
    _warn_untrusted_endpoint,
    anonymize_untrusted_endpoint,
    endpoint_is_trusted,
    get_user_aws_options_manager,
)
from ._deprecated import deprecated
from ._gcp_options import get_user_gcp_options_manager
from ._logger import logger
from .canonical_suffix import CanonicalSuffix
from .hashing import HASH_LENGTH, b16_to_b64, hash_from_hashes_list, hash_string

if TYPE_CHECKING:
    from collections.abc import Callable

    from botocore.client import BaseClient
    from fsspec.asyn import AsyncFileSystem
    from fsspec.spec import AbstractFileSystem
    from s3fs import S3FileSystem

    from lamindb_setup.types import AnyPath, AnyPathStr

LocalPathClasses = (PosixPath, WindowsPath, LocalPath)


IS_RUN_FROM_IPYTHON = getattr(builtins, "__IPYTHON__", False)


TRAILING_SEP = (os.sep, os.altsep) if os.altsep is not None else os.sep


BOTO3_CLIENTS: dict[int, BaseClient] = {}


def _ensure_sync_with_fs(
    func: Callable[[], Any], fs: AsyncFileSystem
) -> Callable[[], Any]:
    from inspect import iscoroutinefunction

    if iscoroutinefunction(func):
        from fsspec.asyn import AsyncFileSystem, sync_wrapper

        assert isinstance(fs, AsyncFileSystem)
        return sync_wrapper(func, obj=fs)
    else:
        return func


def s3fs_to_boto3_client(fs: S3FileSystem) -> BaseClient:
    fs_id = id(fs)
    if fs_id in BOTO3_CLIENTS:
        return BOTO3_CLIENTS[fs_id]

    from boto3.session import Session as Boto3Session
    from botocore.config import Config
    from botocore.session import Session

    fs.connect()

    session = Session()
    ignore_attrs = (
        "_credentials",
        "_original_handler",
        "_events",
        "_components",
        "_internal_components",
        "user_agent_name",
        "user_agent_version",
        "user_agent_extra",
    )
    fs_session = fs.session
    for k, v in fs_session.__dict__.items():
        if k not in ignore_attrs:
            session.__dict__[k] = v
    session.session_var_map._session = session
    fs_credentials = fs_session._credentials
    if fs_credentials is not None:
        from aiobotocore.credentials import AioRefreshableCredentials

        is_refreshable = isinstance(fs_credentials, AioRefreshableCredentials)
        if is_refreshable:
            # refresh just in case it is deferrable
            _ensure_sync_with_fs(fs_credentials._refresh, fs)()
        if is_refreshable and (expiry_time := fs_credentials._expiry_time) is not None:
            from botocore.credentials import RefreshableCredentials

            metadata = {
                "access_key": fs_credentials._access_key,
                "secret_key": fs_credentials._secret_key,
                "token": fs_credentials._token,
                "expiry_time": expiry_time.isoformat(),
            }
            # fs_credentials._refresh_using shouldn't be None because expiry_time isn't None
            refresh_using = _ensure_sync_with_fs(fs_credentials._refresh_using, fs)
            session._credentials = RefreshableCredentials.create_from_metadata(
                metadata,
                refresh_using=refresh_using,
                method=fs_credentials.method,
            )
        else:
            from botocore.credentials import Credentials

            session._credentials = Credentials(
                access_key=fs_credentials.access_key,
                secret_key=fs_credentials.secret_key,
                token=fs_credentials.token,
                method=fs_credentials.method,
                account_id=fs_credentials.account_id,
            )
    else:
        session._credentials = None
    boto3_session = Boto3Session(botocore_session=session)

    client_kwargs = fs.client_kwargs
    init_kwargs = {
        "aws_access_key_id": fs.key,
        "aws_secret_access_key": fs.secret,
        "aws_session_token": fs.token,
        "endpoint_url": fs.endpoint_url,
    }
    init_kwargs = {
        key: value
        for key, value in init_kwargs.items()
        if value is not None and value != client_kwargs.get(key)
    }
    if "use_ssl" not in client_kwargs:
        init_kwargs["use_ssl"] = fs.use_ssl
    config_kwargs = fs._prepare_config_kwargs()
    if fs.anon:
        from botocore import UNSIGNED

        drop_keys = {
            "aws_access_key_id",
            "aws_secret_access_key",
            "aws_session_token",
        }
        init_kwargs = {
            key: value for key, value in init_kwargs.items() if key not in drop_keys
        }
        client_kwargs = {
            key: value for key, value in client_kwargs.items() if key not in drop_keys
        }
        config_kwargs["signature_version"] = UNSIGNED
    client = boto3_session.client(
        "s3", config=Config(**config_kwargs), **init_kwargs, **client_kwargs
    )
    BOTO3_CLIENTS[fs_id] = client

    return client


def infer_filesystem(path: AnyPathStr):
    import fsspec  # improve cold start

    path_str = str(path)

    if isinstance(path, UPath):
        fs = path.fs
    else:
        protocol = fsspec.utils.get_protocol(path_str)
        if protocol == "s3":
            fs_kwargs = {"cache_regions": True}
        else:
            fs_kwargs = {}
        fs = fsspec.filesystem(protocol, **fs_kwargs)

    return fs, path_str


# this is needed to avoid CreateBucket permission
class S3FSMap(fsspec.FSMap):
    def __setitem__(self, key, value):
        """Store value in key."""
        key = self._key_to_str(key)
        self.fs.pipe_file(key, fsspec.mapping.maybe_convert(value))


def create_mapper(
    fs,
    url="",
    check=False,
    create=False,
    missing_exceptions=None,
):
    if fsspec.utils.get_protocol(url) == "s3":
        return S3FSMap(
            url, fs, check=check, create=False, missing_exceptions=missing_exceptions
        )
    else:
        return fsspec.FSMap(
            url, fs, check=check, create=create, missing_exceptions=missing_exceptions
        )


class PrintHook:
    # avoid hitting Jupyter IOPub rate limits.
    _print_interval = 0.25  # seconds

    def __init__(
        self,
        objectname: str,
        action: Literal["uploading", "downloading", "synchronizing"],
    ):
        self.objectname = objectname
        self.action = action
        self._print_last = 0.0

        self._flush = not IS_RUN_FROM_IPYTHON

        self._skip_print = "NBPRJ_TEST_NBPATH" in os.environ

    def __call__(self, size: int, value: int, **kwargs):
        if self._skip_print:
            return
        if size == 0:
            progress_in_percent = 100.0
        else:
            progress_in_percent = (value / size) * 100
        # sometimes it doesn't reach 100%, probably due to precision issues
        is_done = progress_in_percent >= 99.9999999999
        now = time.monotonic()
        if not is_done and now - self._print_last < self._print_interval:
            return
        self._print_last = now
        out = f"... {self.action} {self.objectname}: {min(progress_in_percent, 100):4.1f}%"
        end = "\n" if is_done else ""
        try:
            print("\r" + out, end=end, flush=self._flush)
        except Exception:
            # this runs inside the transfer coroutine, so a broken stdout would abort
            # the request mid-body instead of just losing a progress line
            self._skip_print = True


class ProgressCallback(fsspec.callbacks.Callback):
    def __init__(
        self,
        objectname: str,
        action: Literal["uploading", "downloading", "synchronizing"],
        adjust_size: bool = False,
    ):
        assert action in {"uploading", "downloading", "synchronizing"}

        super().__init__()

        self.action = action
        self.hooks = {"print_progress": PrintHook(objectname, action)}
        self.adjust_size = adjust_size

    def absolute_update(self, value):
        pass

    def relative_update(self, inc=1):
        pass

    def update_relative_value(self, inc=1):
        if inc != 0:
            self.value += inc
            self.call()
        else:
            # this is specific to http filesystem
            # for some reason the last update is 0 always
            # sometimes the reported result is less that 100%
            # here 100% is forced manually in this case
            if self.value < 1.0 and self.value >= 0.999:
                self.value = self.size
                self.call()

    def branch(self, path_1, path_2, kwargs):
        if self.adjust_size:
            if Path(path_2 if self.action != "uploading" else path_1).is_dir():
                self.size -= 1
        kwargs["callback"] = ChildProgressCallback(self)

    def branched(self, path_1, path_2, **kwargs):
        self.branch(path_1, path_2, kwargs)
        return kwargs["callback"]

    def wrap(self, iterable):
        if self.adjust_size:
            paths = []
            for lpath, rpath in iterable:
                paths.append((lpath, rpath))
                if Path(lpath).is_dir():
                    self.size -= 1
            self.adjust_size = False
            return paths
        else:
            return iterable

    @classmethod
    def requires_progress(
        cls,
        maybe_callback: fsspec.callbacks.Callback | None,
        print_progress: bool,
        objectname: str,
        action: Literal["uploading", "downloading", "synchronizing"],
        **kwargs,
    ):
        if maybe_callback is None:
            if print_progress:
                return cls(objectname, action, **kwargs)
            else:
                return fsspec.callbacks.NoOpCallback()
        return maybe_callback


class ChildProgressCallback(fsspec.callbacks.Callback):
    def __init__(self, parent: ProgressCallback):
        super().__init__()

        self.parent = parent

    def parent_update(self, inc=1):
        self.parent.update_relative_value(inc)

    def relative_update(self, inc=1):
        self.value += inc
        if self.size != 0:
            self.parent_update(inc / self.size)
        else:
            self.parent_update(1)

    def absolute_update(self, value):
        self.relative_update(value - self.value)


def download_to(
    self,
    local_path: AnyPathStr,
    print_progress: bool = True,
    use_boto3: bool = False,
    **kwargs,
):
    """Download from self (a destination in the cloud) to the local path.

    Args:
        local_path: A local path to download to.
        print_progress: Print progress.
        use_boto3: Use boto3 instead of s3fs to download a single file from s3.
            Ignored if the path is not a file or not in s3
        **kwargs: Additional arguments for the download.
    """
    fs = self.fs
    repair_spurious_write_errors(fs)

    if print_progress and "callback" not in kwargs:
        callback = ProgressCallback(
            PurePosixPath(local_path).name, "downloading", adjust_size=True
        )
        kwargs["callback"] = callback

    protocol = self.protocol
    local_path_str = str(local_path)

    # as of Feb. 2026 s3fs doesn't support concurrent downloading of pieces of a single file
    # so we allow to use boto3 to download large single files as this is much faster than s3fs
    if use_boto3 and protocol == "s3":
        stat_info = kwargs.pop("stat_info", self.stat().as_info())
        if stat_info["type"] == "file":
            boto3_cb: None | Callable[[int], None] = None
            if (
                callback := kwargs.pop("callback", None)
            ) is not None and callback.hooks:
                size = stat_info["size"]
                downloaded = 0

                def boto3_cb(chunk: int):
                    nonlocal downloaded
                    downloaded += chunk
                    for hook in callback.hooks.values():
                        hook(size, downloaded, **callback.kw)

            boto3_client = s3fs_to_boto3_client(fs)

            bucket = self.drive
            key = "/".join(self.parts[1:])
            extra = {**fs.req_kw, **kwargs.pop("ExtraArgs", {})}
            if (version_id := kwargs.pop("version_id", None)) is not None:
                extra["VersionId"] = version_id
            config = kwargs.pop("Config", None)

            boto3_client.download_file(
                bucket,
                key,
                local_path_str,
                Callback=boto3_cb,
                ExtraArgs=extra if extra else None,
                Config=config,
            )
            return

    cloud_path_str = str(self)

    if "recursive" not in kwargs:
        kwargs["recursive"] = True

    # needed due to https://github.com/fsspec/filesystem_spec/issues/1766
    # otherwise fsspec calls fs._ls_real where it reads the body and parses links
    # so the file is downloaded 2 times
    # upath doesn't call fs.ls to infer type, so it is safe to call
    if protocol in {"http", "https"} and self.stat().as_info()["type"] == "file":
        self.fs.use_listings_cache = True
        self.fs.dircache[cloud_path_str] = []

    fs.download(cloud_path_str, local_path_str, **kwargs)


def upload_from(
    self,
    local_path: AnyPathStr,
    create_folder: bool | None = None,
    print_progress: bool = True,
    **kwargs,
) -> UPath:
    """Upload from the local path to `self` (a destination in the cloud).

    If the local path is a directory, recursively upload its contents.

    Args:
        local_path: A local path of a file or directory.
        create_folder: Only applies if `local_path` is a directory and then
            defaults to `True`. If `True`, make a new folder in the destination
            using the directory name of `local_path`. If `False`, upload the
            contents of the directory to to the root-level of the destination.
        print_progress: Print progress.

    Returns:
        The destination path.
    """
    repair_spurious_write_errors(self.fs)

    local_path = Path(local_path)
    local_path_is_dir = local_path.is_dir()
    if create_folder is None:
        create_folder = local_path_is_dir
    if create_folder and not local_path_is_dir:
        raise ValueError("create_folder can only be True if local_path is a directory")

    if print_progress and "callback" not in kwargs:
        callback = ProgressCallback(local_path.name, "uploading")
        kwargs["callback"] = callback

    protocol = self.protocol
    cleanup_cache = False
    source: str | list[str] = local_path.as_posix()
    destination: str | list[str] = self.as_posix()
    if local_path_is_dir:
        if not create_folder:
            source = [
                path.as_posix() for path in local_path.rglob("*") if path.is_file()
            ]
            if len(source) > 1:
                destination = fsspec.utils.other_paths(
                    source, self.as_posix(), exists=False, flatten=False
                )
            else:
                # other_paths doesn't return the correct path if there is only one file
                destination = [
                    (
                        self / Path(source[0]).relative_to(local_path).as_posix()
                    ).as_posix()
                ]
        elif protocol == "s3" and (bucket := self.drive) not in self.fs.dircache:
            # the below lines are to avoid s3fs triggering create_bucket in upload if
            # dirs are present, it allows to avoid the permission error
            self.fs.dircache[bucket] = [{}]
            assert isinstance(destination, str)
            if not destination.endswith(TRAILING_SEP):
                destination += "/"
            cleanup_cache = True
    elif protocol == "s3" and "chunksize" not in kwargs:
        size = local_path.stat().st_size
        MiB = 1024**2
        DEFAULT_CHUNKSIZE = 50 * MiB  # so in s3fs
        if size / DEFAULT_CHUNKSIZE > 10000:  # should be no more than 10k parts for s3
            raw = math.ceil(size / 10000)
            step = 5 * MiB
            rounded = math.ceil(raw / step) * step
            kwargs["chunksize"] = rounded

    self.fs.upload(source, destination, recursive=create_folder, **kwargs)

    if cleanup_cache:
        # normally this is invalidated after the upload but still better to check
        if bucket in self.fs.dircache:
            del self.fs.dircache[bucket]

    if local_path_is_dir and create_folder:
        return self / local_path.name
    else:
        return self


# identifies directory markers in the object list
# this is mainly for gs where fs.find(..., detail=True) returns directory markers
def _is_dir_marker(object_stat: dict) -> bool:
    if "type" in object_stat and object_stat["type"] == "directory":
        return True
    if "size" not in object_stat or "name" not in object_stat:
        return False
    return object_stat["size"] == 0 and object_stat["name"].endswith("/")


def synchronize_to(
    origin: UPath,
    destination: Path,
    error_no_origin: bool = True,
    print_progress: bool = False,
    just_check: bool = False,
    disable_boto3: bool = False,
    **kwargs,
) -> bool:
    """Sync to a local destination path."""
    repair_spurious_write_errors(origin.fs)

    destination = destination.resolve()
    protocol = origin.protocol
    stat_kwargs = {"expand_info": True} if protocol == "hf" else {}
    origin_str = str(origin)
    try:
        cloud_info = origin.fs.stat(origin_str, **stat_kwargs)
        exists = True
        is_dir = cloud_info["type"] == "directory"
    except FileNotFoundError:
        exists = False

    if not exists:
        warn_or_error = f"The original path {origin} does not exist anymore."
        if destination.exists():
            warn_or_error += (
                f"\nHowever, the local path {destination} still exists, you might want"
                " to reupload the object back."
            )
            logger.warning(warn_or_error)
        elif error_no_origin:
            warn_or_error += "\nIt is not possible to synchronize."
            raise FileNotFoundError(warn_or_error)
        return False

    use_size: bool = False
    # use casting to int to avoid problems when the local filesystem
    # discards fractional parts of timestamps
    if protocol == "s3":
        get_modified = lambda file_stat: int(file_stat["LastModified"].timestamp())
    elif protocol == "gs":
        get_modified = lambda file_stat: int(file_stat["mtime"].timestamp())
    elif protocol == "hf":
        get_modified = lambda file_stat: int(file_stat["last_commit"].date.timestamp())
    else:  #  http etc
        use_size = True
        get_modified = lambda file_stat: file_stat["size"]

    if use_size:
        is_sync_needed = lambda cloud_size, local_stat: cloud_size != local_stat.st_size
    else:
        # no need to cast local_stat.st_mtime to int
        # because if it has the fractional part and cloud_mtime doesn't
        # and they have the same integer part then cloud_mtime can't be bigger
        is_sync_needed = (
            lambda cloud_mtime, local_stat: cloud_mtime > local_stat.st_mtime
        )

    local_paths: list[Path] = []
    cloud_stats: dict[str, int]
    if is_dir:
        cloud_stats = {
            file: get_modified(stat)
            for file, stat in origin.fs.find(
                origin_str, detail=True, **stat_kwargs
            ).items()
            if not _is_dir_marker(stat)
        }
        for cloud_path in cloud_stats:
            file_key = PurePosixPath(cloud_path).relative_to(origin.path).as_posix()
            local_paths.append(destination / file_key)
    else:
        cloud_stats = {origin.path: get_modified(cloud_info)}
        local_paths.append(destination)

    # No real files in the cloud folder. Leave an empty local directory.
    if is_dir and not cloud_stats:
        destination_is_dir = destination.is_dir()
        if destination_is_dir and next(destination.iterdir(), None) is None:
            return False
        if just_check:
            return True
        if destination_is_dir:
            shutil.rmtree(destination)
        elif destination.exists():
            destination.unlink()
        destination.mkdir(parents=True)
        return True

    local_paths_all: dict[Path, os.stat_result] = {}
    if destination.exists():
        if is_dir:
            local_paths_all = {
                path: path.stat() for path in destination.rglob("*") if path.is_file()
            }
            if not use_size:
                # cast to int to remove the fractional parts
                # there is a problem when a fractional part is allowed on one filesystem
                # but not on the other
                # so just normalize both to int
                cloud_mts_max: int = max(cloud_stats.values())
                # default=0 for cases where destination is empty
                local_mts_max: int = int(
                    max(
                        (stat.st_mtime for stat in local_paths_all.values()),
                        default=0,
                    )
                )
                if local_mts_max > cloud_mts_max:
                    return False
                elif local_mts_max == cloud_mts_max:
                    if len(local_paths_all) == len(cloud_stats):
                        return False
                    elif just_check:
                        return True
        else:
            local_paths_all = {destination: destination.stat()}

        cloud_files_sync = []
        local_files_sync = []
        for i, (cloud_file, cloud_stat) in enumerate(cloud_stats.items()):
            local_path = local_paths[i]
            if local_path not in local_paths_all or is_sync_needed(
                cloud_stat, local_paths_all[local_path]
            ):
                cloud_files_sync.append(cloud_file)
                local_files_sync.append(local_path.as_posix())
    else:
        cloud_files_sync = list(cloud_stats.keys())
        local_files_sync = [local_path.as_posix() for local_path in local_paths]

    if cloud_files_sync:
        if just_check:
            return True

        callback = ProgressCallback.requires_progress(
            maybe_callback=kwargs.pop("callback", None),
            print_progress=print_progress,
            objectname=destination.name,
            action="synchronizing",
            adjust_size=False,
        )

        use_boto3 = False
        if protocol == "s3" and not is_dir and not disable_boto3:
            # use boto3 to download large single files as this is faster than s3fs
            use_boto3 = kwargs.pop("use_boto3", cloud_info["size"] >= 524288000)

        if use_boto3:
            assert len(local_files_sync) == 1
            origin.download_to(
                local_files_sync[0],
                callback=callback,  # ProgressCallback or passed or NoOpCallback
                use_boto3=True,
                stat_info=cloud_info,
                **kwargs,
            )
        else:
            origin.fs.download(
                cloud_files_sync,
                local_files_sync,
                recursive=False,
                callback=callback,
                **kwargs,
            )
        if not use_size:
            for i, cloud_file in enumerate(cloud_files_sync):
                cloud_mtime = cloud_stats[cloud_file]
                os.utime(local_files_sync[i], times=(cloud_mtime, cloud_mtime))
    else:
        return False

    if is_dir and local_paths_all:
        for path in (path for path in local_paths_all if path not in local_paths):
            path.unlink()
            parent = path.parent
            if next(parent.iterdir(), None) is None:
                parent.rmdir()

    return True


def modified(self) -> datetime | None:
    """Return modified time stamp."""
    mtime = self.fs.modified(str(self))
    if mtime.tzinfo is None:
        mtime = mtime.replace(tzinfo=UTC)
    return mtime.astimezone().replace(tzinfo=None)


def compute_file_tree(
    path: UPath,
    *,
    level: int = -1,
    only_dirs: bool = False,
    n_max_files_per_dir_and_type: int = 100,
    n_max_files: int = 1000,
    include_paths: set[Any] | None = None,
    skip_suffixes: list[str] | None = None,
) -> tuple[str, int]:
    # .exists() helps to separate files from folders for gcsfs
    # otherwise sometimes it has is_dir() True and is_file() True
    if path.protocol == "gs" and not path.exists():
        raise FileNotFoundError

    space = "    "
    branch = "│   "
    tee = "├── "
    last = "└── "
    if skip_suffixes is None:
        skip_suffixes_tuple = ()
    else:
        skip_suffixes_tuple = tuple(skip_suffixes)  # type: ignore
    n_files = 0
    n_directories = 0

    # by default only including registered files
    # need a flag and a proper implementation
    suffixes = set()
    include_dirs = set()
    if include_paths is not None:
        include_dirs = {d for p in include_paths for d in p.parents}
    else:
        include_paths = set()

    def inner(dir_path: UPath, prefix: str = "", level: int = -1):
        nonlocal n_files, n_directories, suffixes
        if level == 0:
            return
        stripped_dir_path = dir_path.as_posix().rstrip("/")
        # do not iterate through zarr directories
        if stripped_dir_path.endswith(skip_suffixes_tuple):
            return
        # this is needed so that the passed folder is not listed
        contents = [
            i
            for i in dir_path.iterdir()
            if i.as_posix().rstrip("/") != stripped_dir_path
        ]
        if only_dirs:
            contents = [d for d in contents if d.is_dir()]
        pointers = [tee] * (len(contents) - 1) + [last]
        n_files_per_dir_and_type = defaultdict(lambda: 0)  # type: ignore
        # TODO: pass strict=False to zip with python > 3.9
        for pointer, child_path in zip(pointers, contents, strict=False):  # type: ignore
            if child_path.is_dir():
                if include_dirs and child_path not in include_dirs:
                    continue
                yield prefix + pointer + child_path.name + "/"
                n_directories += 1
                n_files_per_dir_and_type = defaultdict(lambda: 0)
                extension = branch if pointer == tee else space
                yield from inner(child_path, prefix=prefix + extension, level=level - 1)
            elif not only_dirs:
                if include_paths and child_path not in include_paths:
                    continue
                suffix = CanonicalSuffix.from_path(child_path)
                suffixes.add(suffix)
                n_files_per_dir_and_type[suffix] += 1
                n_files += 1
                if n_files_per_dir_and_type[suffix] == n_max_files_per_dir_and_type:
                    yield prefix + "..."
                elif n_files_per_dir_and_type[suffix] > n_max_files_per_dir_and_type:
                    continue
                else:
                    yield prefix + pointer + child_path.name

    folder_tree = ""
    iterator = inner(path, level=level)
    for line in islice(iterator, n_max_files):
        folder_tree += f"\n{line}"
    if next(iterator, None):
        folder_tree += f"\n... only showing {n_max_files} out of {n_files} files"
    directory_info = "directory" if n_directories == 1 else "directories"
    display_suffixes = ", ".join([f"{suffix!r}" for suffix in suffixes])
    suffix_message = f" with suffixes {display_suffixes}" if n_files > 0 else ""
    message = (
        f"{n_directories} sub-{directory_info} &"
        f" {n_files} files{suffix_message}\n{path.resolve()}{folder_tree}"
    )
    return message, n_files


# adapted from: https://stackoverflow.com/questions/9727673
def view_tree(
    path: UPath,
    *,
    level: int = 2,
    only_dirs: bool = False,
    n_max_files_per_dir_and_type: int = 100,
    n_max_files: int = 1000,
    include_paths: set[Any] | None = None,
    skip_suffixes: list[str] | None = None,
) -> None:
    """Print a visual tree structure of files & directories.

    Args:
        level: If `1`, only iterate through one level, if `2` iterate through 2
            levels, if `-1` iterate through entire hierarchy.
        only_dirs: Only iterate through directories.
        n_max_files: Display limit. Will only show this many files. Doesn't affect count.
        include_paths: Restrict to these paths.
        skip_suffixes: Skip directories with these suffixes.

    Example:

        View the file tree of a directory::

            import lamindb as ln
            dir_path = ln.examples.datasets.generate_cell_ranger_files(
                "sample_001", ln.settings.storage
            )
            ln.UPath(dir_path).view_tree()
            #> 3 subdirectories, 15 files
            #> sample_001
            #> ├── web_summary.html
            #> ├── metrics_summary.csv
            #> ├── molecule_info.h5
            #> ├── filtered_feature_bc_matrix
            #> │   ├── features.tsv.gz
            #> │   ├── barcodes.tsv.gz
            #> │   └── matrix.mtx.gz
            #> ├── analysis
            #> │   └── analysis.csv
            #> ├── raw_feature_bc_matrix
            #> │   ├── features.tsv.gz
            #> │   ├── barcodes.tsv.gz
            #> │   └── matrix.mtx.gz
            #> ├── possorted_genome_bam.bam.bai
            #> ├── cloupe.cloupe
            #> ├── possorted_genome_bam.bam
            #> ├── filtered_feature_bc_matrix.h5
            #> └── raw_feature_bc_matrix.h5
    """
    message, _ = compute_file_tree(
        path,
        level=level,
        only_dirs=only_dirs,
        n_max_files=n_max_files,
        n_max_files_per_dir_and_type=n_max_files_per_dir_and_type,
        include_paths=include_paths,
        skip_suffixes=skip_suffixes,
    )
    logger.print(message)


def to_url(upath: S3Path) -> str:
    """Public storage URL.

    Generates a public URL for an object in an S3 bucket using fsspec's UPath,
    considering the bucket's region.

    Args:
        upath: A `UPath` object representing an S3 path.

    Returns:
        A string containing the public URL to the S3 object.
    """
    if upath.protocol != "s3":
        raise ValueError("The provided UPath must be an S3 path.")
    key = "/".join(upath.parts[1:])
    bucket = upath.drive
    region = get_storage_region(upath)
    if region == "us-east-1":
        return f"https://{bucket}.s3.amazonaws.com/{key}"
    else:
        return f"https://{bucket}.s3-{region}.amazonaws.com/{key}"


def from_auth(cls, path: AnyPathStr) -> UPath:
    """Create an authenticated path object.

    This method makes a request to a LaminHub to obtain standard
    federated AWS credentials for the `UPath` object, compliant with
    `universal_pathlib` and `fsspec`.

    **Note:** This only works for paths inside storage locations whose access is
    managed by LaminHub (:class:`~lamindb.Storage`).
    For paths outside managed storage locations, local or environment credentials are
    used using the standard `UPath` search strategy, from AWS environment variables or AWS configuration files.
    Non-S3 paths are returned unchanged if they are already `UPath` objects.

    Args:
        path: A S3 URI.

    Example:
        Create a path object from a S3 URI with federated AWS credentials::

            upath = ln.UPath.from_auth("s3://managed-bucket/my-folder/")
    """
    return create_path(path)


def cache(self: UPath, cache_key: str | None = None, **kwargs) -> UPath:
    """Return a local cache path and synchronize for cloud paths."""
    from ._settings import settings

    return settings.paths.cloud_to_local(self, cache_key=cache_key, **kwargs)


# Why aren't we subclassing?
#
# The problem is that UPath defines a type system of paths
# Its __new__ method returns instances of different subclasses rather than a UPath object
# If we create a custom subclass naively, subclasses of the parent UPath won't
# be subclasses of our custom subclass
# This makes life really hard in type checks involving local to cloud comparisons, etc.
# Hence, we extend the existing UPath and amend the docs
# Some of this might end up in the original UPath implementation over time, we'll see.


# add custom functions
UPath.modified = property(modified)
UPath.synchronize = deprecated("synchronize_to")(synchronize_to)
UPath.synchronize_to = synchronize_to
UPath.upload_from = upload_from
UPath.to_url = to_url
UPath.download_to = download_to
UPath.view_tree = view_tree
UPath.from_auth = classmethod(from_auth)
UPath.cache = cache
# unfortunately, we also have to do this for the subclasses
Path.view_tree = view_tree  # type: ignore


def _standardize_docstring_paragraphs(doc: str | None) -> str | None:
    """Convert markdown heading sections to paragraph-style labels."""
    if doc is None:
        return None
    # Convert headings like `## Info` or `# Warning` into `Info:` / `Warning:`
    doc = re.sub(r"(?m)^#{1,6}\s+([^\n]+?)\s*$", r"\1:", doc)
    # Normalize markdown-like stylings occasionally used in upstream docs.
    doc = re.sub(r"(?m)^-\[\s*([^\]]+?)\s*\]-\s*$", r"\1:", doc)
    return doc


def _set_doc_from_attr(target: Any, source: Any) -> None:
    target.__doc__ = _standardize_docstring_paragraphs(source.__doc__)


_DOC_COPY_PAIRS = (
    (UPath.glob, Path.glob),
    (UPath.rglob, Path.rglob),
    (UPath.stat, Path.stat),
    (UPath.iterdir, Path.iterdir),
    (UPath.resolve, Path.resolve),
    (UPath.relative_to, Path.relative_to),
    (UPath.exists, Path.exists),
    (UPath.is_dir, Path.is_dir),
    (UPath.is_file, Path.is_file),
    (UPath.unlink, Path.unlink),
)
for target, source in _DOC_COPY_PAIRS:
    _set_doc_from_attr(target, source)

# Keep upstream UPath docs but convert markdown heading sections into plain paragraphs.
_DOC_STANDARDIZE_ATTRS = (
    "parts",
    "parent",
    "parents",
    "drive",
    "cwd",
    "home",
    "joinpath",
    "is_mount",
    "is_junction",
    "is_block_device",
    "is_char_device",
    "is_fifo",
    "is_socket",
    "is_reserved",
    "expanduser",
    "rmdir",
    "replace",
)
for attr_name in _DOC_STANDARDIZE_ATTRS:
    attr = getattr(UPath, attr_name, None)
    if attr is not None and getattr(attr, "__doc__", None):
        try:
            attr.__doc__ = _standardize_docstring_paragraphs(attr.__doc__)
        except (AttributeError, TypeError):
            # Some descriptors can expose docs that are not writable.
            pass
UPath.rename.__doc__ = """Move file, see `fsspec.AbstractFileSystem.mv`.

For example::

    upath = UPath("s3://my-bucket/my-file")
    upath.rename(UPath("s3://my-bucket/my-file-renamed"))
    upath.rename("my-file-renamed")
"""
UPath.__doc__ = """Path-like access to files.

Offers the typical access patterns of file systems and object stores, for example::

    upath = ln.UPath("s3://my-bucket/my-folder/my-file.txt")
    upath.exists()  # file exists in storage

The class is an extension of `universal_pathlib.UPath`.

Args:
    pathlike: A string or `Path` to a local or cloud file or folder.

See Also:
    :meth:`~lamindb.UPath.from_auth`
        If the S3 URI is in an S3 storage managed by LaminHub, use this method to request federated AWS credentials.

Examples
--------

Create a path object from a local file::

    upath = ln.UPath("./my-folder/my-file.txt")

Create a path from a S3 URI::

    upath = ln.UPath("s3://my-bucket/my-folder/my-file.txt")      # create a path that detects local AWS credentials
    upath = ln.UPath.from_auth("s3://managed-bucket/my-folder/")  # create a path that requests federated AWS credentials from LaminHub

Create a path object from a GS URI::

    upath = ln.UPath("gs://my-bucket/my-folder/my-file.txt")

In addition to what `pathlib.Path` and `universal_pathlib.UPath` offer, `ln.UPath` offers the following methods::

    upath.view_tree() # view a file tree
    upath.upload_from("local-file.txt") # upload a local file
    upath.download_to("local-file.txt") # download a file
    upath.synchronize_to("local-folder/") # synchronize a folder

Members
-------

"""

logger.debug("upath.UPath has been patched")

# suppress the warning from upath about hf (huggingface) filesystem
# not being explicitly implemented in upath
warnings.filterwarnings(
    "ignore", module="upath", message=".*'hf' filesystem not explicitly implemented.*"
)


# split query params from path string
def _split_path_query(url: str) -> tuple[str, dict]:
    split_result = urlsplit(url)
    query = parse_qs(split_result.query)
    path = split_result._replace(query="").geturl()
    return path, query


class S3QueryPath(S3Path):
    @classmethod
    def _transform_init_args(cls, args, protocol, storage_options):
        args, protocol, storage_options = super()._transform_init_args(
            args, protocol, storage_options
        )
        arg0 = args[0]
        path, query = _split_path_query(str(arg0))
        for param, param_values in query.items():
            if len(param_values) > 1:
                raise ValueError(f"Multiple values for {param} query parameter")
            else:
                param_value = param_values[0]
                if param in storage_options and param_value != storage_options[param]:
                    raise ValueError(
                        f"Incompatible {param} in query and storage_options"
                    )
                storage_options.setdefault(param, param_value)
        if hasattr(arg0, "storage_options"):
            storage_options = {**arg0.storage_options, **storage_options}

        return (path, *args[1:]), protocol, storage_options

    def is_bucket_versioned(self) -> bool:
        return self.fs.is_bucket_versioned(self.drive)


register_implementation("s3", S3QueryPath, clobber=True)


def get_storage_region(path: S3Path | str) -> str | None:
    upath = UPath(path)

    if upath.protocol != "s3":
        return None

    bucket = upath.drive

    if bucket == "scverse-spatial-eu-central-1":
        return "eu-central-1"
    elif bucket == "lamin-hosted-test":
        return "us-east-1"
    elif f"s3://{bucket}" in HOSTED_BUCKETS:
        return bucket.replace("lamin-", "")

    from botocore.exceptions import ClientError

    if isinstance(path, str):
        import botocore.session
        from botocore.config import Config

        path_part = path.replace("s3://", "")
        # check for endpoint_url in the path string
        if "?" in path_part:
            path_part, query = _split_path_query(path_part)
            endpoint_url = query.get("endpoint_url", [None])[0]
        else:
            query = {}
            endpoint_url = None
        # key and secret in the query are explicit credentials. A session there
        # is not a botocore session, so without a key and secret an untrusted
        # endpoint stays unsigned.
        key = query.get("key", [None])[0]
        secret = query.get("secret", [None])[0]
        untrusted_endpoint = (
            endpoint_url
            if endpoint_url and not endpoint_is_trusted(endpoint_url)
            else None
        )
        session = botocore.session.get_session()
        credentials = session.get_credentials()
        client_kwargs = {}
        if key and secret:
            client_kwargs["aws_access_key_id"] = key
            client_kwargs["aws_secret_access_key"] = secret
            if token := query.get("token", [None])[0]:
                client_kwargs["aws_session_token"] = token
            config = None
        elif untrusted_endpoint:
            _warn_untrusted_endpoint(untrusted_endpoint)
            config = Config(signature_version=botocore.session.UNSIGNED)
        elif credentials is None or credentials.access_key is None:
            config = Config(signature_version=botocore.session.UNSIGNED)
        else:
            config = None
        s3_client = session.create_client(
            "s3", endpoint_url=endpoint_url, config=config, **client_kwargs
        )
        try:
            response = s3_client.head_bucket(Bucket=bucket)
        except ClientError as exc:
            response = getattr(exc, "response", {})
            if response.get("Error", {}).get("Code") == "404":
                raise exc
    else:
        # s3fs uses the path's aiobotocore session when one is set; otherwise an
        # untrusted endpoint must not receive ambient credentials
        upath = anonymize_untrusted_endpoint(upath)
        upath = get_user_aws_options_manager()._path_inject_options(upath)
        try:
            response = upath.fs.call_s3("head_bucket", Bucket=bucket)
        except Exception as exc:
            cause = getattr(exc, "__cause__", None)
            if not isinstance(cause, ClientError):
                raise exc
            response = getattr(cause, "response", {})
            if response.get("Error", {}).get("Code") == "404":
                raise exc

    region = (
        response.get("ResponseMetadata", {})
        .get("HTTPHeaders", {})
        .get("x-amz-bucket-region", None)
    )
    return region


def create_path(path: AnyPathStr, access_token: str | None = None) -> UPath:
    upath = UPath(path).expanduser()

    if upath.protocol == "s3":
        # add managed credentials and other options for AWS s3 paths
        return get_user_aws_options_manager().enrich_path(upath, access_token)

    if upath.protocol in {"gs", "gcs"}:
        # add managed credentials for Google Cloud Storage paths
        return get_user_gcp_options_manager().enrich_path(upath, access_token)

    if upath.protocol in {"http", "https"}:
        # this is needed because by default aiohttp drops a connection after 5 min
        # so it is impossible to download large files
        storage_options = {}
        client_kwargs = upath.storage_options.get("client_kwargs", {})
        if "timeout" not in client_kwargs:
            from aiohttp import ClientTimeout

            client_kwargs = {
                **client_kwargs,
                "timeout": ClientTimeout(sock_connect=30, sock_read=30),
            }
            storage_options["client_kwargs"] = client_kwargs
        # see download_to for the reason
        if "use_listings_cache" not in upath.storage_options:
            storage_options["use_listings_cache"] = True  # type: ignore
        if len(storage_options) > 0:
            return UPath(upath, **storage_options)
    return upath


def fs_for_moving(
    source_path: AnyPathStr, target_path: AnyPathStr, access_token: str | None = None
) -> AbstractFileSystem:
    source_upath = UPath(source_path)
    target_upath = UPath(target_path)

    if source_upath.protocol == "s3" and target_upath.protocol == "s3":
        # if the paths has the same root, check that they have the same managed credentials
        if source_upath.as_posix().startswith(
            tuple(
                p_str
                for p in chain(target_upath.parents, (target_upath,))
                if (p_str := p.as_posix()) not in HOSTED_BUCKETS
            )
        ):
            source_upath = create_path(source_path, access_token=access_token)
            target_upath = create_path(target_path, access_token=access_token)
            # if it is managed and has the same credentials / filesystem, avoid calling s3_fs_for_moving
            if (
                "session" in source_upath.storage_options
                and "session" in target_upath.storage_options
                and (fs := source_upath.fs) is target_upath.fs
            ):
                return fs

        from ._s3_move import s3_fs_for_moving

        fs = s3_fs_for_moving(source_upath, target_upath, access_token=access_token)
        if fs is not None:
            return fs
    # if create_path was called above, it is cached here
    source_upath = create_path(source_path, access_token=access_token)
    target_upath = create_path(target_path, access_token=access_token)

    if (fs := source_upath.fs) is target_upath.fs:
        return fs

    raise ValueError(
        "Cannot move between different filesystems for non-managed storages."
    )


def get_stat_file_cloud(stat: dict, protocol: str, accessor: str | None = None):
    size = stat["size"]
    hash, hash_type = None, None
    if protocol == "gs":
        if accessor is None:
            accessor = "md5Hash" if "md5Hash" in stat else "etag"
        else:
            assert accessor in {"md5Hash", "etag"}
        assert accessor in stat
        hash_candidate = stat[accessor].strip('"=')
        if accessor == "md5Hash":
            # on gs md5 hash is already in base64, convert to b64url
            hash = hash_candidate.replace("+", "-").replace("/", "_")
            hash_type = "md5"
        else:
            # gs etag is an opaque string, better to hash it
            hash = hash_string(hash_candidate)
            hash_type = "md5-etag"
    elif protocol == "s3":
        if accessor is None:
            accessor = "ETag"
        else:
            assert accessor == "ETag"
        assert accessor in stat
        etag = stat[accessor].strip('"=')
        if "-" not in etag:
            # only store hash for non-multipart uploads
            # we can't rapidly validate multi-part uploaded files client-side
            # we can add more logic later down-the-road
            hash = b16_to_b64(etag)
            hash_type = "md5"
        else:
            stripped_etag, suffix = etag.split("-")
            hash = b16_to_b64(stripped_etag)
            hash_type = f"md5-{suffix}"  # this is the S3 chunk-hashing strategy
    elif protocol == "hf":
        if accessor is None:
            accessor = "blob_id"
        else:
            assert accessor == "blob_id"
        assert accessor in stat
        hash = b16_to_b64(stat[accessor])
        hash_type = "sha1"
    elif protocol in {"http", "https"}:
        if accessor is None:
            accessor = "ETag"
        else:
            assert accessor == "ETag"
        if accessor in stat:  # not all urls have ETag
            etag = stat[accessor].strip('"=')
            hash = hash_string(etag)
            hash_type = "md5-etag"

    if hash is not None:
        hash = hash[:HASH_LENGTH]
    return size, hash, hash_type


def get_stat_dir_cloud(path: UPath) -> tuple[int, str | None, str | None, int]:
    protocol = path.protocol
    if protocol in {"http", "https"}:
        # detail=True doesn't return proper stats for http/https directories
        # Apache-style directory indexes expose sort links (e.g. ?C=M;O=A)
        # as pseudo-files in find(). Skip these non-file entries.
        objects = (
            path.fs.info(o)
            for o in path.fs.find(path.as_posix())
            if not re.search(r"\?C=[NMSD];O=[AD]", o)
        )
    else:
        objects = path.fs.find(path.as_posix(), detail=True).values()
    hash, hash_type = None, None
    compute_list_hash = True
    if protocol == "s3":
        accessor = "ETag"
    elif protocol == "gs":
        accessor = None  # use md5Hash or etag depending on what is available
    elif protocol == "hf":
        accessor = "blob_id"
    elif protocol in {"http", "https"}:
        accessor = "ETag"
    else:
        compute_list_hash = False
    sizes = []
    hashes = []
    n_files = 0
    for object in objects:
        # exclude folder markers
        if _is_dir_marker(object):
            continue
        n_files += 1
        if compute_list_hash:
            size, fhash, _ = get_stat_file_cloud(object, protocol, accessor)
            sizes.append(size)
            # this check is effectively only for http/https directories
            if fhash is None:
                compute_list_hash = False
                continue
            hashes.append(fhash)
        else:
            sizes.append(object["size"])
    size = sum(sizes)
    if compute_list_hash:
        hash, hash_type = hash_from_hashes_list(hashes), "md5-d"
    return size, hash, hash_type, n_files


# is as fast as boto3: https://lamin.ai/laminlabs/lamin-site-assets/transform/krGp3hT1f78N5zKv
def check_storage_is_empty(
    root: AnyPathStr, *, raise_error: bool = True, account_for_sqlite_file: bool = False
) -> int:
    from ._settings_storage import mark_storage_root_file

    root_upath = UPath(root)
    root_string = root_upath.as_posix()  # type: ignore
    n_offset_objects = 1  # because of storage_uid.txt file, see mark_storage_root()
    # if the storage_uid.txt was somehow deleted, we restore a dummy version of it
    # because we need it to count files in an empty directory on S3 (otherwise permission error)
    mark_upath = mark_storage_root_file(root_upath)
    if not mark_upath.exists():
        try:
            mark_upath.write_text("was deleted, restored during delete")
        except FileNotFoundError:
            # this can happen if the root is a local non-existing path
            pass
    if account_for_sqlite_file:
        n_offset_objects += 1  # the SQLite file is in the ".lamindb" directory
    if root_string.startswith(HOSTED_BUCKETS):
        # in hosted buckets, count across entire root
        directory_string = root_string
    else:
        # in any other storage location, only count in .lamindb
        if not root_string.endswith("/"):
            root_string += "/"
        directory_string = root_string + ".lamindb"
    # find() can return directory markers. gcsfs includes zero-size
    # directory entries, and S3 can store zero-byte keys ending in "/".
    # Those are real objects, so they count when deciding whether the
    # location can be deleted. File stats and synchronize_to skip them.
    objects = root_upath.fs.find(directory_string)
    if account_for_sqlite_file:
        # ignore exclusion dir for cloud sqlite
        objects = [o for o in objects if "/.lamindb/_exclusion/" not in o]
    n_files = len(objects)
    n_diff = n_files - n_offset_objects
    if n_diff > 0:
        ask_for_deletion = (
            "delete them prior to deleting the storage location"
            if raise_error
            else "consider deleting them"
        )
        message = f"'{directory_string}' contains {n_diff} objects:\n"
        message += "\n".join(
            [
                o
                for o in objects
                if not o.endswith(".lamindb/storage_uid.txt")
                and not (account_for_sqlite_file and o.endswith(".lamindb/lamin.db"))
            ]
        )
        message += f"\n{ask_for_deletion}"
        if raise_error:
            raise StorageNotEmpty(message) from None
        else:
            logger.warning(message)
    return n_diff
