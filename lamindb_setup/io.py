from __future__ import annotations

import io
import json
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING

from django.db import models, transaction

if TYPE_CHECKING:
    from collections.abc import Iterable
    from typing import Any, Literal

# The built-in `all` space. Instance init inserts it first, so its id is 1.
DEFAULT_EXPORT_SPACE_ID = 1


def _import_schema_module(module_name: str):
    try:
        return import_module(module_name)
    except ImportError:
        return import_module(f"lnschema_{module_name.replace('-', '_')}")


def _get_registries(module_name: str) -> list[str]:
    """Get registry class names from a module."""
    schema_module = _import_schema_module(module_name)

    # Ensure that models are loaded; we've observed empty exports otherwise
    from django.db import models

    return [
        name
        for name in dir(schema_module.models)
        if (
            name[0].isupper()
            and isinstance(cls := getattr(schema_module.models, name, None), type)
            and issubclass(cls, models.Model)
            # Table names starting with `None_` are abstract base classes or Django mixins
            and not cls._meta.db_table.startswith("None_")  # type: ignore
        )
    ]


def _quote_ident(name: str) -> str:
    from django.db import connection

    return connection.ops.quote_name(name)


def _sql_int_list(values: list[int]) -> str:
    if not values:
        raise ValueError("at least one space id is required")
    rendered: list[str] = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"space id must be an int, got {value!r}")
        rendered.append(str(value))
    return ", ".join(rendered)


def _has_space_column(model: type[models.Model]) -> bool:
    return any(field.column == "space_id" for field in model._meta.concrete_fields)


def _resolve_remote_model(registry: type[models.Model], remote: Any) -> Any:
    if not isinstance(remote, str):
        return remote
    from django.apps import apps

    if "." in remote:
        return apps.get_model(remote)
    return apps.get_model(registry._meta.app_label, remote)


def _export_where(registry: type[models.Model], space_ids: list[int]) -> str | None:
    """SQL predicate limiting a table to the exported spaces.

    Tables with `space_id` are filtered on that column. The space registry is
    filtered on its primary key. Other tables keep a row only when every foreign
    key into a space-scoped table points at an included space, so link rows and
    attached blocks cannot publish records from a restricted space.
    """
    id_list = _sql_int_list(space_ids)
    if _has_space_column(registry):
        return f"{_quote_ident('space_id')} IN ({id_list})"
    if registry._meta.db_table == "lamindb_space":
        return f"{_quote_ident(registry._meta.pk.column)} IN ({id_list})"

    conditions: list[str] = []
    for field in registry._meta.concrete_fields:
        if getattr(field, "remote_field", None) is None:
            continue
        remote = _resolve_remote_model(registry, field.related_model)
        column = _quote_ident(field.column)
        if remote._meta.db_table == "lamindb_space":
            predicate = f"{column} IN ({id_list})"
        elif _has_space_column(remote):
            pk = getattr(remote._meta.pk, "column", None)
            if not pk:
                continue
            predicate = (
                f"{column} IN (SELECT {_quote_ident(pk)} FROM "
                f"{_quote_ident(remote._meta.db_table)} "
                f"WHERE {_quote_ident('space_id')} IN ({id_list}))"
            )
        else:
            continue
        if field.null:
            predicate = f"{column} IS NULL OR {predicate}"
        conditions.append(f"({predicate})")
    if not conditions:
        return None
    return " AND ".join(conditions)


def _fetch_space_rows() -> list[tuple[int, str, str]]:
    from django.db import connection, transaction
    from django.db.utils import DatabaseError

    try:
        with transaction.atomic():
            with connection.cursor() as cursor:
                cursor.execute("SELECT id, uid, name FROM lamindb_space")
                rows: list[tuple[int, str, str]] = []
                for row in cursor.fetchall():
                    rows.append((int(row[0]), str(row[1]), str(row[2])))
                return rows
    except DatabaseError:
        return []


def _looks_like_space(value: Any) -> bool:
    return hasattr(value, "id") and not isinstance(value, str | bytes | int)


def _flatten_space_arg(space: Any) -> list[Any]:
    from collections.abc import Iterable

    if space is None:
        return []
    if isinstance(space, bool):
        raise TypeError("`space` must be a space id, uid, name, or Space record")
    if isinstance(space, int | str) or _looks_like_space(space):
        return [space]
    if isinstance(space, Iterable):
        return list(space)
    raise TypeError(
        "`space` must be a space id, uid, name, Space record, or a list of those, "
        f"not {type(space).__name__}"
    )


def _space_id_for_token(token: str, rows: list[tuple[int, str, str]]) -> int:
    if not rows:
        raise ValueError(f"space {token!r} was not found")
    uid_hits = [row[0] for row in rows if row[1] == token]
    if len(uid_hits) == 1:
        return uid_hits[0]
    name_hits = [row[0] for row in rows if row[2].lower() == token.lower()]
    if len(name_hits) == 1:
        return name_hits[0]
    if uid_hits or name_hits:
        raise ValueError(f"space {token!r} is ambiguous")
    raise ValueError(f"space {token!r} was not found")


def _coerce_space_id(item: Any, rows: list[tuple[int, str, str]]) -> int:
    if isinstance(item, bool):
        raise TypeError("`space` must be a space id, uid, name, or Space record")
    if isinstance(item, int):
        return item
    if isinstance(item, str):
        return _space_id_for_token(item, rows)
    if _looks_like_space(item):
        space_id = getattr(item, "id", None)
        if space_id is None:
            raise ValueError("space record is not saved")
        return int(space_id)
    raise TypeError(
        "`space` values must be a space id, uid, name, or Space record, "
        f"not {type(item).__name__}"
    )


def _resolve_export_space_ids(
    space: Any = None,
    rows: list[tuple[int, str, str]] | None = None,
) -> list[int]:
    """Space ids to export. Always includes the `all` space (id=1).

    `space` adds further spaces, the same way queries include another branch
    alongside `main`. Accepts an id, uid, name, Space record, or a list of those.
    """
    items = _flatten_space_arg(space)
    if rows is None and items:
        rows = _fetch_space_rows()
    rows = rows or []
    space_ids = [DEFAULT_EXPORT_SPACE_ID]
    for item in items:
        space_id = _coerce_space_id(item, rows)
        if space_id not in space_ids:
            space_ids.append(space_id)
    if items:
        known = {row[0] for row in rows}
        missing = [space_id for space_id in space_ids if space_id not in known]
        if missing:
            rendered = ", ".join(str(space_id) for space_id in missing)
            raise ValueError(f"unknown space id(s): {rendered}")
    return space_ids


def _extra_space_warning(
    space_ids: list[int], rows: list[tuple[int, str, str]]
) -> str | None:
    extra = [
        (space_id, name)
        for space_id, _uid, name in rows
        if space_id != DEFAULT_EXPORT_SPACE_ID
    ]
    if not extra:
        return None
    included_ids = set(space_ids)
    omitted = [name for space_id, name in extra if space_id not in included_ids]
    included = [name for space_id, name in extra if space_id in included_ids]
    message = "instance has spaces besides 'all'"
    if omitted:
        message += f" ({', '.join(omitted)}) that are excluded from the export"
    if included:
        message += f"; included additional spaces: {', '.join(included)}"
    else:
        message += (
            f". exporting only the 'all' space (space_id={DEFAULT_EXPORT_SPACE_ID}); "
            "pass space to include others"
        )
    return message


def _export_full_table(
    registry_info: tuple[str, str, str | None],
    directory: Path,
    chunk_size: int,
    space_ids: list[int],
) -> list[tuple[str, Path]] | str:
    """Export a registry table to parquet.

    For PostgreSQL, uses COPY TO which streams the table directly to CSV format,
    bypassing query planner overhead and row-by-row conversion (10-50x faster than SELECT).

    For SQLite with large tables, reads in chunks to avoid memory issues when tables exceed available RAM.

    Args:
        registry_info: Tuple of (module_name, model_name, field_name) where `field_name`
            is None for regular tables or the field name for M2M link tables.
        directory: Output directory for parquet files.
        chunk_size: Maximum rows per chunk for SQLite large tables.
        space_ids: Space ids to keep. Tables with `space_id` export only these rows.

    Returns:
        String identifier for single-file exports, or list of (table_name, chunk_path) tuples for chunked exports that need merging.
    """
    import pandas as pd
    from django.db import connection

    import lamindb_setup as ln_setup

    module_name, model_name, field_name = registry_info
    schema_module = _import_schema_module(module_name)
    registry = getattr(schema_module.models, model_name)

    if field_name:
        registry = getattr(registry, field_name).through

    table_name = registry._meta.db_table
    where = _export_where(registry, space_ids)
    where_sql = f" WHERE {where}" if where else ""

    try:
        if ln_setup.settings.instance.dialect == "postgresql":
            buffer = io.BytesIO()
            if where:
                copy_sql = (
                    f'COPY (SELECT * FROM "{table_name}" WHERE {where}) '
                    "TO STDOUT WITH (FORMAT CSV, HEADER TRUE)"
                )
            else:
                copy_sql = (
                    f'COPY "{table_name}" TO STDOUT WITH (FORMAT CSV, HEADER TRUE)'
                )
            # cursor.copy() bypasses execute wrappers. Atomic.__enter__ calls
            # set_token, and the transaction stays open until COPY finishes.
            with transaction.atomic():
                with connection.cursor() as cursor:
                    cursor.execute("SET statement_timeout = 0")
                    with cursor.copy(copy_sql) as copy:
                        for chunk in copy:
                            # psycopg 3 yields memoryview chunks, which have no decode().
                            buffer.write(bytes(chunk))
            buffer.seek(0)
            # Prevent pandas from converting empty strings to float NaN (which PyArrow rejects)
            df = pd.read_csv(buffer, keep_default_na=False)
            # Convert object columns to string to handle mixed types from data corruption,
            # schema migrations, or manual SQL inserts. PyArrow rejects mixed-type objects.
            df = df.astype(
                {col: str for col in df.columns if df[col].dtype == "object"}
            )
            df.to_parquet(directory / f"{table_name}.parquet", compression=None)
            return (
                f"{module_name}.{model_name}.{field_name}"
                if field_name
                else f"{module_name}.{model_name}"
            )
        else:
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore", message="Skipped unsupported reflection"
                )
                row_count = pd.read_sql(
                    f"SELECT COUNT(*) as count FROM {table_name}{where_sql}",
                    ln_setup.settings.instance.db,
                ).iloc[0]["count"]

                if row_count > chunk_size:
                    chunk_files = []
                    num_chunks = (row_count + chunk_size - 1) // chunk_size
                    for chunk_id in range(num_chunks):
                        offset = chunk_id * chunk_size
                        df = pd.read_sql(
                            f"SELECT * FROM {table_name}{where_sql} "
                            f"LIMIT {chunk_size} OFFSET {offset}",
                            ln_setup.settings.instance.db,
                        )
                        chunk_file = (
                            directory / f"{table_name}_chunk_{chunk_id}.parquet"
                        )
                        df = df.astype(
                            {
                                col: str
                                for col in df.columns
                                if df[col].dtype == "object"
                            }
                        )
                        df.to_parquet(chunk_file, compression=None)
                        chunk_files.append((table_name, chunk_file))
                    return chunk_files
                if where:
                    df = pd.read_sql(
                        f"SELECT * FROM {table_name}{where_sql}",
                        ln_setup.settings.instance.db,
                    )
                else:
                    df = pd.read_sql_table(table_name, ln_setup.settings.instance.db)
                df = df.astype(
                    {col: str for col in df.columns if df[col].dtype == "object"}
                )
                df.to_parquet(directory / f"{table_name}.parquet", compression=None)
                return (
                    f"{module_name}.{model_name}.{field_name}"
                    if field_name
                    else f"{module_name}.{model_name}"
                )
    except (ValueError, pd.errors.DatabaseError):
        raise ValueError(
            f"Table '{table_name}' was not found. The instance might need to be migrated."
        ) from None


def export_db(
    module_names: Iterable[str] | None = None,
    *,
    output_dir: str | Path | None = None,
    max_workers: int = 8,
    chunk_size: int = 500_000,
    space: int | str | Iterable[int | str] | None = None,
) -> None:
    """Export registry tables and many-to-many link tables to parquet files.

    Rows are limited to the built-in `all` space (`space_id=1`) unless `space`
    adds more. This is the same idea as including another branch alongside
    `main`: the default stays included, and the argument only adds to it.
    A `Space` record is accepted as well as an id, uid, or name.

    Tables with a `space_id` column export only those spaces. The space registry
    itself is limited to them. Link tables and attached blocks, which have no
    `space_id`, keep a row only when every link into a space-scoped table points
    at an included space. Tables with no space relationship are exported in full.

    Args:
        module_names: Module names to export (e.g., ["lamindb", "bionty", "pertdb"]).
            Defaults to "lamindb" if not provided.
        output_dir: Directory path for exported parquet files.
        max_workers: Number of parallel processes.
        chunk_size: Number of rows per chunk for large tables.
        space: Additional spaces to export besides `all`. An id, uid, name,
            Space record, or a list of those.
    """
    import pandas as pd
    from rich.progress import Progress

    import lamindb_setup as ln_setup

    space_rows = _fetch_space_rows()
    space_ids = _resolve_export_space_ids(space, space_rows)
    warning = _extra_space_warning(space_ids, space_rows)
    if warning is not None:
        ln_setup.logger.warning(warning)

    if output_dir is None:
        output_dir = f"./{ln_setup.settings.instance.name}_export/"

    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)

    module_names = module_names or ["lamindb"]
    modules = {name: _get_registries(name) for name in module_names}

    tasks = []
    for module_name, model_names in modules.items():
        schema_module = _import_schema_module(module_name)
        for model_name in model_names:
            registry = getattr(schema_module.models, model_name)
            tasks.append((module_name, model_name, None))
            for field in registry._meta.many_to_many:
                tasks.append((module_name, model_name, field.name))

    chunk_files_by_table: dict[str, list[Path]] = {}

    with Progress() as progress:
        task_id = progress.add_task("Exporting", total=len(tasks))

        # This must be a ThreadPoolExecutor and not a ProcessPoolExecutor to inherit JWTs
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(
                    _export_full_table, task, directory, chunk_size, space_ids
                ): task
                for task in tasks
            }

            for future in as_completed(futures):
                result = future.result()
                if isinstance(result, list):
                    for table_name, chunk_file in result:
                        chunk_files_by_table.setdefault(table_name, []).append(
                            chunk_file
                        )
                progress.advance(task_id)

    for table_name, chunk_files in chunk_files_by_table.items():
        merged_df = pd.concat([pd.read_parquet(f) for f in sorted(chunk_files)])
        merged_df.to_parquet(directory / f"{table_name}.parquet", compression=None)
        for chunk_file in chunk_files:
            chunk_file.unlink()


def count_instance_records(
    space: int | str | Iterable[int | str] | None = None,
) -> dict[str, int]:
    """Count SQLRecord rows that `export_db` would include.

    Uses the same space filter as `export_db`: the `all` space (`space_id=1`)
    plus any spaces passed in `space`.

    Args:
        space: Additional spaces to count besides `all`. An id, uid, name,
            Space record, or a list of those. Same meaning as in `export_db`.

    Returns:
        Mapping of `app_label.ModelName` to the record count.
    """
    from django.apps import apps
    from django.db import OperationalError, ProgrammingError, connection
    from lamindb.models import SQLRecord

    import lamindb_setup as ln_setup

    space_ids = _resolve_export_space_ids(space)

    def _count_model(model: type[models.Model]) -> tuple[str, int]:
        table_name = f"{model._meta.app_label}.{model.__name__}"
        try:
            where = _export_where(model, space_ids)
            sql = f"SELECT COUNT(*) FROM {_quote_ident(model._meta.db_table)}"
            if where:
                sql += f" WHERE {where}"
            with connection.cursor() as cursor:
                cursor.execute(sql)
                return table_name, int(cursor.fetchone()[0])
        except (OperationalError, ProgrammingError) as e:
            ln_setup.logger.warning(f"Could not count {table_name}: {e}")
            return table_name, 0

    registries = [model for model in apps.get_models() if issubclass(model, SQLRecord)]
    with ThreadPoolExecutor(max_workers=10) as executor:
        results = executor.map(_count_model, registries)
    return dict(results)


def compare_record_counts(
    original: dict[str, int], clone: dict[str, int]
) -> dict[str, tuple[int, int]]:
    """Compare record counts and return mismatches.

    A difference of 1 is allowed because snapshot tracking can create a record
    while the clone is being built.
    """
    mismatches = {}
    for table in set(original) | set(clone):
        orig_count = original.get(table, 0)
        clone_count = clone.get(table, 0)
        if abs(clone_count - orig_count) > 1:
            mismatches[table] = (orig_count, clone_count)
    return mismatches


def _serialize_value(val):
    """Convert value to JSON string if it's a dict, list, or numpy array, otherwise return as-is."""
    # keep dynamic import to minimize import time
    import numpy as np

    if isinstance(val, (dict, list, np.ndarray)):
        return json.dumps(
            val, default=lambda o: o.tolist() if isinstance(o, np.ndarray) else None
        )
    return val


def _import_registry(
    registry: type[models.Model],
    directory: Path,
    if_exists: Literal["fail", "replace", "append"] = "replace",
) -> None:
    """Import a single registry table from parquet.

    For PostgreSQL, uses COPY FROM which bypasses SQL parsing and writes directly to
    table pages (20-50x faster than multi-row INSERTs).

    For SQLite, uses multi-row INSERTs with dynamic chunking to stay under the 999
    variable limit (2-5x faster than single-row INSERTs).
    """
    import numpy as np
    import pandas as pd
    from django.db import connection

    table_name = registry._meta.db_table
    parquet_file = directory / f"{table_name}.parquet"

    if not parquet_file.exists():
        return

    df = pd.read_parquet(parquet_file)

    old_foreign_key_columns = [col for col in df.columns if col.endswith("_old")]
    if old_foreign_key_columns:
        df = df.drop(columns=old_foreign_key_columns)

    for col in df.columns:
        if df[col].dtype == "object":
            mask = df[col].apply(lambda x: isinstance(x, (dict, list, np.ndarray)))
            if mask.any():
                df.loc[mask, col] = df.loc[mask, col].map(_serialize_value)

    for field in registry._meta.fields:
        # Convert PostgreSQL boolean string literals ('t'/'f') to Python booleans for SQLite compatibility
        if field.get_internal_type() == "BooleanField" and field.column in df.columns:
            df[field.column] = df[field.column].map(
                {"t": True, "f": False, True: True, False: False, None: None}
            )

        # PostgreSQL CSV export writes NULL as empty string; convert back to None for nullable fields
        if field.null and field.column in df.columns:
            df[field.column] = df[field.column].replace("", None)

        # Convert numeric fields from strings to proper types for SQLite
        if (
            field.get_internal_type()
            in (
                "IntegerField",
                "BigIntegerField",
                "PositiveIntegerField",
                "FloatField",
                "DecimalField",
            )
            and field.column in df.columns
        ):
            df[field.column] = pd.to_numeric(df[field.column], errors="coerce")

    if if_exists == "append":
        # Fill NULL values in NOT NULL columns to handle schema mismatches between postgres source and SQLite target
        # This allows importing data where fields were nullable
        for field in registry._meta.fields:
            if field.column in df.columns and not field.null:
                df[field.column] = df[field.column].fillna("").infer_objects(copy=False)

    if df.empty:
        return

    if if_exists == "append":
        # Clear existing data before import
        # When appending we would run into duplicate errors because of existing values like branches etc
        with connection.cursor() as cursor:
            cursor.execute(f'DELETE FROM "{table_name}"')

    if connection.vendor == "postgresql":
        columns = df.columns.tolist()
        column_names = ", ".join(f'"{col}"' for col in columns)

        buffer = io.StringIO()
        df.to_csv(buffer, index=False, header=False, sep="\t", na_rep="\\N")
        buffer.seek(0)

        with connection.cursor() as cursor:
            if if_exists == "replace":
                cursor.execute(f'DELETE FROM "{table_name}"')
            elif if_exists == "fail":
                cursor.execute(f'SELECT COUNT(*) FROM "{table_name}"')
                if cursor.fetchone()[0] > 0:
                    raise ValueError(f"Table {table_name} already contains data")

            with cursor.copy(
                "COPY "
                f'"{table_name}" ({column_names}) '
                "FROM STDIN WITH (FORMAT CSV, DELIMITER E'\\t', NULL '\\N')"
            ) as copy:
                copy.write(buffer.read())
    else:
        num_cols = len(df.columns)
        max_vars = 900  # SQLite has a limit of 999 variables per statement
        chunksize = max(1, max_vars // num_cols)

        # Always use append mode since we set up the tables from a fresh instance
        df.to_sql(
            table_name,
            connection.connection,
            if_exists=if_exists,
            index=False,
            method="multi",
            chunksize=chunksize,
        )


def import_db(
    module_names: Iterable[str] | None = None,
    *,
    input_dir: str | Path = "./lamindb_export/",
    if_exists: Literal["fail", "replace", "append"] = "replace",
) -> None:
    """Import registry and link tables from parquet files.

    Temporarily disables FK constraints to allow insertion in arbitrary order.
    Requires superuser/RDS admin privileges for postgres databases.

    Note: When running in a subprocess, add a short delay or explicit connection close after `import_db()`
    to ensure all SQLite writes are flushed to disk before process termination.

    Args:
        input_dir: Directory containing parquet files to import.
        module_names: Module names to import (e.g., ["lamindb", "bionty", "pertdb"]).
        if_exists: How to behave if table exists: 'fail', 'replace', or 'append'.
            If set to 'replace', existing data is deleted and new data is imported. All PKs and indices are not guaranteed to be preserved which can lead to write errors.
            If set to 'append', new data is added to existing data without clearing the table. All PKs and indices are preserved allowing write operations but database size will greatly increase.
            If set to 'fail', raises an error if the table contains any data.
    """
    from django.db import connection
    from rich.progress import Progress

    import lamindb_setup as ln_setup

    directory = Path(input_dir)

    if not directory.exists():
        raise ValueError(f"Directory does not exist: {directory}")

    if module_names is None:
        parquet_files = list(directory.glob("*.parquet"))
        detected_modules = {
            f.name.split("_")[0] for f in parquet_files if "_" in f.name
        }
        module_names = sorted(detected_modules)

    modules = {name: _get_registries(name) for name in module_names}
    total_models = sum(len(models) for models in modules.values())

    is_sqlite = ln_setup.settings.instance.dialect == "sqlite"

    try:
        with connection.cursor() as cursor:
            if ln_setup.settings.instance.dialect == "postgresql":
                cursor.execute("SET session_replication_role = 'replica'")
            elif is_sqlite:
                cursor.execute("PRAGMA foreign_keys = OFF")
                # Disables fsync - OS buffers writes to disk, 10-50x faster but can corrupt DB on crash
                cursor.execute("PRAGMA synchronous = OFF")
                # Keeps rollback journal in RAM - 2-5x faster but cannot rollback on crash
                cursor.execute("PRAGMA journal_mode = MEMORY")
                # 64MB page cache for better performance on large imports
                cursor.execute("PRAGMA cache_size = -64000")

        with transaction.atomic():
            if ln_setup.settings.instance.dialect == "postgresql":
                with connection.cursor() as cursor:
                    cursor.execute("SET CONSTRAINTS ALL DEFERRED")

            with Progress() as progress:
                task = progress.add_task("Importing", total=total_models)
                for module_name, model_names in modules.items():
                    schema_module = _import_schema_module(module_name)
                    for model_name in model_names:
                        progress.update(
                            task, description=f"[cyan]{module_name}.{model_name}"
                        )
                        registry = getattr(schema_module.models, model_name)
                        _import_registry(registry, directory, if_exists=if_exists)
                        for field in registry._meta.many_to_many:
                            link_orm = getattr(registry, field.name).through
                            _import_registry(link_orm, directory, if_exists=if_exists)
                        progress.advance(task)
    finally:
        with connection.cursor() as cursor:
            if ln_setup.settings.instance.dialect == "postgresql":
                cursor.execute("SET session_replication_role = 'origin'")
            elif is_sqlite:
                cursor.execute("PRAGMA synchronous = FULL")
                cursor.execute("PRAGMA journal_mode = DELETE")
                cursor.execute("PRAGMA foreign_keys = ON")
                # Reclaim space from DELETEs
                cursor.execute("VACUUM")
