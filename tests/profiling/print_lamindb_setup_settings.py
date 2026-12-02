from laminprofiler import laminprofiler


@laminprofiler("AWezTW9LdLLjOk0n", fail_seconds=0.4)
def profile_import_lamindb_setup_settings():
    from lamindb_setup import settings

    print(settings)
