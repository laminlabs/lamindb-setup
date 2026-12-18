from laminprofiler import laminprofiler


@laminprofiler("t9OpTkLUtKcfpSGN", fail_seconds=0.20)
def profile_import_lamindb_setup():
    import lamindb_setup
