from lamindb_setup import django


def test_django():
    django("sqlsequencereset", "lamindb")


def test_expired_connection_is_replaced_after_the_transaction():
    from django.db import connection, transaction

    def query_after_expiry():
        connection.close_at = 0
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
        return connection.connection

    with transaction.atomic():
        in_transaction = connection.connection
        assert query_after_expiry() is in_transaction
    assert query_after_expiry() is not in_transaction
