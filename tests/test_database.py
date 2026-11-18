from django.contrib.auth import get_user_model
from django.db import connection


def test_postgresql_can_query_migrated_user_table(db):
    assert connection.vendor == "postgresql"
    assert get_user_model().objects.count() == 0
