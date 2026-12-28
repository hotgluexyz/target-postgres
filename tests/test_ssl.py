from unittest.mock import patch

import pytest

from target_postgres.utils import open_postgres_connection


@pytest.mark.parametrize("settings,mode", [
    ({}, "require"),
    ({"verify_ssl": False}, "require"),
    ({"ssl": "true", "verify_ssl": "false"}, "require"),
    ({"ssl": False}, "prefer"),
    ({"ssl": "false"}, "prefer"),
    ({"ssl": "FALSE"}, "prefer"),
    ({"ssl": "FaLsE", "verify_ssl": "False"}, "prefer"),
    ({"verify_ssl": True}, "verify-full"),
    ({"verify_ssl": "TRUE"}, "verify-full"),
    ({"ssl": "FALSE", "verify_ssl": "TrUe"}, "verify-full"),
    ({"ssl": False, "verify_ssl": "true"}, "verify-full"),
])
def test_connection_ssl(settings, mode, monkeypatch):
    monkeypatch.setenv("PGSSLROOTCERT", "/test/ca.pem")
    config = dict(host="localhost", port=5432, user="test", password="a'b", dbname="test")
    with patch("psycopg2.connect") as connect:
        open_postgres_connection({**config, **settings})
    expected = {"sslrootcert": "/test/ca.pem"} if mode == "verify-full" else {}
    connect.assert_called_once_with(**config, sslmode=mode, **expected)
