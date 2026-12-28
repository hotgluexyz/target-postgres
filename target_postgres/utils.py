import os
import logging
import logging.config
import ssl
import psycopg2
from decimal import Decimal

def get_logger(name):
    """Return a Logger instance to use in singer."""
    # Use custom logging config provided by environment variable
    if 'LOGGING_CONF_FILE' in os.environ and os.environ['LOGGING_CONF_FILE']:
        path = os.environ['LOGGING_CONF_FILE']
        logging.config.fileConfig(path, disable_existing_loggers=False)
    # Use the default logging conf that meets the singer specs criteria
    else:
        this_dir, _ = os.path.split(__file__)
        path = os.path.join(this_dir, 'logging.conf')
        logging.config.fileConfig(path, disable_existing_loggers=False)

    return logging.getLogger(name)


def float_to_decimal(value):
    """Walk the given data structure and turn all instances of float into
    double."""
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, list):
        return [float_to_decimal(child) for child in value]
    if isinstance(value, dict):
        return {k: float_to_decimal(v) for k, v in value.items()}
    return value


def open_postgres_connection(config):
    params = {key: config[key] for key in ('host', 'dbname', 'user', 'password', 'port')}
    verify_ssl = config.get('verify_ssl')
    ssl_enabled = config.get('ssl')
    params['sslmode'] = 'require'
    if verify_ssl is True or (isinstance(verify_ssl, str) and verify_ssl.lower() == 'true'):
        params['sslmode'] = 'verify-full'
        params['sslrootcert'] = os.getenv('PGSSLROOTCERT') or ssl.get_default_verify_paths().cafile
    elif ssl_enabled is False or (isinstance(ssl_enabled, str) and ssl_enabled.lower() == 'false'):
        params['sslmode'] = 'prefer'

    conn = psycopg2.connect(**params)
    logging.getLogger('target_postgres').info(
        'PostgreSQL connection established: sslmode=%s, ssl_active=%s',
        conn.info.dsn_parameters.get('sslmode'), conn.info.ssl_in_use,
    )

    # Set the statement timeout after the connection is established.
    # This avoids issues with pooled connections that don't support startup parameters.
    statement_timeout = config.get('statement_timeout', 20)  # Default to 20 minutes
    if not isinstance(statement_timeout, (int, float)):
        statement_timeout = 20

    with conn.cursor() as cur:
        cur.execute(f"SET statement_timeout = {int(60000 * statement_timeout)}")

    return conn


def test_postgres_connection(config):
    LOGGER = get_logger("target_postgres")
    LOGGER.info("Testing PostgreSQL connection")
    with open_postgres_connection(config) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
            LOGGER.info("PostgreSQL connection test successful")
