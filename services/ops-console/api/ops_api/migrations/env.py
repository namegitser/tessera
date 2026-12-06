"""Alembic environment: migrations run against the ops database (URL passed by ops_api.db.migrate)."""

from alembic import context
from sqlalchemy import create_engine

url = context.config.get_main_option("sqlalchemy.url")
with create_engine(url).connect() as connection:
    context.configure(connection=connection, version_table="ops_api_alembic_version")
    with context.begin_transaction():
        context.run_migrations()
