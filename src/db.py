from pathlib import Path
import sqlalchemy as db
import os

engine = db.create_engine(os.getenv("POSTGRES_CONNECTION_STRING"))


def execute_sql_file(file_path):
    """Read and execute a SQL file against PostgreSQL."""

    sql_path = Path(file_path)

    sql = sql_path.read_text()

    with engine.begin() as connection:
        connection.execute(db.text(sql))