import os
from dagster import resource
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

@resource
def mysql_engine(_):

    url = URL.create(
        "mysql+mysqlconnector",
        username=os.getenv("MYSQL_APP_USER"),
        password=os.getenv("MYSQL_APP_PASSWORD"),
        host=os.getenv("MYSQL_HOST"),
        port=int(os.getenv("MYSQL_PORT")),
        database=os.getenv("MYSQL_DATABASE"),
    )
    return create_engine(url, pool_pre_ping=True, connect_args={"allow_local_infile": True})