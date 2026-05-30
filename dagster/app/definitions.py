import dagster as dg

from assets import silver, bronze
from resources.mysql import mysql_engine

assets = dg.load_assets_from_modules([bronze, silver])

resources = {
    "mysql_engine": mysql_engine,
}

defs = dg.Definitions(assets=assets, resources=resources)