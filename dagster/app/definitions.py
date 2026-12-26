import dagster as dg

from assets import silver, bronze, gold
from resources import MySQLResource
from io_managers import JsonIoManager

assets = dg.load_assets_from_modules([bronze, silver, gold])

resources = {
    "mysql": MySQLResource(),
    "json_io": JsonIoManager('./dagster_home/storage/json_io')
}

defs = dg.Definitions(assets=assets, resources=resources)