from fastapi import APIRouter, Body
from typing import Annotated
import structlog
from datetime import datetime
import os


from .schemas import DeviceMacAddress, SensorValue, DeviceHealth
from .db import Database

logger = structlog.get_logger(router="telemetry")

class TelemetryRouter:
    def __init__(self, db: Database) -> None:
        self._db = db or Database()
        self._db.connect()
        self.router = APIRouter(prefix="/api/v1", tags=["telemetry"])
        self._register_routes()

    def _register_routes(self) -> None:
        self.router.add_api_route(
            path="/sensor",
            endpoint=self.ingest,
            methods=["POST"],
            response_model=bool,
        )
        self.router.add_api_route(
            path="/health",
            endpoint=self.health,
            methods=["POST"],
            response_model=bool,
        )
        self.router.add_api_route(
            path="/is-alive",
            endpoint=self.is_alive,
            methods=["POST"],
            response_model=bool,
        )

    def ingest(self, mac: DeviceMacAddress, data: Annotated[list[SensorValue], Body()]) -> bool:
        logger.debug("Ingesting telemetry data", mac=mac, data=data, src_ingest_timestamp=datetime.now())
        for sensor_value in data:
            self._db.queue_telemetry(mac, sensor_value.model_dump_json(), datetime.now(), api_endpoint="sensor", api_version="v1")
        return True

    def health(self, mac: DeviceMacAddress, health: Annotated[DeviceHealth, Body()]) -> bool:
        logger.debug("Ingesting health info", mac=mac, health=health, src_ingest_timestamp=datetime.now())
        self._db.queue_telemetry(mac, health.model_dump_json(), datetime.now(), api_endpoint="health", api_version="v1")
        return True

    def is_alive(self, mac: DeviceMacAddress) -> bool:
        logger.debug("Ingesting is_alive event", mac=mac, src_ingest_timestamp=datetime.now())
        self._db.queue_telemetry(mac, {"is_alive": True} , datetime.now(), api_endpoint="is_alive", api_version="v1")
        return True
