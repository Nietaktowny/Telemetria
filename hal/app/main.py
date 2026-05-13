from fastapi import FastAPI
from .router import TelemetryRouter
from .db import Database

class HAL:
    def __init__(self) -> None:
        self.version = "0.1.0"
        self._telemetry_router = TelemetryRouter(db=Database())
        self.app = FastAPI(
            title="HAL",
            version=self.version,
            description="A API layer that is used by all devices to communicate with higher level applications."
        )
        
        self.app.include_router(self._telemetry_router.router)
        

hal = HAL()
app = hal.app