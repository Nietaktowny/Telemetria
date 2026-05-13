from datetime import datetime
from pydantic import BaseModel, Field
from pydantic_extra_types.mac_address import MacAddress
from typing import Any
from enum import StrEnum

class SensorValueType(StrEnum):
    TEMPERATURE = "temperature"
    HUMIDITY = "humidity"
    PRESSURE = "pressure"

class Sensor(StrEnum):
    BME280 = "bme280"
    BME680 = "bme680"

class SensorValue(BaseModel):
    sensor: Sensor = Field(..., description="Name of the sensor")
    value_type: SensorValueType = Field(..., description="Type of the sensor value")
    timestamp: datetime = Field(..., description="Timestamp of the sensor reading")
    value: Any = Field(..., description="Value of the sensor reading")

class DeviceMacAddress(MacAddress):
    pass