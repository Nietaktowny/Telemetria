from datetime import datetime
from pydantic import BaseModel, Field
from ipaddress import IPv4Address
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

def current_timestamp() -> str:
    return datetime.now().isoformat()

class SensorValue(BaseModel):
    sensor: Sensor = Field(..., description="Name of the sensor")
    value_type: SensorValueType = Field(..., description="Type of the sensor value")
    timestamp: str = Field(default_factory=current_timestamp, description="Timestamp of the sensor reading")
    value: Any = Field(..., description="Value of the sensor reading")

class DeviceMacAddress(MacAddress):
    pass

class DeviceHealth(BaseModel):
    mac: DeviceMacAddress = Field(..., description="MAC address of the device")
    ipv4: IPv4Address = Field(..., description="IPv4 address of the device in local network")
    ssid: str = Field(..., description="SSID of the Wi-Fi network the device is connected to")
    rssi: int = Field(..., description="Received Signal Strength Indicator (RSSI) of the device's Wi-Fi connection")
    firmware_version: str = Field(..., description="Firmware version of the device")
    model: str = Field(..., description="Model of the device")
    manufacturer: str = Field(..., description="Manufacturer of the device")
    last_restart_reason: str = Field(..., description="Reason for the device's last restart")
    additional_hardware: list[str] = Field(..., description="List of additional hardware components connected to the device")