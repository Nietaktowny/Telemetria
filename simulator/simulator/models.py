from pydantic import BaseModel, Field
from ipaddress import IPv4Address
from pydantic_extra_types.mac_address import MacAddress
from typing import Any

from simulator.mock_data_factories import DeviceMockDataFactory


class ESP32(BaseModel):
    mac: MacAddress = Field(default_factory=DeviceMockDataFactory.generate_mac, description="MAC address of the device")
    ipv4: IPv4Address = Field(default_factory=DeviceMockDataFactory.generate_ipv4, description="IPv4 address of the device in local network")
    ssid: str = Field(default_factory=DeviceMockDataFactory.generate_ssid, description="SSID of the Wi-Fi network the device is connected to")
    rssi: int = Field(default_factory=DeviceMockDataFactory.generate_rssi, description="Received Signal Strength Indicator (RSSI) of the device's Wi-Fi connection")
    firmware_version: str = Field(default_factory=DeviceMockDataFactory.generate_firmware_version, description="Firmware version of the device")
    model: str = Field(default_factory=DeviceMockDataFactory.generate_model, description="Model of the device")
    manufacturer: str = Field(default="Espressif", description="Manufacturer of the device")
    last_restart_reason: str = Field(default_factory=DeviceMockDataFactory.generate_last_restart_reason, description="Reason for the device's last restart")
    additional_hardware: list[str] = Field(default_factory=DeviceMockDataFactory.generate_additional_hardware, description="List of additional hardware components connected to the device")