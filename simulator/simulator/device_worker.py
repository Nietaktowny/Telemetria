import asyncio
import inspect
import logging

import httpx
import structlog

import simulator.mock_data_factories as mdf
from simulator.hal_schemas import DeviceHealth, SensorValue

from .models import ESP32

logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

logger = structlog.get_logger()

class DeviceWorker:
    """A worker class responsible for simulating a single device, periodically sending telemetry data and health information to the HAL.
    """
    def __init__(self, device: ESP32, hal_url: str = "http://127.0.0.1:8000", delay: float = 60.0, health_info_counter: int = 100, is_alive_counter: int = 10) -> None:
        """A worker class responsible for simulating a single device, periodically sending telemetry data and health information to the HAL.

        Args:
            device (ESP32): The ESP32 device to simulate.
            hal_url (str, optional): The URL of the HAL endpoint. Defaults to "http://127.0.0.1:8000".
            delay (float, optional): The delay between telemetry sends in seconds. Defaults to 60.0.
            health_info_counter (int, optional): The counter for sending health information. Defaults to 100.
            is_alive_counter (int, optional): The counter for sending is alive signals. Defaults to 10.
        """
        self.device = device
        self.httpx_client = httpx.AsyncClient(base_url=hal_url, timeout=httpx.Timeout(10.0))
        self.delay = delay
        self.health_info_counter = health_info_counter
        self.is_alive_counter = is_alive_counter

    def _choose_hardware_mock_data_factory(self, hardware_id: str) -> type[mdf.HardwareMockDataFactory] | None:
        """Choose what mock data factory to use for generating sensor data.

        Args:
            hardware_id (str): Name of additional hardware installed on the device, normalized to lowercase and underscores.

        Returns:
            type[mdf.HardwareMockDataFactory] | None: The chosen mock data factory or None if not found.
        """
        for _, hardware in inspect.getmembers(mdf, inspect.isclass):
            if issubclass(hardware, mdf.HardwareMockDataFactory) and hardware is not mdf.HardwareMockDataFactory:
                if hardware().hardware_id == hardware_id:
                    return hardware

    async def _generate_sensor_data(self) -> list[SensorValue]:
        """Generates sensor data based on the additional hardware installed on the device.

        Returns:
            list[SensorValue]: List of generated sensor data based on the additional hardware installed on the device.
        """
        sensor_data: list[SensorValue] = []
        additional_hardware_normalized = [hw.lower().replace(" ", "_") for hw in self.device.additional_hardware]
        for hardware_id in additional_hardware_normalized:
            factory_class = self._choose_hardware_mock_data_factory(hardware_id)
            if factory_class:
                factory_instance = factory_class()
                sensor_data.extend(factory_instance.generate())
        return sensor_data

    async def send_telemetry(self) -> None:
        """Send generated sensors data to the HAL.
        """
        sensor_data = await self._generate_sensor_data()
        logger.debug("Sending telemetry", sensor_data=[data.model_dump() for data in sensor_data], device=str(self.device.mac))
        await self.httpx_client.post("/api/v1/sensor", json=[data.model_dump() for data in sensor_data], params={"mac": str(self.device.mac)})

    async def send_health_info(self) -> None:
        """Send generated device health info to the HAL.
        """
        health_info = DeviceHealth(
            mac=self.device.mac,
            ipv4=self.device.ipv4,
            ssid=self.device.ssid,
            rssi=mdf.DeviceMockDataFactory.generate_rssi(),
            firmware_version=self.device.firmware_version,
            model=self.device.model,
            manufacturer=self.device.manufacturer,
            last_restart_reason=mdf.DeviceMockDataFactory.generate_last_restart_reason(),
            additional_hardware=self.device.additional_hardware,
        )
        logger.debug("Sending health info", health_info=health_info.model_dump(), device=str(self.device.mac))
        await self.httpx_client.post("/api/v1/health", json=health_info.model_dump(), params={"mac": str(self.device.mac)})

    async def send_is_alive(self) -> None:
        """Send is alive signal to the HAL."""
        logger.debug("Sending is alive", device=str(self.device.mac))
        await self.httpx_client.post("/api/v1/is-alive", params={"mac": str(self.device.mac)})

    async def run(self) -> None:
        """Runs the device loop. Periodically sends telemetry and health data to the HAL.
        `delay` (seconds) parameter controls how often telemetry is send.
        Health device info is sent at start of the loop, and then
        `delay` * `health_info_counter` seconds.
        """
        health_counter = 0
        is_alive_counter = 0
        while True:
            await self.send_telemetry()
            if health_counter == 0:
                await self.send_health_info()
                health_counter = self.health_info_counter
            else:
                health_counter -= 1
            if is_alive_counter == 0:
                await self.send_is_alive()
                is_alive_counter = self.is_alive_counter
            else:
                is_alive_counter -= 1
            await asyncio.sleep(self.delay)
