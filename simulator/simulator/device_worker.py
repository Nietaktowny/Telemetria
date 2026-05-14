import asyncio
import httpx
import inspect
from .models import ESP32
import simulator.mock_data_factories as mdf
from simulator.hal_schemas import DeviceHealth, SensorValue
import structlog
import logging

logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

logger = structlog.get_logger()

class DeviceWorker:
    def __init__(self, device: ESP32, hal_url: str = "http://127.0.0.1:8000", delay: float = 60.0, health_info_counter: int = 10) -> None:
        self.device = device
        self.httpx_client = httpx.AsyncClient(base_url=hal_url, timeout=httpx.Timeout(5.0))
        self.delay = delay
        self.health_info_counter = health_info_counter

    def _choose_hardware_mock_data_factory(self, hardware_id: str) -> type[mdf.HardwareMockDataFactory] | None:
        for _, hardware in inspect.getmembers(mdf, inspect.isclass):
            if issubclass(hardware, mdf.HardwareMockDataFactory) and hardware is not mdf.HardwareMockDataFactory:
                if hardware().hardware_id == hardware_id:
                    return hardware
            
    async def _generate_sensor_data(self) -> list[SensorValue]:
        sensor_data: list[SensorValue] = []
        additional_hardware_normalized = [hw.lower().replace(" ", "_") for hw in self.device.additional_hardware]
        for hardware_id in additional_hardware_normalized:
            factory_class = self._choose_hardware_mock_data_factory(hardware_id)
            if factory_class:
                factory_instance = factory_class()
                sensor_data.extend(factory_instance.generate())
        return sensor_data
    
    async def send_telemetry(self) -> None:
        sensor_data = await self._generate_sensor_data()
        logger.debug("Sending telemetry", sensor_data=[data.model_dump() for data in sensor_data], device=str(self.device.mac))
        await self.httpx_client.post("/api/v1/sensor", json=[data.model_dump() for data in sensor_data], params={"mac": str(self.device.mac)})
        
    async def send_health_info(self) -> None:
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
        logger.debug("Sending health info", health_info=health_info, device=str(self.device.mac))
        await self.httpx_client.post("/api/v1/health", json=health_info.model_dump(), params={"mac": str(self.device.mac)})
        
    async def run(self) -> None:
        health_counter = self.health_info_counter
        while True:
            await self.send_telemetry()
            if health_counter == 0:
                await self.send_health_info()
                health_counter = self.health_info_counter
            else:
                health_counter -= 1
            await asyncio.sleep(self.delay)