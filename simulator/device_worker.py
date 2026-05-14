import asyncio
import httpx
from .models import ESP32
import mock_data_factories as mdf
from ..hal.app.schemas import DeviceHealth, SensorValue

class DeviceWorker:
    def __init__(self, device: ESP32, hal_url: str = "http://127.0.0.1:8000", delay: float = 60.0, health_info_counter: int = 10) -> None:
        self.device = device
        self.httpx_client = httpx.AsyncClient(base_url=hal_url, timeout=httpx.Timeout(5.0))
        self.delay = delay
        self.health_info_counter = health_info_counter

    def _choose_hardware_mock_data_factory(self, hardware_id: str) -> mdf.HardwareMockDataFactory | None:
        for hardware in dir(mdf):
            if issubclass(mdf.HardwareMockDataFactory, hardware) and hardware.hardware_id == hardware_id:
                return hardware
            
    async def _generate_sensor_data(self) -> list[SensorValue]:
        sensor_data: list[SensorValue] = []
        for hardware_id in self.device.additional_hardware:
            factory_class = self._choose_hardware_mock_data_factory(hardware_id)
            if factory_class:
                factory_instance = factory_class()
                sensor_data.extend(factory_instance.generate())
        return sensor_data
    
    async def send_telemetry(self) -> None:
        sensor_data = await self._generate_sensor_data()
        await self.httpx_client.post("/api/v1/sensor", json=[data.model_dump_json() for data in sensor_data], params={"mac": str(self.device.mac)})
        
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
        await self.httpx_client.post("/api/v1/health", json=health_info.model_dump_json(), params={"mac": str(self.device.mac)})
        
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