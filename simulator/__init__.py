import asyncio
from models import ESP32
from device_worker import DeviceWorker


class Simulator():
    def __init__(self, num_devices: int = 100) -> None:
        self.devices = [ESP32() for _ in range(num_devices)]
        self.workers = [DeviceWorker(device) for device in self.devices]

    async def run(self) -> None:
        with asyncio.TaskGroup() as tg:
            for worker in self.workers:
                tg.create_task(worker.run())