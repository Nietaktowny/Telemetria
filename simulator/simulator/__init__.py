import asyncio
from simulator.models import ESP32
from simulator.device_worker import DeviceWorker
import structlog
import logging
from logging.handlers import RotatingFileHandler

logger = structlog.get_logger()

class Simulator:
    def __init__(self, num_devices: int = 100,
                 hal_url: str = "http://127.0.0.1:8000",
                 delay: float = 60.0,
                 health_info_counter: int = 10,
                 pretty_print: bool = False) -> None:
        self.devices = [ESP32() for _ in range(num_devices)]
        self.workers = [DeviceWorker(device, hal_url, delay, health_info_counter) for device in self.devices]
        self.pretty_print = pretty_print

    def _configure_logging(self) -> None:
        rotating_file_handler = RotatingFileHandler("logs/simulator.log", maxBytes=10*1024*1024, backupCount=10) 
        console_handler = logging.StreamHandler()
        
        logging.basicConfig(
            level=logging.DEBUG,
            handlers=[rotating_file_handler, console_handler],
            format="%(module)s:%(message)s"
        )
        
        if self.pretty_print:
            structlog.configure(
                processors=[
                    structlog.processors.TimeStamper(fmt="iso"),
                    structlog.dev.ConsoleRenderer()
                ]
            )
        else:
            structlog.configure(
                processors=[
                    structlog.processors.TimeStamper(fmt="iso"),
                    structlog.processors.JSONRenderer()
                ]
            )

    async def run(self) -> None:
        self._configure_logging()
        print("Starting simulator...")
        async with asyncio.TaskGroup() as tg:
            for worker in self.workers:
                logger.info(f"Starting worker for device {worker.device.mac}")
                logger.debug(f"Device details: {worker.device}")
                tg.create_task(worker.run())