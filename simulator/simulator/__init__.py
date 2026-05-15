"""Simulator is Telemetria module that should simulate the behavior of ESP32 devices,
generating telemetry data and sending it to the HAL.
It creates a specified number of simulated devices,
each with its own unique MAC address and sensor data.
The simulator runs indefinitely,
periodically sending telemetry data and health information to the HAL.
"""

import asyncio
from simulator.models import ESP32
from simulator.device_worker import DeviceWorker
import structlog
import logging
from logging.handlers import RotatingFileHandler

logger = structlog.get_logger()

class Simulator:
    """A simulator class that runs infinite loop simulating ESP32 devices that
    periodically send telemetry data.
    """
    def __init__(self, num_devices: int = 100,
                 hal_url: str = "http://127.0.0.1:8000",
                 delay: float = 60.0,
                 health_info_counter: int = 10,
                 pretty_print: bool = False) -> None:
        """A simulator class that runs infinite loop simulating ESP32 devices that
    periodically send telemetry data.

        Args:
            num_devices (int, optional): Number of simulated devices. Defaults to 100.
            hal_url (_type_, optional): URL of the HAL endpoint. Defaults to "http://127.0.0.1:8000".
            delay (float, optional): Delay between telemetry sends in seconds. Defaults to 60.0.
            health_info_counter (int, optional): Counter for sending health information. Defaults to 10.
            pretty_print (bool, optional): Whether to pretty print logs. Defaults to False.
        """
        self.devices = [ESP32() for _ in range(num_devices)]
        self.workers = [DeviceWorker(device, hal_url, delay, health_info_counter) for device in self.devices]
        self.pretty_print = pretty_print

    def _configure_logging(self) -> None:
        """Configures logging - a rotating file handler and console printing. 
        """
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
        """Runs the simulator with instance configuration.
        """
        self._configure_logging()
        print("Starting simulator...")
        async with asyncio.TaskGroup() as tg:
            for worker in self.workers:
                logger.info(f"Starting worker for device {worker.device.mac}")
                logger.debug(f"Device details: {worker.device}")
                tg.create_task(worker.run())