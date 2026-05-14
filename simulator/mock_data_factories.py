import random
from abc import ABC, abstractmethod
from typing import Any
from ..hal.app.schemas import DeviceMacAddress, DeviceHealth, SensorValue

class DeviceMockDataFactory:
    @staticmethod
    def generate_mac() -> str:
        first_octet = random.choice((0x02, 0x06, 0x0A, 0x0E))
        octets = [first_octet] + [random.randint(0, 255) for _ in range(5)]
        return ":".join(f"{octet:02X}" for octet in octets)
    
    @staticmethod
    def generate_ipv4() -> str:
        return f"192.168.{random.randint(0, 255)}.{random.randint(1, 254)}"
    
    @staticmethod
    def generate_ssid() -> str:
        ssid_prefixes = ["Home", "Office", "Cafe", "Public", "Guest"]
        return f"{random.choice(ssid_prefixes)}_{random.randint(1, 100)}"
    
    @staticmethod
    def generate_rssi() -> int:
        return random.randint(-90, -30)
    
    @staticmethod
    def generate_firmware_version() -> str:
        return f"{random.randint(1, 3)}.{random.randint(0, 9)}.{random.randint(0, 9)}"
    
    @staticmethod
    def generate_last_restart_reason() -> str:
        reasons = ["Power On", "Software Reset", "Hardware Watchdog", "Brownout", "Exception"]
        return random.choice(reasons)
    
    @staticmethod
    def generate_model() -> str:
        models = ["esp32", "esp8266", "esp32-s2", "esp32-c3"]
        return random.choice(models)
    
    @staticmethod
    def generate_additional_hardware() -> list[str]:
        hardware_options = ["DHT22", "BMP280", "MQ-2", "PIR Sensor", "OLED Display"]
        return random.sample(hardware_options, k=random.randint(0, len(hardware_options)))

class HardwareMockDataFactory(ABC):
    
    @property
    @abstractmethod
    def hardware_id(self) -> str:
        raise NotImplementedError("Subclasses must define a hardware_id attribute")

    @abstractmethod
    def generate(self) -> list[SensorValue]:
        return []

class EnvironmentMockDataFactory(HardwareMockDataFactory):
    
    @property
    def hardware_id(self) -> str:
        return "generic_environment_sensor"
    
    def generate(self) -> list[SensorValue]:
        return [
            SensorValue(sensor=self.hardware_id, value_type="temperature", value=self.generate_temperature()),
            SensorValue(sensor=self.hardware_id, value_type="humidity", value=self.generate_humidity()),
            SensorValue(sensor=self.hardware_id, value_type="pressure", value=self.generate_pressure()),
        ]
    
    @staticmethod
    def generate_temperature() -> float:
        return round(random.uniform(15.0, 30.0), 2)
    
    @staticmethod
    def generate_humidity() -> float:
        return round(random.uniform(20.0, 90.0), 2)
    
    @staticmethod
    def generate_pressure() -> float:
        return round(random.uniform(980.0, 1040.0), 2)

class BME280MockDataFactory(EnvironmentMockDataFactory):
    
    @property
    def hardware_id(self) -> str:
        return "bme280"

class BME680MockDataFactory(EnvironmentMockDataFactory):
    
    @property
    def hardware_id(self) -> str:
        return "bme680"

    @staticmethod
    def generate_gas_resistance(self) -> float:
        return round(random.uniform(100.0, 10000.0), 2)

    def generate(self) -> list[SensorValue]:
        data = super().generate()
        data.append(SensorValue(sensor=self.hardware_id, value_type="gas_resistance", value=self.generate_gas_resistance()))
        return data