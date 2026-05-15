import random
from abc import ABC, abstractmethod
from typing import Any
from simulator.hal_schemas import DeviceHealth, SensorValue

class DeviceMockDataFactory:
    """A factory class for generating mock data for ESP32 devices and their additional hardware components.
    """
    @staticmethod
    def generate_mac() -> str:
        """Generate MAC address to use for device.

        Returns:
            str: MAC address in format XX:XX:XX:XX:XX:XX, where the first octet is chosen from a set of locally administered address prefixes.
        """
        first_octet = random.choice((0x02, 0x06, 0x0A, 0x0E))
        octets = [first_octet] + [random.randint(0, 255) for _ in range(5)]
        return ":".join(f"{octet:02X}" for octet in octets)
    
    @staticmethod
    def generate_ipv4() -> str:
        """Generate IPv4 address to use for device.

        Returns:
            str: IPv4 address in format A.B.C.D.
        """
        return f"192.168.{random.randint(0, 255)}.{random.randint(1, 254)}"
    
    @staticmethod
    def generate_ssid() -> str:
        """Generate SSID to use for device.

        Returns:
            str: SSID for the device.
        """
        ssid_prefixes = ["Home", "Office", "Cafe", "Public", "Guest"]
        return f"{random.choice(ssid_prefixes)}_{random.randint(1, 100)}"
    
    @staticmethod
    def generate_rssi() -> int:
        """Generate RSSI to use for device.

        Returns:
            int: RSSI value.
        """
        return random.randint(-90, -30)
    
    @staticmethod
    def generate_firmware_version() -> str:
        """Generate firmware version to use for device.

        Returns:
            str: Firmware version in format A.B.C.
        """
        return f"{random.randint(1, 3)}.{random.randint(0, 9)}.{random.randint(0, 9)}"
    
    @staticmethod
    def generate_last_restart_reason() -> str:
        """Generate last restart reason to use for device.

        Returns:
            str: Last restart reason.
        """
        reasons = ["Power On", "Software Reset", "Hardware Watchdog", "Brownout", "Exception"]
        return random.choice(reasons)
    
    @staticmethod
    def generate_model() -> str:
        """Generate model to use for device.

        Returns:
            str: Model for the device.
        """
        models = ["esp32", "esp8266", "esp32-s2", "esp32-c3"]
        return random.choice(models)
    
    @staticmethod
    def generate_additional_hardware() -> list[str]:
        """Generate additional hardware to use for device.

        Returns:
            list[str]: List of additional hardware installed on the device.
        """
        hardware_options = ["BME280", "BME680"]
        return [random.choice(hardware_options)]

class HardwareMockDataFactory(ABC):
    """Base abstract class that describes
    what parameters and functions must other mock data
    factories implement. Used for generating sensor data based on the additional hardware installed on the device.

    Raises:
        NotImplementedError: If a subclass does not implement the required methods or properties.
    """
    @property
    @abstractmethod
    def hardware_id(self) -> str:
        """Unique identifier of the additional hardware. 
        Used to match correct factory to the hardware.

        Returns:
            str: String identifier of the additional hardware, normalized to lowercase and underscores.
        """
        raise NotImplementedError("Subclasses must define a hardware_id attribute")

    @abstractmethod
    def generate(self) -> list[SensorValue]:
        """Generate sensor data.

        Returns:
            list[SensorValue]: List of generated sensor data based on the additional hardware installed on the device.
        """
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
    def generate_gas_resistance() -> float:
        return round(random.uniform(100.0, 10000.0), 2)