import asyncio
import argparse
from . import Simulator

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--num-devices", type=int, default=100)
    parser.add_argument("--hal-url", type=str, default="http://127.0.0.1:8000")
    parser.add_argument("--delay", type=float, default=60.0)
    parser.add_argument("--health-info-counter", type=int, default=10)
    args = parser.parse_args()

    simulator = Simulator(num_devices=args.num_devices, hal_url=args.hal_url, delay=args.delay, health_info_counter=args.health_info_counter)
    await simulator.run()

if __name__ == "__main__":
    asyncio.run(main())