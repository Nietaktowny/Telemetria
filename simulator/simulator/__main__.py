import asyncio
import argparse
from simulator import Simulator

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--devices", type=int, default=100)
    parser.add_argument("--hal-url", type=str, default="http://127.0.0.1:8000")
    parser.add_argument("--delay", type=float, default=60.0)
    parser.add_argument("--health-info-counter", type=int, default=10)
    parser.add_argument("--pretty-print", action="store_true", help="Pretty print logs to console")
    args = parser.parse_args()

    simulator = Simulator(num_devices=args.devices, hal_url=args.hal_url, delay=args.delay, health_info_counter=args.health_info_counter, pretty_print=args.pretty_print)
    await simulator.run()

if __name__ == "__main__":
    asyncio.run(main())