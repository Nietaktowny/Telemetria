import asyncio
import random
import time
import gc
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx
from tqdm import tqdm


BASE_URL = "http://127.0.0.1:8000"
ENDPOINT = "/api/v1/sensor"

DEVICE_COUNT = 1000
TOTAL_REQUESTS = 1_000_000
CONCURRENCY = 1000
VALUES_PER_REQUEST = 12
REQUEST_TIMEOUT_SECONDS = 10.0

SENSORS = ("bme280", "bme680")

VALUE_RANGES = {
    "temperature": (16.0, 35.0),
    "humidity": (20.0, 90.0),
    "pressure": (980.0, 1040.0),
}


@dataclass(slots=True)
class Stats:
    next_request_id: int = 0
    sent: int = 0
    ok: int = 0
    failed: int = 0
    total_latency_ms: float = 0.0


def generate_mac() -> str:
    first_octet = random.choice((0x02, 0x06, 0x0A, 0x0E))
    octets = [first_octet] + [random.randint(0, 255) for _ in range(5)]
    return ":".join(f"{octet:02X}" for octet in octets)


def generate_devices(count: int) -> tuple[str, ...]:
    return tuple(generate_mac() for _ in range(count))


def generate_sensor_value() -> dict[str, Any]:
    value_type = random.choice(("temperature", "humidity", "pressure"))
    low, high = VALUE_RANGES[value_type]

    return {
        "sensor": random.choice(SENSORS),
        "value_type": value_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "value": round(random.uniform(low, high), 2),
    }


def generate_payload() -> list[dict[str, Any]]:
    return [generate_sensor_value() for _ in range(random.randint(1, VALUES_PER_REQUEST))]


async def get_next_request_id(stats: Stats, lock: asyncio.Lock) -> int | None:
    async with lock:
        if stats.next_request_id >= TOTAL_REQUESTS:
            return None

        request_id = stats.next_request_id
        stats.next_request_id += 1
        return request_id


async def worker(
    worker_id: int,
    client: httpx.AsyncClient,
    devices: tuple[str, ...],
    stats: Stats,
    lock: asyncio.Lock,
    progress: tqdm,
) -> None:
    while True:
        request_id = await get_next_request_id(stats, lock)

        if request_id is None:
            return

        mac = random.choice(devices)
        payload = generate_payload()

        started = time.perf_counter()

        try:
            response = await client.post(
                ENDPOINT,
                params={"mac": mac},
                json=payload,
            )

            latency_ms = (time.perf_counter() - started) * 1000

            response_ok = (
                response.status_code == 200
                and response.json() is True
            )

            async with lock:
                stats.sent += 1
                stats.total_latency_ms += latency_ms

                if response_ok:
                    stats.ok += 1
                else:
                    stats.failed += 1

                progress.update(1)
                progress.set_postfix(
                    ok=stats.ok,
                    failed=stats.failed,
                    rps=f"{stats.sent / max(time.perf_counter() - START_TIME, 1):.0f}",
                )

        except Exception:
            async with lock:
                stats.sent += 1
                stats.failed += 1

                progress.update(1)
                progress.set_postfix(
                    ok=stats.ok,
                    failed=stats.failed,
                    rps=f"{stats.sent / max(time.perf_counter() - START_TIME, 1):.0f}",
                )

        finally:
            del payload
            del mac

            if request_id % 100_000 == 0:
                gc.collect()


async def main() -> None:
    global START_TIME

    devices = generate_devices(DEVICE_COUNT)

    stats = Stats()
    lock = asyncio.Lock()

    limits = httpx.Limits(
        max_connections=CONCURRENCY,
        max_keepalive_connections=CONCURRENCY,
    )

    START_TIME = time.perf_counter()

    async with httpx.AsyncClient(
        base_url=BASE_URL,
        timeout=httpx.Timeout(REQUEST_TIMEOUT_SECONDS),
        limits=limits,
    ) as client:

        with tqdm(
            total=TOTAL_REQUESTS,
            desc="Sending telemetry",
            unit="req",
            smoothing=0.1,
        ) as progress:

            workers = [
                asyncio.create_task(
                    worker(
                        worker_id=i,
                        client=client,
                        devices=devices,
                        stats=stats,
                        lock=lock,
                        progress=progress,
                    )
                )
                for i in range(CONCURRENCY)
            ]

            await asyncio.gather(*workers)

    elapsed = time.perf_counter() - START_TIME

    avg_latency_ms = (
        stats.total_latency_ms / stats.sent
        if stats.sent
        else 0
    )

    rps = stats.sent / elapsed if elapsed else 0

    print()
    print("Load test finished")
    print(f"Endpoint:       {BASE_URL}{ENDPOINT}")
    print(f"Devices:        {DEVICE_COUNT}")
    print(f"Requests:       {stats.sent:,}")
    print(f"OK:             {stats.ok:,}")
    print(f"Failed:         {stats.failed:,}")
    print(f"Elapsed:        {elapsed:.2f}s")
    print(f"Requests/sec:   {rps:.2f}")
    print(f"Avg latency:    {avg_latency_ms:.2f} ms")


if __name__ == "__main__":
    asyncio.run(main())