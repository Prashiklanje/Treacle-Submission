

import sys
from pathlib import Path

# Add root directory to Python path .. added as some issue was occuring with relative imports when running from agent/ directory
sys.path.insert(0, str(Path(__file__).parent.parent))

import asyncio
import os
import aiohttp
from config import CONFIG
from services import ECHO, RMQ
from services.topology import load_topology_config

DOCKER_SOCKET = "/var/run/docker.sock"

async def tail_docker_logs():
    container_name = CONFIG["AGENT"]["TARGET_CONTAINER"]

    async with aiohttp.ClientSession() as session:

        # Check container exists
        async with session.get(f"http://localhost:2375/containers/{container_name}/json") as resp:
            if resp.status != 200:
                ECHO.error(f"Container {container_name} not found")
                return

        # Stream logs
        params = {
            "follow": "true",
            "stdout": "true",
            "stderr": "true",
            "timestamps": "false"
        }

        async with session.get(
            f"http://localhost:2375/containers/{container_name}/logs",
            params=params
        ) as resp:

            async for chunk in resp.content.iter_chunked(1024):
                if len(chunk) <= 8:
                    continue

                line = chunk[8:].decode(errors="ignore")
                yield line
                


async def tail_file_logs():
    log_path = CONFIG["AGENT"]["LOG_FILE_PATH"]

    # Wait for file
    while not os.path.exists(log_path):
        await asyncio.sleep(1)

    file = open(log_path, "r")
    file.seek(0, os.SEEK_END)

    current_inode = os.fstat(file.fileno()).st_ino

    while True:
        line = file.readline()

        if line:
            yield line
        else:
            await asyncio.sleep(0.1)

            try:
                stat = os.stat(log_path)

                #Detect rotation
                if stat.st_ino != current_inode or stat.st_size < file.tell():
                    file.close()
                    file = open(log_path, "r")
                    current_inode = os.fstat(file.fileno()).st_ino

            except FileNotFoundError:
                await asyncio.sleep(1)

async def process_and_publish(source_name: str, log_stream):

    exchange = CONFIG["AGENT"]["TARGET_EXCHANGE"]
    routing_key = CONFIG["AGENT"]["ROUTING_KEY"]

    async for line in log_stream:
        clean_line = line.strip()

        if not clean_line:
            continue

        payload = {
            "source": source_name,
            "raw_log": clean_line
        }

        try:
            await RMQ.publish_task(exchange, routing_key, payload)
            #ECHO.debug(f"[{source_name}] Published: {clean_line}")
            ECHO.info(f"[{source_name}] Published: {clean_line}")

        except Exception as e:
            ECHO.error(f"Publish failed: {e}")

async def main():
    ECHO.info("[green]Agent:[/] Starting telemetry agent...")

    try:
        # Connect RMQ
        await RMQ.connect()

        # Load topology
        try:
            topology = load_topology_config("topology.yaml")
            await RMQ.setup_topology(topology)
        except Exception as e:
            ECHO.error(f"Topology setup failed: {e}")

        # Run both streams
        tasks = [
            asyncio.create_task(
                process_and_publish("docker_socket", tail_docker_logs())
            ),
            asyncio.create_task(
                process_and_publish("file_stream", tail_file_logs())
            )
        ]

        await asyncio.gather(*tasks)

    except asyncio.CancelledError:
        ECHO.info("Agent tasks cancelled")

    finally:
        await RMQ.close()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        ECHO.info("[green]Agent:[/] Exited gracefully.")