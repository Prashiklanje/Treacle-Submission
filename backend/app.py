
import json
import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query
from pydantic import BaseModel

from config import CONFIG
from services import ECHO, RMQ, MONGO
from services.topology import load_topology_config

# --- Models ---
class LogResponse(BaseModel):
    id: str
    source: str
    raw_log: str

# --- Background Task: RMQ Consumer ---
async def consume_logs(db):
    try:
        # Get channel
        channel = await RMQ.connection.channel()

        # Get queue
        queue = await channel.get_queue("telemetry_queue", ensure=False)

        ECHO.info("[green]Backend:[/] Started RMQ consumer on 'telemetry_queue'")

        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                async with message.process():
                    try:
                        body = message.body.decode()
                        payload = json.loads(body)

                        # ✅ Insert into Mongo
                        await db["logs"].insert_one(payload)

                        ECHO.debug(f"Inserted log: {payload}")

                    except json.JSONDecodeError:
                        ECHO.error(f"Invalid JSON: {message.body}")

                    except Exception as e:
                        ECHO.error(f"Processing error: {e}")

    except Exception as e:
        ECHO.error(f"[red]Backend:[/] RMQ Consumer failed: {e}")

# --- Application Lifespan ---
@asynccontextmanager
async def lifespan(app: FastAPI):

    # MongoDB connect
    await MONGO.connect_to_mongo()
    db = MONGO.get_db("treacle")
    app.state.db = db

    # RabbitMQ connect
    await RMQ.connect()

    # Load topology
    try:
        topology = load_topology_config("topology.yaml")
        await RMQ.setup_topology(topology)
    except Exception as e:
        ECHO.error(f"Topology setup failed: {e}")

    # Start consumer task
    consumer_task = asyncio.create_task(consume_logs(db))
    app.state.consumer_task = consumer_task

    yield  

    # Shutdown
    consumer_task.cancel()

    try:
        await consumer_task
    except asyncio.CancelledError:
        ECHO.info("Consumer task cancelled")

    await RMQ.close()
    await MONGO.close_mongo_connection()

# API Setup 
app = FastAPI(title="Treacle Telemetry API", lifespan=lifespan)

# Routes 
@app.get("/logs", response_model=list[LogResponse])
async def get_logs(
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=500)
):
    db = app.state.db

    cursor = db["logs"].find().skip(skip).limit(limit)

    results = []
    async for doc in cursor:
        results.append(
            LogResponse(
                id=str(doc["_id"]),
                source=doc.get("source", ""),
                raw_log=doc.get("raw_log", "")
            )
        )

    return results


@app.get("/health")
async def health_check():
    return {"status": "ok"}