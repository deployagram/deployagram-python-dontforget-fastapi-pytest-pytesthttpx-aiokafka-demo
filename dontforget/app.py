"""The FastAPI host for DontForget. Its lifespan starts the reader when the app starts, and stops it when the app stops.

DontForget has no business endpoints: its work is reading the topic. The one route, GET /DontForget/status, reports that it is reading.
"""

from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from dontforget.consumer import TOPIC, start_dontforget


def create_app(*, bootstrap_servers: str, emailer_base_url: str) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with httpx.AsyncClient() as client:
            running = await start_dontforget(bootstrap_servers=bootstrap_servers, emailer_base_url=emailer_base_url, client=client)
            try:
                yield
            finally:
                await running.stop()

    app = FastAPI(lifespan=lifespan)

    @app.get("/DontForget/status")
    async def status():
        return {"topic": TOPIC, "reading": True}

    return app
