"""Runs DontForget: `uvicorn dontforget.main:build_app --factory`. Settings come from the environment."""

import os

from dontforget.app import create_app


def build_app():
    return create_app(
        bootstrap_servers=os.environ.get("KAFKA_BROKERS", "localhost:9092"),
        emailer_base_url=os.environ.get("EMAILER_BASE_URL", "http://localhost:9001"),
    )
