"""Starts the Collector once for the run, and Kafka once, attached to the Collector's network. Marks each test's end on the Collector."""

import os
from pathlib import Path

import pytest

from deployagram_environment import Environment, read_env_file
from deployagram_kafka import KAFKA_COLLECTOR_ENVIRONMENT, connect_kafka, disconnect_kafka
from tests.kafka_stack import KAFKA_NETWORK_BROKER, KafkaStack
from tests.support import CALLER

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def deployagram_environment():
    """Finds or starts the Collector once per run, in runtime mode for Kafka. No Proxy: the Emailer is stubbed in-process."""
    env = {**read_env_file(ROOT / ".env"), **os.environ}
    with Environment(env=env, cwd=ROOT, proxy=False, collector_env=KAFKA_COLLECTOR_ENVIRONMENT) as environment:
        yield environment


@pytest.fixture(scope="session")
def logger(deployagram_environment):
    return deployagram_environment.logger_client()


@pytest.fixture(autouse=True)
def mark_test_end(request, logger):
    """Closes the test's sequence diagram on the Collector after the test, named DontForget.<test>."""
    yield
    logger.mark_end(f"{CALLER}.{request.node.name}")


@pytest.fixture(scope="session")
def kafka_stack(deployagram_environment):
    """Kafka, started once for the run and stopped at its end, even when a test fails. The Collector is attached to the Kafka network
    for the run, and detached before the network is removed."""
    with KafkaStack() as stack:
        connect_kafka(deployagram_environment, network=stack.network.name, broker_address=KAFKA_NETWORK_BROKER)
        try:
            yield stack
        finally:
            disconnect_kafka(deployagram_environment, network=stack.network.name)
