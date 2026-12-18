import pytest

from tests.kafka_stack import KafkaStack


@pytest.fixture(scope="session")
def kafka_stack():
    """Kafka, started once for the run and stopped at its end, even when a test fails."""
    with KafkaStack() as stack:
        yield stack
