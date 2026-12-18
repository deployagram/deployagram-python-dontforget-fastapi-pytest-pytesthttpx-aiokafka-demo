"""Starts Kafka in Docker, through Testcontainers, on a network of its own. Once per test run."""

from testcontainers.community.kafka import KafkaContainer
from testcontainers.core.network import Network

KAFKA_IMAGE = "confluentinc/cp-kafka:7.6.1"
# The Kafka address on the test network. The Collector, which is on that network, uses it.
KAFKA_NETWORK_BROKER = "kafka:9092"


class KafkaStack:
    def __init__(self):
        self.network = Network()
        self.kafka = KafkaContainer(image=KAFKA_IMAGE).with_network(self.network).with_network_aliases("kafka")

    def __enter__(self):
        self.network.create()
        try:
            self.kafka.start()
            self.bootstrap_servers = self.kafka.get_bootstrap_server()
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def __exit__(self, *exc_info):
        self.kafka.stop()
        self.network.remove()
