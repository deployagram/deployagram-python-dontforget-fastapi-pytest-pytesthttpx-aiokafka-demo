"""Test data, and the publisher the When step uses: a suggestion as JSON on the topic, keyed by the reader's email."""

import json

from aiokafka import AIOKafkaProducer

# The cross-org topic. ":" is not legal in a Kafka topic name, so "__COLON__" stands in for it.
TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"
EMAILER_URL = "http://localhost:9001"
EMAIL_PATH = "/Emailer/email"

READER_EMAIL = "test@deployagram.com"
BOOK = {"name": "Refactoring", "edition": "1st", "format": "paperback", "authors": ["Fowler Martin", "Beck Kent"]}

SUBJECT = "Don't forget to check this out!"
BODY = "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!"


def expected_email(address: str) -> dict:
    return {"email": address, "subject": SUBJECT, "body": BODY}


async def publish_suggestion(bootstrap_servers: str, address: str) -> None:
    """Writes a suggestion for `address` to the topic as JSON, and waits for Kafka to confirm it."""
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    await producer.start()
    try:
        await producer.send_and_wait(TOPIC, key=address, value={"email": address, "suggestion": BOOK})
    finally:
        await producer.stop()

# The names Deployagram records the calls by: DontForget calls the Emailer, namespaced as the Emailer is.
CALLER = "DontForget"
EMAILER = "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer"
