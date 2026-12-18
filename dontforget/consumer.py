"""Reads JSON suggestions from the suggestions topic with aiokafka, and emails each one to the Emailer, on an asyncio task."""

import asyncio
import json
import uuid

import httpx
from aiokafka import AIOKafkaConsumer

from dontforget.email import email_for
from dontforget.emailer import EmailerClient

TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"


def decode_value(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))


def build_consumer(bootstrap_servers: str, group_id: str) -> AIOKafkaConsumer:
    """A consumer for the topic, which starts from the earliest message and commits as it goes."""
    return AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=decode_value,
    )


class RunningDontForget:
    """A running DontForget. `stop()` ends the task and stops the consumer, and raises any error the task stopped with."""

    def __init__(self, consumer, task: asyncio.Task):
        self._consumer = consumer
        self._task = task

    async def stop(self) -> None:
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass
        finally:
            await self._consumer.stop()


async def start_dontforget(*, bootstrap_servers: str, emailer_base_url: str, client: httpx.AsyncClient,
                           consumer=None, group_id: str | None = None) -> RunningDontForget:
    """Starts reading from the topic. `consumer` is an aiokafka consumer; the default is built here, and can be given so that a test
    can wrap it. Returns once the consumer has started."""
    if consumer is None:
        consumer = build_consumer(bootstrap_servers, group_id or "boot-dont-forget-" + uuid.uuid4().hex)
    await consumer.start()
    emailer = EmailerClient(client, emailer_base_url)
    task = asyncio.create_task(read_suggestions(consumer, emailer))
    return RunningDontForget(consumer, task)


async def read_suggestions(consumer, emailer: EmailerClient) -> None:
    async for record in consumer:
        await emailer.send(email_for(record.value["email"], record.value["suggestion"]))
