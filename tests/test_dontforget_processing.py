import asyncio
import json

import httpx
import pytest
from deployagram_aiokafka import RecordingAIOKafkaConsumer
from deployagram_pytest_httpx import RecordingPytestHttpx
from pytest_httpx import HTTPXMock

from dontforget.consumer import build_consumer, start_dontforget
from dontforget.email import email_for
from tests.support import CALLER, EMAIL_PATH, EMAILER, EMAILER_URL, READER_EMAIL, expected_email, publish_suggestion


@pytest.mark.asyncio
async def test_a_suggestion_on_the_topic_is_emailed_to_its_reader(kafka_stack, logger, httpx_mock: HTTPXMock):
    # Each record is reported to the Collector as DontForget reads it, and each Emailer call as it is made.
    RecordingPytestHttpx(logger, caller=CALLER, callee=EMAILER).add(httpx_mock, "POST", EMAILER_URL + EMAIL_PATH, status=204)
    consumer = RecordingAIOKafkaConsumer(build_consumer(kafka_stack.bootstrap_servers, "boot-dont-forget-test"), logger, CALLER)
    async with httpx.AsyncClient() as client:
        running = await start_dontforget(bootstrap_servers=kafka_stack.bootstrap_servers, emailer_base_url=EMAILER_URL, client=client,
                                         consumer=consumer)
        try:
            await publish_suggestion(kafka_stack.bootstrap_servers, READER_EMAIL)
            await wait_for_requests(httpx_mock, 1)
        finally:
            await running.stop()

    requests = httpx_mock.get_requests()
    assert len(requests) == 1
    assert json.loads(requests[0].content) == expected_email(READER_EMAIL)


def test_the_body_names_the_book_and_the_first_word_of_each_author():
    email = email_for(READER_EMAIL, {"name": "Refactoring", "edition": "1st", "format": "paperback",
                                     "authors": ["Fowler Martin", "Beck Kent"]})

    assert email == expected_email(READER_EMAIL)


async def wait_for_requests(mock: HTTPXMock, count: int, seconds: float = 15) -> None:
    for _ in range(int(seconds * 10)):
        if len(mock.get_requests()) >= count:
            return
        await asyncio.sleep(0.1)
