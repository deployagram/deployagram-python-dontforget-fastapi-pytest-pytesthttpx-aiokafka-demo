import asyncio
import json

import httpx
import pytest
from pytest_httpx import HTTPXMock

from dontforget.consumer import start_dontforget
from dontforget.email import email_for
from tests.support import EMAIL_PATH, EMAILER_URL, READER_EMAIL, expected_email, publish_suggestion


@pytest.mark.asyncio
async def test_a_suggestion_on_the_topic_is_emailed_to_its_reader(kafka_stack, httpx_mock: HTTPXMock):
    httpx_mock.add_response(method="POST", url=EMAILER_URL + EMAIL_PATH, status_code=204)
    async with httpx.AsyncClient() as client:
        running = await start_dontforget(bootstrap_servers=kafka_stack.bootstrap_servers, emailer_base_url=EMAILER_URL, client=client)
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
