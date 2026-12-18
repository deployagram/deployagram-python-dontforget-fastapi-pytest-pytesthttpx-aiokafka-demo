# Deployagram Python DontForget Demo (FastAPI, pytest, pytest-httpx, aiokafka)

An async Python service, built with FastAPI, that reads suggestions from a Kafka topic that another organisation publishes to, and
emails each reader through the Emailer. DontForget is an HTTP client (of the Emailer) and an async Kafka consumer. The tests are pytest
with pytest-asyncio, `pytest-httpx` standing in for the Emailer, and Kafka started in Docker through Testcontainers.

## What it does

* It reads JSON messages from `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic` with aiokafka. Kafka does not allow `:`
  in a topic name, so the topic name uses `__COLON__` in its place. The consumer starts from the earliest message.
* For each message it posts an email to the Emailer, with an httpx client: `POST /Emailer/email` with `Accept: application/json`, and a body of
  `{ email, subject, body }`.
* The body names the book and the first word of each author's name, for example "We think you've recently considered Refactoring
  (Fowler, Beck). The 1st edition is available in paperback!"
* A failed Emailer call stops the reader, and the error is raised by `stop()`. A failed email is not skipped silently.

The reader is started by the FastAPI lifespan, so it runs while the app runs. The one route, `GET /DontForget/status`, reports that it is reading.

## Tech

* Python 3.13, FastAPI, httpx (the Emailer client), aiokafka for the consumer
* pytest, pytest-asyncio, and pytest-httpx for the Emailer. pytest-httpx 0.36 needs `httpx==0.28.*` and `pytest==9.*`
* Testcontainers starts Kafka in Docker for the tests. Docker must be running

## Project layout

```
dontforget/
    app.py        the FastAPI app: its lifespan starts the reader, and GET /DontForget/status
    consumer.py   reads the topic on an asyncio task, and emails each suggestion
    email.py      the email for a suggestion, and the author surnames
    emailer.py    POST /Emailer/email, through an httpx client
    main.py       build_app(), for uvicorn
tests/
    conftest.py                   starts the Collector and Kafka once for the run, and marks each test's end
    kafka_stack.py                Kafka in Docker, on a network of its own
    support.py                    the test data, and the publisher that writes the suggestion as JSON
    test_dontforget_processing.py the suggestion is emailed; the email's body (Deployagram instrumented)
```

## Run the application

It needs Kafka, and an Emailer to call. The settings come from the environment: `KAFKA_BROKERS` (default `localhost:9092`) and
`EMAILER_BASE_URL` (default `http://localhost:9001`).

```bash
.venv/bin/uvicorn dontforget.main:build_app --factory --host 127.0.0.1 --port 8084
```

## Run the tests

```bash
python3.13 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest
```

## Deployagram

The tests are instrumented with Deployagram. The calls are recorded on the Collector:

| Call | How it is recorded |
|---|---|
| Kafka → DontForget (the consumed message) | `deployagram-aiokafka` `RecordingAIOKafkaConsumer` records each record as it is read, before DontForget handles it |
| DontForget → Emailer (the HTTP call) | `deployagram-pytest-httpx` `RecordingPytestHttpx` records each stubbed call from the pytest-httpx callback |

* `tests/conftest.py` starts the Collector in Kafka runtime mode, then Kafka on a Docker network of its own, and attaches the Collector to
  that network for the run. The Collector is detached before the network is removed.
* There is no Proxy, so the run does not start one. The Emailer is named `ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer`.
* Each test's end is marked as `DontForget.<test name>`, by an autouse fixture.
* `.github/workflows/prod-release.yml` starts a Collector before the build, marks the test run complete, runs the contract query, flushes the
  run to Deployagram Cloud, and runs the contract check.

To run the tests with Deployagram, copy the `.env` and `.deployagram` files into this folder. Neither is checked in.

The `deployagram-*` packages (`deployagram-environment`, `deployagram-kafka`, `deployagram-aiokafka`, `deployagram-pytest-httpx`, `deployagram-core`, `deployagram-logger-client`) are pinned in `requirements.txt`, so `pip install -r requirements.txt` installs them from PyPI.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
