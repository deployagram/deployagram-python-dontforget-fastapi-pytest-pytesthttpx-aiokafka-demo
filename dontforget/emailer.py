"""POST /Emailer/email: sends the email request to the Emailer as JSON, through the httpx client it is given."""

import httpx

EMAIL_PATH = "/Emailer/email"
TIMEOUT_SECONDS = 10


class EmailerError(Exception):
    """Raised when the Emailer does not accept an email."""

    def __init__(self, status: int):
        super().__init__(f"Emailer responded with HTTP {status}")
        self.status = status


class EmailerClient:
    def __init__(self, client: httpx.AsyncClient, base_url: str):
        self._client = client
        self._url = base_url.rstrip("/") + EMAIL_PATH

    async def send(self, email: dict) -> None:
        response = await self._client.post(self._url, json=email, headers={"Accept": "application/json"}, timeout=TIMEOUT_SECONDS)
        if not response.is_success:
            raise EmailerError(response.status_code)
