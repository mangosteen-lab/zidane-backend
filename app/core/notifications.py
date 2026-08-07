"""Notification channels for a finished execution.

Three independent channels, all driven by the workflow's `NotificationSpec`:

* **script** — run by the engine as a synthetic final task, so it gets a real log and a
  real agent, and shows up in the execution graph like any other step.
* **email** — SMTP to the execution owner.
* **webhook** — an HTTP POST with the execution summary.

They are independent by design: email can fire with no script, which is the common case.

Every channel is best-effort and never changes the execution's outcome. A build that
succeeded must not be reported as failed because an SMTP server was down.
"""
from __future__ import annotations

import asyncio
import json
import logging
import smtplib
from dataclasses import dataclass
from email.message import EmailMessage
from typing import Any

logger = logging.getLogger("zidane.notifications")


@dataclass
class NotificationContext:
    execution_id: str
    workflow_name: str
    status: str
    error: str
    notify_message: str
    inputs: dict[str, str]
    state: dict[str, str]
    step_status: dict[str, str]
    started_at: float
    finished_at: float
    url: str = ""

    def subject(self) -> str:
        return f"[zidane] {self.workflow_name} {self.status}"

    def body(self) -> str:
        lines = [
            f"Workflow : {self.workflow_name}",
            f"Status   : {self.status}",
            f"Execution: {self.execution_id}",
        ]
        if self.url:
            lines.append(f"Link     : {self.url}")
        if self.error:
            lines.append(f"Error    : {self.error}")
        duration = max(0.0, self.finished_at - self.started_at)
        lines.append(f"Duration : {duration:.1f}s")
        if self.inputs:
            lines.append("\nInputs:")
            lines += [f"  {k} = {v}" for k, v in sorted(self.inputs.items())]
        failed = [name for name, status in self.step_status.items()
                  if status in {"FAILED", "LOST", "TERMINATED"}]
        if failed:
            lines.append(f"\nFailed steps: {', '.join(failed)}")
        if self.notify_message:
            lines.append(f"\n{self.notify_message}")
        return "\n".join(lines)

    def to_dict(self) -> dict[str, Any]:
        return {
            "execution_id": self.execution_id, "workflow": self.workflow_name,
            "status": self.status, "error": self.error, "url": self.url,
            "notify_message": self.notify_message, "inputs": self.inputs,
            "state": self.state, "step_status": self.step_status,
            "started_at": self.started_at, "finished_at": self.finished_at,
        }


@dataclass
class SMTPConfig:
    host: str = ""
    port: int = 587
    username: str = ""
    password: str = ""
    sender: str = ""
    use_tls: bool = True

    @property
    def configured(self) -> bool:
        return bool(self.host and self.sender)


class Notifier:
    def __init__(self, smtp: SMTPConfig | None = None, public_url: str = "",
                 http_client: Any = None):
        self._smtp = smtp or SMTPConfig()
        self._public_url = public_url.rstrip("/")
        self._http = http_client

    def execution_url(self, execution_id: str) -> str:
        return f"{self._public_url}/executions/{execution_id}" if self._public_url else ""

    async def send_email(self, to: str, context: NotificationContext) -> bool:
        if not to:
            return False
        if not self._smtp.configured:
            # Say so once, loudly. Silently dropping a notification the user explicitly
            # enabled is the failure mode this whole module exists to avoid.
            logger.warning(
                "email notification requested for execution %s but SMTP is not "
                "configured (set ZIDANE_SMTP_HOST and ZIDANE_SMTP_FROM)",
                context.execution_id, extra={"execution_id": context.execution_id})
            return False
        message = EmailMessage()
        message["Subject"] = context.subject()
        message["From"] = self._smtp.sender
        message["To"] = to
        message.set_content(context.body())
        try:
            await asyncio.to_thread(self._send_sync, message)
            logger.info("emailed execution outcome to %s", to,
                        extra={"execution_id": context.execution_id})
            return True
        except Exception as exc:  # noqa: BLE001 - never fail an execution over SMTP
            logger.warning("email notification failed: %s", exc,
                           extra={"execution_id": context.execution_id})
            return False

    def _send_sync(self, message: EmailMessage) -> None:
        with smtplib.SMTP(self._smtp.host, self._smtp.port, timeout=20) as server:
            if self._smtp.use_tls:
                server.starttls()
            if self._smtp.username:
                server.login(self._smtp.username, self._smtp.password)
            server.send_message(message)

    async def send_webhook(self, url: str, context: NotificationContext) -> bool:
        if not url:
            return False
        try:
            client = self._http
            if client is None:
                import httpx

                client = httpx.AsyncClient(timeout=15.0)
                self._http = client
            response = await client.post(
                url, json=context.to_dict(),
                headers={"Content-Type": "application/json",
                         "User-Agent": "zidane-notifier/1"})
            if response.status_code >= 400:
                logger.warning("webhook %s returned %s", url, response.status_code,
                               extra={"execution_id": context.execution_id})
                return False
            return True
        except Exception as exc:  # noqa: BLE001
            logger.warning("webhook notification failed: %s", exc,
                           extra={"execution_id": context.execution_id})
            return False

    async def close(self) -> None:
        if self._http is not None and hasattr(self._http, "aclose"):
            await self._http.aclose()


def render_payload(context: NotificationContext) -> str:
    return json.dumps(context.to_dict(), default=str, indent=2)
