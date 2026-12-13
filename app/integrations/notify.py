"""Notification (e-mail) provider: **mock only**. No real e-mail is ever sent.

The mock models what a real transactional e-mail API offers, so the
idempotency and reconciliation logic in ``app/activities/notify.py`` is
exercised against realistic behaviour:

- **Idempotency keys.** ``send`` with a key the provider has already seen
  returns the original message instead of sending a second one (like the
  ``Idempotency-Key`` header of Stripe, Postmark or SendGrid's batch IDs).
- **Lookup.** ``lookup(key)`` reports whether a message with that key was
  accepted, which is how an ambiguous outcome is reconciled.
- **Fault injection** for tests and demos: definite failures, and *lost
  acknowledgements*, where the provider accepts the message but the caller
  sees a timeout. That is the case where exactly-once delivery is impossible
  without the two features above.

The store is process-local and in memory: it stands in for the provider's own
database. A worker restart therefore "resets the provider" too, which is
acceptable for a mock but means crash experiments with e-mail steps are not
meaningful across processes (see README).

There is deliberately no SMTP or HTTP implementation. ``NOTIFY_PROVIDER``
accepts only ``mock`` and ``disabled``.
"""

from __future__ import annotations

import hashlib
import re
from collections import deque
from dataclasses import dataclass, field
from typing import Protocol

from app.integrations import errors as e
from app.integrations.errors import IntegrationError

# Deliberately strict: one address, no display names, no header injection.
_ADDRESS = re.compile(r"^[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,190}\.[A-Za-z]{2,24}$")


def valid_address(address: str) -> bool:
    return bool(_ADDRESS.match(address))


@dataclass(frozen=True)
class SentMessage:
    message_id: str
    idempotency_key: str
    to: str
    subject: str
    kind: str = "message"  # "message" or "correction"


class NotificationProvider(Protocol):
    name: str
    supports_idempotency_keys: bool
    supports_lookup: bool

    async def send(
        self, *, to: str, subject: str, body: str, idempotency_key: str, kind: str
    ) -> SentMessage: ...

    async def lookup(self, idempotency_key: str) -> SentMessage | None: ...


@dataclass
class MockEmailProvider:
    """In-memory stand-in for an e-mail API (see module docstring)."""

    name: str = "mock"
    supports_idempotency_keys: bool = True
    supports_lookup: bool = True
    # Accepted messages by idempotency key (the "provider database").
    accepted: dict[str, SentMessage] = field(default_factory=dict)
    # Every send request received, including deduplicated ones.
    send_requests: list[str] = field(default_factory=list)
    # Faults to apply to the next send requests, in order. Each is either an
    # IntegrationError (definite failure: nothing accepted) or the string
    # "lose_ack" (accepted, but the caller sees a timeout).
    faults: deque[IntegrationError | str] = field(default_factory=deque)

    def reset(self) -> None:
        self.accepted.clear()
        self.send_requests.clear()
        self.faults.clear()
        self.supports_idempotency_keys = True
        self.supports_lookup = True

    @property
    def deliveries(self) -> list[SentMessage]:
        return list(self.accepted.values())

    async def send(
        self, *, to: str, subject: str, body: str, idempotency_key: str, kind: str
    ) -> SentMessage:
        self.send_requests.append(idempotency_key)
        fault = self.faults.popleft() if self.faults else None
        if isinstance(fault, IntegrationError):
            raise fault
        if self.supports_idempotency_keys and idempotency_key in self.accepted:
            message = self.accepted[idempotency_key]
        else:
            digest = hashlib.sha256(
                f"{idempotency_key}:{len(self.send_requests)}".encode()
            ).hexdigest()[:16]
            message = SentMessage(
                message_id=f"mock-{digest}",
                idempotency_key=idempotency_key,
                to=to,
                subject=subject,
                kind=kind,
            )
            # Without idempotency keys a resend is a second delivery.
            key = (
                idempotency_key
                if self.supports_idempotency_keys
                else f"{idempotency_key}#{len(self.send_requests)}"
            )
            self.accepted[key] = message
        if fault == "lose_ack":
            raise IntegrationError(
                e.NOTIFY_TIMEOUT,
                "Notification provider did not acknowledge the request in time",
                retryable=True,
            )
        return message

    async def lookup(self, idempotency_key: str) -> SentMessage | None:
        if not self.supports_lookup:
            raise IntegrationError(
                e.UNSUPPORTED_OPERATION,
                "Notification provider does not support lookups",
                retryable=False,
            )
        return self.accepted.get(idempotency_key)


# The single process-wide mock (the "provider"). Tests reset it.
MOCK_EMAIL = MockEmailProvider()
