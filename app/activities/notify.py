"""External side effect: send a notification (mock provider only).

An external call cannot share a database transaction, so exactly-once is not
achievable. What this activity guarantees instead:

1. **Intent before action.** A ``pending`` ledger row is committed before the
   provider is called.
2. **Provider idempotency key.** Every attempt sends the same key, derived
   from the operation identity, so a provider that honours keys deduplicates
   a resend.
3. **Reconciliation of ambiguous outcomes.** A later attempt that finds the
   row still ``pending`` cannot know whether the earlier attempt's request
   was accepted (the worker may have crashed, or the acknowledgement may have
   been lost). It asks the provider (``lookup``). If the provider supports
   neither lookups nor idempotency keys, the row becomes ``unknown`` and the
   step fails with a non-retryable ``OperationOutcomeUnknown`` for a human to
   resolve. It never guesses.
4. **Outcome after action.** ``succeeded``, or ``failed`` for a definite
   rejection. Timeouts and other ambiguous errors leave the row ``pending``
   and are retried by Temporal; the retry reconciles first.

The provider request has its own timeout (``NOTIFY_TIMEOUT_SECONDS``), below
the activity's start-to-close timeout, so the activity can still record the
outcome. Real e-mail is never sent: the only provider is the in-memory mock.
"""

from __future__ import annotations

import asyncio

from temporalio import activity
from temporalio.exceptions import ApplicationError

from app.activities.common import (
    dump_step_output,
    parse_step_input,
    raise_application_error,
    raise_for_unexpected,
)
from app.activities.idempotency import (
    claim,
    mark_compensated,
    operation_key,
    provider_idempotency_key,
    request_hash,
)
from app.activities.persistence import session_factory
from app.activities.saga_schemas import (
    CompensationRequest,
    CompensationResult,
    SendEmailInput,
    SendEmailOutput,
)
from app.db.models import (
    OP_FAILED,
    OP_PENDING,
    OP_SUCCEEDED,
    OP_UNKNOWN,
    OperationRecord,
)
from app.integrations import errors as e
from app.integrations import factory
from app.integrations.errors import IntegrationError
from app.integrations.notify import NotificationProvider, SentMessage
from app.integrations.settings import get_ai_settings

SEND_EMAIL_TYPE = "notify.send_email.v1"
SEND_CORRECTION_TYPE = "notify.send_correction.v1"


async def _set_status(
    key: str, status: str, *, result: dict | None = None, error: str | None = None
) -> None:
    async with session_factory()() as session, session.begin():
        row = await session.get(OperationRecord, key, with_for_update=True)
        if row is None:
            return
        row.status = status
        if result is not None:
            row.result = result
            row.external_ref = result.get("message_id")
        row.error = error


def _output(provider: NotificationProvider, message: SentMessage) -> dict:
    return dump_step_output(
        SendEmailOutput(
            message_id=message.message_id,
            provider=provider.name,
            idempotency_key=message.idempotency_key,
        )
    )


async def _send(
    provider: NotificationProvider,
    *,
    to: str,
    subject: str,
    body: str,
    idempotency_key: str,
    kind: str,
) -> SentMessage:
    timeout = get_ai_settings().notify_timeout_seconds
    try:
        async with asyncio.timeout(timeout):
            return await provider.send(
                to=to,
                subject=subject,
                body=body,
                idempotency_key=idempotency_key,
                kind=kind,
            )
    except TimeoutError:
        raise IntegrationError(
            e.NOTIFY_TIMEOUT,
            f"Notification provider did not answer within {timeout:g}s",
            retryable=True,
        ) from None


async def _reconcile(
    provider: NotificationProvider, key: str, idem: str
) -> SentMessage | None:
    """Resolve a ``pending`` row left by an earlier attempt.

    Returns the accepted message if the provider has it, None if it is
    definitely safe to send (again) with the same idempotency key, and raises
    ``OperationOutcomeUnknown`` if the provider cannot tell us.
    """
    if provider.supports_lookup:
        return await provider.lookup(idem)
    if provider.supports_idempotency_keys:
        return None  # resending with the same key cannot duplicate
    await _set_status(
        key, OP_UNKNOWN, error="earlier attempt's outcome cannot be determined"
    )
    raise ApplicationError(
        f"Operation {key}: an earlier attempt may have sent the message and the "
        "provider supports neither lookups nor idempotency keys. Check the "
        "provider manually, then resolve the ledger row.",
        {"operation_key": key, "idempotency_key": idem},
        type=e.OPERATION_OUTCOME_UNKNOWN,
        non_retryable=True,
    )


@activity.defn(name=SEND_EMAIL_TYPE)
async def send_email_activity(payload: dict) -> dict:
    data = parse_step_input(SendEmailInput, payload)
    info = activity.info()
    key = operation_key()
    idem = provider_idempotency_key(key)
    try:
        provider = factory.build_notification_provider()
        # 1. Intent (committed before the provider is called).
        async with session_factory()() as session, session.begin():
            row, created = await claim(
                session,
                key=key,
                operation_type=SEND_EMAIL_TYPE,
                req_hash=request_hash(data.model_dump()),
                attempt=info.attempt,
            )
            status, stored = row.status, row.result
            if status == OP_FAILED:
                row.status = OP_PENDING  # a definite failure sent nothing
                status = OP_PENDING
                created = True  # nothing to reconcile
        if status == OP_SUCCEEDED and stored is not None:
            return stored
        if status == OP_UNKNOWN:
            raise ApplicationError(
                f"Operation {key} is awaiting manual reconciliation",
                {"operation_key": key, "idempotency_key": idem},
                type=e.OPERATION_OUTCOME_UNKNOWN,
                non_retryable=True,
            )

        # 2. Reconcile an ambiguous earlier attempt.
        if status == OP_PENDING and not created:
            found = await _reconcile(provider, key, idem)
            if found is not None:
                result = _output(provider, found)
                await _set_status(key, OP_SUCCEEDED, result=result)
                activity.logger.info("notify.send_email: reconciled %s", key)
                return result

        # 3. Act, with the provider idempotency key.
        try:
            message = await _send(
                provider,
                to=data.to,
                subject=data.subject,
                body=data.body,
                idempotency_key=idem,
                kind="message",
            )
        except IntegrationError as err:
            if not err.retryable:
                # A definite rejection (auth, invalid request, quota): nothing
                # was sent. Ambiguous errors leave the row pending.
                await _set_status(key, OP_FAILED, error=err.error_type)
            raise

        # 4. Outcome.
        result = _output(provider, message)
        await _set_status(key, OP_SUCCEEDED, result=result)
    except IntegrationError as err:
        raise_application_error(err)
    except ApplicationError:
        raise
    except Exception as err:  # noqa: BLE001
        raise_for_unexpected(err, "notify.send_email")
    activity.logger.info("notify.send_email: sent %s", key)
    return result


@activity.defn(name=SEND_CORRECTION_TYPE)
async def send_correction_activity(payload: dict) -> dict:
    """Compensation for notify.send_email.

    E-mail cannot be unsent, so the compensation is a *correcting* message
    ("please disregard"). It is sent only if the original was (or may have
    been) accepted. Otherwise the forward operation is tombstoned so that a
    late attempt of it is refused.
    """
    request = parse_step_input(CompensationRequest, payload)
    info = activity.info()
    key = operation_key()
    forward_key = operation_key(request.forward_step_id)
    try:
        provider = factory.build_notification_provider()
        async with session_factory()() as session, session.begin():
            row, _ = await claim(
                session,
                key=key,
                operation_type=SEND_CORRECTION_TYPE,
                req_hash=request_hash(request.model_dump()),
                attempt=info.attempt,
            )
            if row.status == OP_SUCCEEDED and row.result is not None:
                return row.result
            forward = await session.get(OperationRecord, forward_key)
            forward_status = forward.status if forward else None

        original: SentMessage | None = None
        if forward_status in (OP_SUCCEEDED, OP_PENDING, OP_UNKNOWN):
            # Accepted, or possibly accepted. The ledger deliberately stores
            # no message content, so the provider is asked for the original
            # (which also settles an ambiguous forward outcome).
            if not provider.supports_lookup:
                raise ApplicationError(
                    f"Cannot determine or address a correction for {forward_key} "
                    "without a provider lookup; resolve manually",
                    {"operation_key": forward_key},
                    type=e.OPERATION_OUTCOME_UNKNOWN,
                    non_retryable=True,
                )
            original = await provider.lookup(provider_idempotency_key(forward_key))
        # else: never claimed, definitely failed, or already compensated.

        sent = original is not None
        if original is not None:
            await _send(
                provider,
                to=original.to,
                subject=f"Correction: {original.subject}"[:200],
                body=(
                    "Please disregard our previous message. The workflow that "
                    "sent it did not complete."
                ),
                idempotency_key=provider_idempotency_key(key),
                kind="correction",
            )
        async with session_factory()() as session, session.begin():
            await mark_compensated(
                session, key=forward_key, operation_type=SEND_EMAIL_TYPE
            )
            row, _ = await claim(
                session,
                key=key,
                operation_type=SEND_CORRECTION_TYPE,
                req_hash=request_hash(request.model_dump()),
                attempt=info.attempt,
            )
            result = dump_step_output(
                CompensationResult(
                    action="corrected" if sent else "nothing_to_undo",
                    forward_operation_key=forward_key,
                    detail=(
                        "sent a correction message"
                        if sent
                        else "the original message was never accepted"
                    ),
                )
            )
            row.status = OP_SUCCEEDED
            row.result = result
    except IntegrationError as err:
        raise_application_error(err)
    except ApplicationError:
        raise
    except Exception as err:  # noqa: BLE001
        raise_for_unexpected(err, "notify.send_correction")
    return result
