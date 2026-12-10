"""Main entry point for the PagerDuty Incident Trigger Apify Actor."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from apify import Actor

from .pagerduty_client import (
    DEFAULT_SAMPLE_ALERT,
    PAGERDUTY_EVENTS_URL,
    PagerDutyAPIError,
    PagerDutyEventsClient,
    build_event_envelope,
    redact_secrets,
)

ACTOR_SLUG = 'pagerduty-incident-trigger'
PRIMARY_EVENT = 'incident-triggered'
USER_AGENT = f'Apify-{ACTOR_SLUG}/0.1 (+https://apify.com/quickdraw/{ACTOR_SLUG})'


async def charge_primary_event(count: int) -> int:
    """Charge Pay-Per-Event units only in live mode when an event dispatch succeeds."""
    if count <= 0:
        return 0
    try:
        await Actor.charge(event_name=PRIMARY_EVENT, count=count)
        Actor.log.info(f"Charged PPE event '{PRIMARY_EVENT}' x{count}")
    except Exception as exc:  # noqa: BLE001 - safe fallback when PPE is not configured locally
        Actor.log.debug(f'Pay-Per-Event charge skipped locally: {exc}')
    return count


def _collect_raw_alerts(raw_input: dict[str, Any]) -> list[dict[str, Any]]:
    alerts = raw_input.get('alerts')
    if alerts is not None:
        if not isinstance(alerts, list) or not alerts:
            raise ValueError("Input field 'alerts' must be a non-empty array of alert objects.")
        return alerts

    single_keys = ('summary', 'source', 'dedupKey', 'eventAction', 'severity', 'component', 'group', 'eventClass', 'class', 'customDetails')
    if any(k in raw_input and raw_input[k] is not None for k in single_keys):
        return [
            {
                'eventAction': raw_input.get('eventAction', 'trigger'),
                'dedupKey': raw_input.get('dedupKey'),
                'summary': raw_input.get('summary') or DEFAULT_SAMPLE_ALERT['summary'],
                'source': raw_input.get('source') or DEFAULT_SAMPLE_ALERT['source'],
                'severity': raw_input.get('severity') or DEFAULT_SAMPLE_ALERT['severity'],
                'component': raw_input.get('component'),
                'group': raw_input.get('group'),
                'eventClass': raw_input.get('eventClass') or raw_input.get('class'),
                'customDetails': raw_input.get('customDetails'),
                'client': raw_input.get('client'),
                'clientUrl': raw_input.get('clientUrl'),
                'links': raw_input.get('links'),
            }
        ]
    return [dict(DEFAULT_SAMPLE_ALERT)]


async def main() -> None:
    """Run the PagerDuty Incident Trigger Apify Actor."""
    async with Actor:
        started_at = datetime.now(timezone.utc)
        raw_input = await Actor.get_input() or {}

        if not isinstance(raw_input, dict):
            await Actor.fail(status_message='Actor input must be a JSON object.')
            return

        dry_run = bool(raw_input.get('dryRun', True))
        raw_routing_key = raw_input.get('routingKey')
        routing_key = raw_routing_key.strip() if isinstance(raw_routing_key, str) else ''

        if not dry_run and not routing_key:
            await Actor.fail(
                status_message=(
                    "Live mode requires a PagerDuty Events API v2 'routingKey'. "
                    "Set 'dryRun': true to validate alert payloads without PagerDuty credentials."
                )
            )
            return

        try:
            raw_alerts = _collect_raw_alerts(raw_input)
            default_action = str(raw_input.get('eventAction') or 'trigger').strip().lower()
            prepared: list[tuple[dict[str, Any], dict[str, Any]]] = [
                build_event_envelope(
                    alert,
                    index=idx,
                    routing_key=routing_key,
                    default_action=default_action,
                )
                for idx, alert in enumerate(raw_alerts, start=1)
            ]
        except ValueError as exc:
            await Actor.fail(status_message=redact_secrets(str(exc), routing_key))
            return

        Actor.log.info(
            f'Starting {ACTOR_SLUG}: alerts={len(prepared)} | endpoint={PAGERDUTY_EVENTS_URL} | '
            f'routingKey={"configured" if routing_key else "none"} | dryRun={dry_run}'
        )

        succeeded_count = 0
        failed_count = 0
        billed_count = 0

        if dry_run:
            for idx, (envelope, preview) in enumerate(prepared, start=1):
                payload = envelope.get('payload') or {}
                record = {
                    'index': idx,
                    'eventAction': envelope['event_action'],
                    'dedupKey': envelope.get('dedup_key'),
                    'severity': payload.get('severity'),
                    'summary': payload.get('summary'),
                    'httpStatus': None,
                    'pagerdutyStatus': 'dry_run_validated',
                    'pagerdutyMessage': 'Validated locally (zero external requests made).',
                    'payloadPreview': preview,
                    'status': 'dry_run_validated',
                    'dryRun': True,
                    'error': None,
                }
                await Actor.push_data(record)
        else:
            async with PagerDutyEventsClient(user_agent=USER_AGENT) as client:
                for idx, (envelope, _) in enumerate(prepared, start=1):
                    payload = envelope.get('payload') or {}
                    try:
                        http_status, resp = await client.enqueue_event(envelope, routing_key=routing_key)
                        succeeded_count += 1
                        record = {
                            'index': idx,
                            'eventAction': envelope['event_action'],
                            'dedupKey': resp.get('dedup_key') or envelope.get('dedup_key'),
                            'severity': payload.get('severity'),
                            'summary': payload.get('summary'),
                            'httpStatus': http_status,
                            'pagerdutyStatus': resp.get('status'),
                            'pagerdutyMessage': resp.get('message'),
                            'status': 'succeeded',
                            'dryRun': False,
                            'error': None,
                        }
                        await Actor.push_data(record)
                        billed_count += await charge_primary_event(1)
                    except PagerDutyAPIError as exc:
                        failed_count += 1
                        safe_err = redact_secrets(str(exc), routing_key)
                        Actor.log.error(f'Alert #{idx} dispatch failed: {safe_err}')
                        await Actor.push_data(
                            {
                                'index': idx,
                                'eventAction': envelope['event_action'],
                                'dedupKey': envelope.get('dedup_key'),
                                'severity': payload.get('severity'),
                                'summary': payload.get('summary'),
                                'httpStatus': exc.status_code,
                                'pagerdutyStatus': 'error',
                                'pagerdutyMessage': None,
                                'status': 'error',
                                'dryRun': False,
                                'error': safe_err,
                            }
                        )

        finished_at = datetime.now(timezone.utc)
        output_summary = {
            'actor': ACTOR_SLUG,
            'endpoint': PAGERDUTY_EVENTS_URL,
            'dryRun': dry_run,
            'billedEvent': PRIMARY_EVENT if billed_count > 0 else None,
            'billedCount': billed_count,
            'alertsProcessed': len(prepared),
            'succeededCount': succeeded_count,
            'failedCount': failed_count,
            'durationSeconds': round((finished_at - started_at).total_seconds(), 3),
            'finishedAt': finished_at.isoformat(),
        }
        await Actor.set_value('OUTPUT', output_summary)
        Actor.log.info(
            f'Completed {ACTOR_SLUG}: succeeded={succeeded_count} | failed={failed_count} | '
            f'billedCount={billed_count} | dryRun={dry_run}'
        )
