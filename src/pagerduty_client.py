"""Async httpx client and strict validators for PagerDuty Events API v2."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import httpx

PAGERDUTY_EVENTS_URL = 'https://events.pagerduty.com/v2/enqueue'
ALLOWED_EVENT_ACTIONS = frozenset({'trigger', 'acknowledge', 'resolve'})
ALLOWED_SEVERITIES = frozenset({'critical', 'error', 'warning', 'info'})
REQUEST_TIMEOUT = httpx.Timeout(20.0, connect=10.0)
MAX_RESPONSE_BYTES = 1024 * 1024  # 1 MiB

DEFAULT_SAMPLE_ALERT: dict[str, Any] = {
    'eventAction': 'trigger',
    'dedupKey': 'apify-sample-checkout-latency-01',
    'summary': 'Checkout API p99 latency exceeded 2500ms in us-east-1',
    'source': 'checkout-service.prod.internal',
    'severity': 'error',
    'component': 'payment-gateway',
    'group': 'checkout-platform',
    'eventClass': 'latency_slo_breach',
    'customDetails': {
        'p99Ms': 2840,
        'thresholdMs': 2500,
        'region': 'us-east-1',
    },
}


class PagerDutyAPIError(RuntimeError):
    """Raised when PagerDuty Events API v2 returns a non-success status or malformed response."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def redact_secrets(text: str, *secrets: str | None) -> str:
    """Scrub PagerDuty routing keys from logs, errors, and output fields."""
    cleaned = text
    for secret in secrets:
        if secret and len(secret) >= 4:
            cleaned = cleaned.replace(secret, '***REDACTED***')
    return cleaned


def build_event_envelope(
    raw_alert: dict[str, Any],
    *,
    index: int,
    routing_key: str,
    default_action: str = 'trigger',
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Validate an alert input and return (live_envelope, masked_preview)."""
    if not isinstance(raw_alert, dict):
        raise ValueError(f'Alert #{index} must be a JSON object.')

    event_action = str(raw_alert.get('eventAction') or default_action).strip().lower()
    if event_action not in ALLOWED_EVENT_ACTIONS:
        raise ValueError(
            f"Alert #{index} has invalid eventAction '{event_action}'. Expected trigger, acknowledge, or resolve."
        )

    raw_dedup = raw_alert.get('dedupKey')
    dedup_key: str | None = None
    if raw_dedup is not None:
        if not isinstance(raw_dedup, str):
            raise ValueError(f"Alert #{index} 'dedupKey' must be a string.")
        cleaned_dedup = raw_dedup.strip()
        if len(cleaned_dedup) > 255:
            raise ValueError(f"Alert #{index} 'dedupKey' exceeds PagerDuty's 255-character limit.")
        dedup_key = cleaned_dedup or None

    if event_action in {'acknowledge', 'resolve'} and not dedup_key:
        raise ValueError(
            f"Alert #{index} with eventAction='{event_action}' requires a non-empty 'dedupKey'."
        )

    envelope: dict[str, Any] = {
        'routing_key': routing_key,
        'event_action': event_action,
    }
    if dedup_key:
        envelope['dedup_key'] = dedup_key

    severity: str | None = None
    summary: str | None = None

    if event_action == 'trigger':
        raw_summary = raw_alert.get('summary')
        if not isinstance(raw_summary, str) or not raw_summary.strip():
            raise ValueError(f"Alert #{index} with eventAction='trigger' requires a non-empty 'summary'.")
        summary = raw_summary.strip()
        if len(summary) > 1024:
            raise ValueError(f"Alert #{index} 'summary' exceeds PagerDuty's 1024-character limit.")

        raw_source = raw_alert.get('source')
        if not isinstance(raw_source, str) or not raw_source.strip():
            raise ValueError(f"Alert #{index} with eventAction='trigger' requires a non-empty 'source'.")
        source = raw_source.strip()

        severity = str(raw_alert.get('severity') or 'error').strip().lower()
        if severity not in ALLOWED_SEVERITIES:
            raise ValueError(
                f"Alert #{index} has invalid severity '{severity}'. Expected critical, error, warning, or info."
            )

        payload: dict[str, Any] = {
            'summary': summary,
            'source': source,
            'severity': severity,
            'timestamp': str(raw_alert.get('timestamp') or datetime.now(timezone.utc).isoformat()),
        }
        if isinstance(raw_alert.get('component'), str) and raw_alert['component'].strip():
            payload['component'] = raw_alert['component'].strip()
        if isinstance(raw_alert.get('group'), str) and raw_alert['group'].strip():
            payload['group'] = raw_alert['group'].strip()

        event_class = raw_alert.get('eventClass') or raw_alert.get('class')
        if isinstance(event_class, str) and event_class.strip():
            payload['class'] = event_class.strip()

        custom_details = raw_alert.get('customDetails')
        if custom_details is not None:
            if not isinstance(custom_details, dict):
                raise ValueError(f"Alert #{index} 'customDetails' must be a JSON object.")
            payload['custom_details'] = custom_details

        envelope['payload'] = payload

        links = raw_alert.get('links')
        if isinstance(links, list) and links:
            envelope['links'] = links

        client_name = raw_alert.get('client')
        if isinstance(client_name, str) and client_name.strip():
            envelope['client'] = client_name.strip()
        client_url = raw_alert.get('clientUrl')
        if isinstance(client_url, str) and client_url.strip():
            envelope['client_url'] = client_url.strip()

    preview = dict(envelope)
    preview['routing_key'] = '***REDACTED***' if routing_key else '***DRY_RUN_PLACEHOLDER***'
    return envelope, preview


class PagerDutyEventsClient:
    """Zero-browser async client pinned strictly to PagerDuty Events API v2."""

    def __init__(self, *, user_agent: str) -> None:
        self.user_agent = user_agent
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> PagerDutyEventsClient:
        self._client = httpx.AsyncClient(
            timeout=REQUEST_TIMEOUT,
            follow_redirects=False,
            headers={
                'Content-Type': 'application/json',
                'Accept': 'application/json',
                'User-Agent': self.user_agent,
            },
        )
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def enqueue_event(self, envelope: dict[str, Any], *, routing_key: str) -> tuple[int, dict[str, Any]]:
        """POST an Events API v2 payload strictly to https://events.pagerduty.com/v2/enqueue."""
        assert self._client is not None
        try:
            async with self._client.stream('POST', PAGERDUTY_EVENTS_URL, json=envelope) as response:
                if 300 <= response.status_code < 400:
                    raise PagerDutyAPIError(
                        f'Unexpected redirect HTTP {response.status_code} from PagerDuty endpoint (redirects disallowed).',
                        status_code=response.status_code,
                    )

                chunks: list[bytes] = []
                total_bytes = 0
                async for chunk in response.aiter_bytes():
                    total_bytes += len(chunk)
                    if total_bytes > MAX_RESPONSE_BYTES:
                        raise PagerDutyAPIError(
                            f'PagerDuty response exceeded max size cap ({MAX_RESPONSE_BYTES} bytes).',
                            status_code=response.status_code,
                        )
                    chunks.append(chunk)

                raw_text = b''.join(chunks).decode(response.encoding or 'utf-8', errors='replace')
                if response.status_code >= 400:
                    safe_err = redact_secrets(raw_text[:400], routing_key)
                    raise PagerDutyAPIError(
                        f'PagerDuty Events API v2 HTTP {response.status_code}: {safe_err}',
                        status_code=response.status_code,
                    )

                parsed = json.loads(raw_text) if raw_text.strip() else {}
                if not isinstance(parsed, dict):
                    raise PagerDutyAPIError(
                        'Unexpected non-object JSON response from PagerDuty Events API v2.',
                        status_code=response.status_code,
                    )
                return response.status_code, parsed
        except PagerDutyAPIError:
            raise
        except json.JSONDecodeError as exc:
            raise PagerDutyAPIError(f'Invalid JSON response from PagerDuty: {exc}') from exc
        except httpx.HTTPError as exc:
            safe_msg = redact_secrets(str(exc), routing_key)
            raise PagerDutyAPIError(f'HTTP error contacting PagerDuty Events API v2: {safe_msg}') from exc
