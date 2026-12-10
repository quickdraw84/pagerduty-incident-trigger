## What does PagerDuty Incident Trigger do?

**PagerDuty Incident Trigger** is a zero-browser Python Apify Actor (BYOK — PagerDuty Events API v2 `routing_key`) that triggers, acknowledges, and resolves PagerDuty incidents strictly via `https://events.pagerduty.com/v2/enqueue`.

It validates incident payloads, enforces strict endpoint pinning (redirects disallowed), masks `routingKey` in all logs/outputs, and returns PagerDuty `dedup_key`, `status`, and response metadata.

---

## Key Features

- **Full Events API v2 Lifecycle:** Supports `trigger`, `acknowledge`, and `resolve` actions with `dedupKey` correlation (single-alert fields or batch `alerts` array).
- **Rich Alert Metadata:** Supports `summary`, `source`, `severity` (`critical`, `error`, `warning`, `info`), `component`, `group`, `eventClass`, and arbitrary `customDetails` JSON objects.
- **Strict Host & Secret Safety:** Hard-pinned exclusively to `https://events.pagerduty.com/v2/enqueue` with redirects disabled and automatic `routingKey` redaction.
- **Safe `dryRun: true` Default:** Validates all fields locally with zero external requests and zero PPE charges.

---

## Example Input (`dryRun: false`)

```json
{
    "routingKey": "YOUR_PAGERDUTY_ROUTING_KEY",
    "eventAction": "trigger",
    "dedupKey": "apify-sample-checkout-latency-01",
    "summary": "Checkout API p99 latency exceeded 2500ms in us-east-1",
    "source": "checkout-service.prod.internal",
    "severity": "error",
    "component": "payment-gateway",
    "group": "checkout-platform",
    "eventClass": "latency_slo_breach",
    "customDetails": {
        "p99Ms": 2840,
        "thresholdMs": 2500,
        "region": "us-east-1"
    },
    "dryRun": false
}
```

---

## Example Output (Dataset Item)

```json
{
    "index": 1,
    "eventAction": "trigger",
    "dedupKey": "apify-sample-checkout-latency-01",
    "severity": "error",
    "summary": "Checkout API p99 latency exceeded 2500ms in us-east-1",
    "httpStatus": 202,
    "pagerdutyStatus": "success",
    "pagerdutyMessage": "Event processed",
    "status": "succeeded",
    "dryRun": false
}
```

---

## MCP Integration

Connect monitoring Actors, AI SRE triage agents, or cron automations via the **Apify MCP Server** (`mcp.apify.com`) to `quickdraw/pagerduty-incident-trigger` to page on-call responders or auto-resolve incidents when checks recover.

---

## Pay-Per-Event Pricing

| Event | Price | Notes |
| :--- | :--- | :--- |
| `incident-triggered` | **$0.005 / event** | Charged once per successfully enqueued PagerDuty event in live mode (`dryRun: false`). |
| `dryRun: true` | **Free** | Validates alert payloads locally with zero external requests or PPE charges. |
