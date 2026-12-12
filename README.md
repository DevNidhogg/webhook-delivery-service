# Webhook Delivery Service

A durable single-process Java outbox for HTTPS event delivery. Applications enqueue payloads, configure trusted destinations and retry transient failures. No frontend or inbound HTTP server is required.

## Build and run

Java 17+. Use `./build.sh` or `build.bat` to create `dist/app.jar`. Maven coordinates: `io.nidhogg:webhook-delivery-service:1.0.0`. No external runtime libraries.

Set WEBHOOK_URL and WEBHOOK_SECRET_BASE64 in the environment. The secret must decode to at least 32 bytes. Configure these securely rather than committing credentials.

```sh
java -jar dist/app.jar outbox enqueue order-42 '{"type":"order.paid"}'
java -jar dist/app.jar outbox send
java -jar dist/app.jar outbox list
```

## Integration

```java
try (var service = new WebhookService(Path.of("outbox"), Map.of(
    "billing", new WebhookService.Destination(URI.create(billingUrl), secret)
))) {
    service.enqueue("order-42", "billing", "{\"type\":\"order.paid\"}", 5);
    service.start();
    // Keep the instance open for the lifetime of the host application.
}
```

Import io.nidhogg.webhook.WebhookService, java.nio.file.Path, java.net.URI and java.util.Map. The URL and secret come from trusted configuration. The payload is opaque UTF-8; validate JSON in the producer.

```mermaid
stateDiagram-v2
    [*] --> PENDING: persist event
    PENDING --> PENDING: reserve attempt
    PENDING --> DELIVERED: HTTP 2xx
    PENDING --> PENDING: transient failure
    PENDING --> DEAD: terminal failure
```

## Architecture and delivery semantics

WebhookService.java owns the durable spool, destination registry, scheduler, retry state machine and HMAC signing. Main.java is a CLI adapter. Enqueue is idempotent for the same ID, destination, payload and retry budget. Conflicting reuse fails. The single worker persists an attempt before sending. HTTP 408, 429, 5xx and transport failures trigger exponential backoff capped at one hour. Retry-After is not interpreted. Other non-2xx responses are terminal. Atomic replacement and file locks protect local state. Directory synchronization is best effort.

Delivery is not exactly once. If the receiver accepts an event before the sender records success, a retry can duplicate it. A crash after reserving the last attempt may consume that attempt. Receivers should deduplicate stable event IDs. Terminal events are retained; no automatic purge is provided. This is not an outbox transactionally coupled to a business database.

## Authentication and network boundary

Requests include X-Event-Id, X-Event-Timestamp (Unix seconds), and X-Event-Signature (sha256= followed by lowercase HMAC-SHA256 hexadecimal). The signed bytes are UTF-8 event ID, newline, timestamp, newline, exact body. Verify with constant-time comparison and enforce timestamp tolerance.

Only trusted, operator-configured HTTPS URLs are accepted; events select destination names. Redirects are disabled and standard TLS validation is retained. This reduces SSRF exposure but is not a complete network sandbox. Deploy with restricted egress and DNS controls. Configuration must not accept arbitrary untrusted URLs. Secrets are not persisted; payloads are stored in plaintext, so protect the spool.

## Complexity and limitations

One worker, at most 10,000 retained events, 64 KiB payloads and 20 attempts per event. Dispatch scans sorted files, costing O(N log N + B) for N events and B bytes. Enqueue can wait behind a network operation. No distributed workers or automatic archival.

Java 17 compilation, HMAC known-answer comparison, idempotency, destination rejection and reopen persistence were checked locally. Live HTTPS delivery and real network retry behavior, Maven, Windows and physical power-loss recovery were not verified.
