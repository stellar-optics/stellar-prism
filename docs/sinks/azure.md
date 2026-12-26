# Azure Event Hubs and Service Bus sinks

Prism includes native sinks for Azure Event Hubs (`pkg/sink/azure.go`,
`AzureEventHubsSink`) and Azure Service Bus queues/topics
(`AzureServiceBusSink`). Both use the supported Azure SDK for Go
(`azeventhubs/v2`, `azservicebus`, `azidentity`) and the shared retry/backoff
machinery used by the other sinks.

- [Event Hubs setup](#event-hubs-setup)
- [Service Bus setup](#service-bus-setup)
- [Authentication](#authentication)
- [Configuration flags](#configuration-flags)
- [Example usage](#example-usage)
- [Message format](#message-format)
- [Retries, timeouts and delivery](#retries-timeouts-and-delivery)
- [Operational notes](#operational-notes)

---

## Event Hubs setup

1. Create an Event Hubs namespace and an Event Hub (or use an existing one).
2. For Entra ID, grant the identity the **Azure Event Hubs Data Sender** role on
   the Event Hub or namespace.
3. For SAS, create a namespace or Event Hub shared access policy with **Send**
   permission and copy a connection string. Pass the destination explicitly
   with `--sink-azure-event-hub` (the Go constructor also accepts a connection
   string containing `EntityPath=<hub>` with an empty Event Hub name).
4. The namespace host used with Entra ID is the fully qualified name, for
   example `myns.servicebus.windows.net`.

The CLI builds a producer client and wraps the sink in `stream.NewBatcher`, so
records are sent in batches up to `--sink-azure-event-hub-batch-size` or after
`--sink-azure-flush-interval`.

## Service Bus setup

1. Create a Service Bus namespace and either a **queue** or a **topic**.
   (The sink publishes to the queue/topic directly; subscriptions are a
   consumer concern.)
2. For Entra ID, grant the identity **Azure Service Bus Data Sender** on the
   queue or topic.
3. For SAS, create a shared access policy with **Send** permission and use its
   connection string.
4. Set exactly one of `--sink-azure-servicebus-queue` or
   `--sink-azure-servicebus-topic` per destination. Both flags may be given to
   publish the stream to a queue and a topic at the same time.

The sink creates one Service Bus sender for the configured entity and sends
message batches. `MessageID` is set to the Prism record ID, so Service Bus
duplicate detection works when enabled on the entity.

## Authentication

Authentication is selected by `sink.AzureAuthOptions` and the corresponding
CLI flags. Credentials are never hardcoded, logged or included in error
messages.

| Mode | How to configure | Notes |
|---|---|---|
| SAS connection string | `--sink-azure-connection-string` (or `PRISM_SINK_AZURE_CONNECTION_STRING`, `PRISM_AZURE_CONNECTION_STRING`, `--sink-azure-connection-string-file` / `@file`) | Prefer the file or environment form so the secret does not appear in shell history/process listings. |
| Service principal (Entra ID) | `--sink-azure-tenant-id`, `--sink-azure-client-id`, `--sink-azure-client-secret` (or `PRISM_SINK_AZURE_CLIENT_SECRET` / `PRISM_AZURE_CLIENT_SECRET` / file) plus `--sink-azure-namespace` | Uses `azidentity.NewClientSecretCredential`; all three values must be set together. |
| Managed identity | `--sink-azure-managed-identity` plus optional `--sink-azure-managed-identity-client-id` (user-assigned) and `--sink-azure-namespace` | Uses `azidentity.NewManagedIdentityCredential`. Works on Azure hosts with system- or user-assigned identity. |
| Default Azure credential chain | `--sink-azure-namespace` only | Uses `azidentity.NewDefaultAzureCredential` (environment, workload identity, managed identity, developer credentials in its standard order). |

Secret values support the project's standard secret handling:
`--sink-azure-connection-string-file`, `--sink-azure-client-secret-file`,
`@/path/to/file`, `PRISM_*` environment variables and redacted config output.
`prism` warns when a literal secret is passed on the command line and masks it
in dry-run output.

## Configuration flags

These flags exist on every streaming command (`events`, `ledgers`,
`transactions`, and other commands sharing the sink flags).

### Shared Azure flags

| Flag | Default | Description |
|---|---|---|
| `--sink-azure-namespace` | — | fully qualified namespace, e.g. `myns.servicebus.windows.net` |
| `--sink-azure-connection-string` | — | SAS connection string (secret) |
| `--sink-azure-tenant-id` | — | Entra ID tenant ID |
| `--sink-azure-client-id` | — | Entra ID client ID |
| `--sink-azure-client-secret` | — | Entra ID client secret (secret) |
| `--sink-azure-managed-identity` | `false` | force managed identity authentication |
| `--sink-azure-managed-identity-client-id` | — | user-assigned managed identity client ID |
| `--sink-azure-flush-interval` | `250ms` | flush a partial Event Hubs/Service Bus batch after this interval (0 sends synchronously per record) |

### Event Hubs flags

| Flag | Default | Description |
|---|---|---|
| `--sink-azure-event-hub` | — | Event Hub name; enables the sink |
| `--sink-azure-event-hub-batch-size` | `50` | maximum records per batch |
| `--sink-azure-event-hub-timeout` | `30s` | timeout for one send attempt |
| `--sink-azure-event-hub-max-retries` | `3` | retries for transient failures |
| `--sink-azure-event-hub-initial-backoff` | `200ms` | first retry wait (doubles per attempt) |
| `--sink-azure-event-hub-max-backoff` | `5s` | cap on one retry wait |

### Service Bus flags

| Flag | Default | Description |
|---|---|---|
| `--sink-azure-servicebus-queue` | — | queue name; enables the sink for that queue |
| `--sink-azure-servicebus-topic` | — | topic name; enables the sink for that topic |
| `--sink-azure-servicebus-batch-size` | `50` | maximum messages per batch |
| `--sink-azure-servicebus-timeout` | `30s` | timeout for one send attempt |
| `--sink-azure-servicebus-max-retries` | `3` | retries for transient failures |
| `--sink-azure-servicebus-initial-backoff` | `200ms` | first retry wait |
| `--sink-azure-servicebus-max-backoff` | `5s` | cap on one retry wait |

`--sink-azure-namespace` or `--sink-azure-connection-string` is required for
any Azure destination. A destination flag without either is rejected during
validation. Partial service-principal settings and managed-identity client IDs
without `--sink-azure-managed-identity` are rejected as well.

## Example usage

Event Hubs with a managed identity:

```sh
prism events --contract CDLZF...CYSC --follow \
  --sink-azure-namespace myns.servicebus.windows.net \
  --sink-azure-event-hub soroban-events \
  --sink-azure-managed-identity
```

Event Hubs with SAS from a secret file:

```sh
prism events --contract CDLZF...CYSC --follow \
  --sink-azure-connection-string-file /run/secrets/eventhubs-connection \
  --sink-azure-event-hub soroban-events
```

Service Bus queue with a service principal:

```sh
export PRISM_AZURE_CLIENT_SECRET="$(cat /run/secrets/azure-client-secret)"
prism events --follow \
  --sink-azure-namespace myns.servicebus.windows.net \
  --sink-azure-tenant-id "$TENANT_ID" \
  --sink-azure-client-id "$CLIENT_ID" \
  --sink-azure-servicebus-queue soroban-events
```

Service Bus topic with SAS:

```sh
prism events --follow \
  --sink-azure-connection-string "$SERVICE_BUS_CONNECTION_STRING" \
  --sink-azure-servicebus-topic soroban-events
```

The service principal secret can also be supplied through
`PRISM_SINK_AZURE_CLIENT_SECRET` or `--sink-azure-client-secret-file`; the
connection string can be supplied through `PRISM_SINK_AZURE_CONNECTION_STRING`,
`PRISM_AZURE_CONNECTION_STRING`, or `--sink-azure-connection-string-file`.

Go library use:

```go
eh, err := sink.NewAzureEventHubsSink(ctx, sink.AzureEventHubsConfig{
    Auth: sink.AzureAuthOptions{
        Namespace:          "myns.servicebus.windows.net",
        UseManagedIdentity: true,
    },
    EventHubName: "soroban-events",
    BatchSize:    50,
})

sb, err := sink.NewAzureServiceBusSink(ctx, sink.AzureServiceBusConfig{
    Auth:  sink.AzureAuthOptions{Namespace: "myns.servicebus.windows.net", UseManagedIdentity: true},
    Queue: "soroban-events", // or Topic
})
```

Tests substitute the `EventHubSender` / `ServiceBusSender` interfaces, so no
Azure credentials or network access are needed for ordinary unit and CI tests.

## Message format

The body is the same JSON record produced by `sink.MarshalRecord` (identical to
`prism --json`; with `--raw`, XDR fields stay base64-encoded). Metadata is
attached as properties/application properties:

| Property | Value |
|---|---|
| `prism-record-id` | record ID (also Event Hubs `MessageID` and Service Bus `MessageID`) |
| `prism-kind` | record kind |
| `prism-ledger` | ledger sequence |
| `prism-contract-id` | contract ID when the record has one |
| `prism-schema` | JSON record schema version |
| `prism-time` | RFC3339Nano timestamp when present |

Service Bus messages also set `ContentType: application/json`.

## Retries, timeouts and delivery

- **Batching.** `EmitBatch` splits records into chunks of `BatchSize` and sends
  each chunk with one sender call. The CLI additionally wraps each Azure sink
  in `stream.NewBatcher` with `--sink-azure-flush-interval`, matching the AWS
  and webhook sink pattern.
- **Timeouts and cancellation.** Every send attempt runs under a context with
  the configured timeout (30s default). A cancelled or expired context stops
  immediately and returns `context.Canceled` / `context.DeadlineExceeded`;
  nothing is silently dropped.
- **Retry classification.** HTTP 408, 425, 429 and 5xx responses, plus
  transient network errors, are retried with exponential backoff and optional
  jitter (capped by max backoff). Authentication/authorisation failures (401,
  403), other 4xx responses and context cancellation are permanent and fail
  immediately. The shared `sendWithRetry` helper is used by both Azure sinks.
- **No silent drops.** If all attempts fail, the error propagates to the
  tailer, which does not advance the cursor past the failed batch. A later run
  or the dead-letter/retry wrapper can replay the records.
- **Delivery guarantee.** Delivery is **at-least-once**. Prism does not claim
  exactly-once delivery to Azure: a lost acknowledgement can cause the same
  record to be sent again. Use `MessageID`/`prism-record-id` with Event Hubs
  duplicate detection or Service Bus duplicate detection, and make consumers
  idempotent by record ID.

## Operational notes

- **Permissions.** Managed identity and service principals need data-plane
  sender roles, not management-plane owner roles.
- **Closing.** `Close` is idempotent and closes the SDK producer/sender/client
  created by the sink. Injected senders used by tests are not closed.
- **Error text.** SDK errors are wrapped without embedding connection strings
  or secrets. Review logs and configure `--sink-azure-*` secrets through
  files/environment variables.
- **Validation coverage.** Unit tests cover delivery, batching, transient
  retries, permanent authentication errors, context cancellation, queue/topic
  and Event Hubs configuration, managed identity credential construction,
  secret redaction in errors, and the shared sink conformance suite. Real Azure
  delivery requires credentials and infrastructure and is not part of CI.
