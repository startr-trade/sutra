# Single-image observability stack

One container (`grafana/otel-lgtm`, pinned by tag and digest in [`compose.yaml`](compose.yaml)) with
an OpenTelemetry collector, Loki for log records, Tempo for traces, Prometheus for metrics and
Grafana. The engine's conformance suites mount the same two configuration files, so what they prove
is what is shipped.

It is made for development and tests: there is no high availability and no access control by default.

## Start it

```bash
docker compose -f deploy/observability/compose.yaml up -d
```

The ports are open on `127.0.0.1` only. Each can be changed with its variable:

| Variable | Default | Port |
|---|---|---|
| `SUTRA_OBSERVABILITY_OTLP_PORT` | 4317 | OTLP over gRPC |
| `SUTRA_OBSERVABILITY_OTLP_HTTP_PORT` | 4318 | OTLP over HTTP |
| `SUTRA_OBSERVABILITY_UI_PORT` | 3000 | Grafana (user `admin`, password `admin`) |

The data is kept in a named volume on `/data`.

## Point an engine at it

The engine has two separate export endpoints: the audit records
(`SUTRA_AUDIT_OTEL_ENDPOINT`) and its own traces, metrics and logs
(`SUTRA_TELEMETRY_OTLP_ENDPOINT`, or the standard `OTEL_EXPORTER_OTLP_ENDPOINT`).

One stack for both, for an engine that runs on the host:

```bash
SUTRA_AUDIT_OTEL_ENDPOINT=http://127.0.0.1:4317
SUTRA_TELEMETRY_OTLP_ENDPOINT=http://127.0.0.1:4317
```

One stack each: start a second, isolated instance for audit only, under another project name and
other ports, and give its port to the audit endpoint.

```bash
SUTRA_OBSERVABILITY_OTLP_PORT=14317 SUTRA_OBSERVABILITY_OTLP_HTTP_PORT=14318 \
SUTRA_OBSERVABILITY_UI_PORT=13000 \
  docker compose -p sutra-observability-audit -f deploy/observability/compose.yaml up -d

SUTRA_AUDIT_OTEL_ENDPOINT=http://127.0.0.1:14317
```

Audit records are log records of the service `sutra-audit` (`SUTRA_AUDIT_OTEL_SERVICE_NAME`) on the
scope `sutra.audit`. In Loki, `service.name` and `service.instance.id` are stream labels; every other
attribute is queried after a `|`, with its dots written as underscores:

```logql
{service_name="sutra-audit"} | scope_name="sutra.audit" | sutra_audit_spool_ref!=""
```

A record can arrive twice; a reader drops repeats by `sutra.audit.spool_ref`.

## Settings, and why

[`otelcol-config.yaml`](otelcol-config.yaml): the log pipeline has no batch processor, no sending
queue and no retry. The engine gets the log store's own answer and keeps a record until it is
stored. With the image's own pipeline a record is answered "accepted" before the store has seen it,
and a record the store refuses is lost. The collector also takes messages of up to 16 MiB.

[`loki-config.yaml`](loki-config.yaml) is the image's file with these additions:

| Setting | Why |
|---|---|
| `reject_old_samples: false` | An engine may ship records days late. |
| `max_line_size`, `max_structured_metadata_size`, `max_structured_metadata_entries_count` | A large record, or one with many attributes, is stored instead of refused. |
| `ingestion_rate_mb`, `ingestion_burst_size_mb`, `per_stream_rate_limit`, `per_stream_rate_limit_burst` | A backlog ships quickly. |
| `max_entries_limit_per_query: 20000` | One query returns up to 20,000 records. |
| `retention_period: 168h`, `compactor` | Log records are kept for seven days. |

In [`compose.yaml`](compose.yaml), metrics are kept for 30 days.

## Reading after an outage

A record that arrives late, for example after the stack or the network was down, is stored at once
but may be seen later. A record two hours old is in a query's answer within a second. A record a day
or more old is in none until Loki has written it out, which by itself it does after 30 minutes
without a new record in its stream (`chunk_idle_period`). `POST /flush` on Loki's port, inside the
container, writes it out at once.
