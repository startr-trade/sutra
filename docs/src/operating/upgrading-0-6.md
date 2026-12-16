# Upgrading within 0.6

What to check when an engine moves from one 0.6 release to a later one, oldest first. Read every
section after the version you run. A release that is not listed needs no action. What each release
added is in the [release notes](https://github.com/startr-trade/sutra/releases).

## 0.6.7

Instance snapshots are stored in a binary container. **An older release cannot read it, so upgrade
every replica at once.** See [The binary container](../internals/durable-execution.md#the-binary-container).

## 0.6.8

Engines that share one database should not stay on 0.6.5 to 0.6.7: under multi-replica load those
releases sent about half of all outbound messages twice. From 0.6.8 the outbox claim leases its
rows. See [Outbox processing](../architecture/replicas.md#outbox-processing-skip-locked-and-a-claim-lease).

## 0.6.18

Two changes in 0.6.18 can break a client that worked on 0.6.17: reads of `GET /sutra/instances*` now need the
admin key, and a synchronous HTTP flow with no `<q:reply>` now answers an empty body. This section covers those
two and points to the rest. No archive format, deploymentId or snapshot format changes. Two additive migrations
run at boot: V304 (a nullable `inbox_seen.instance_id`) and V1002 (a `deployment_endpoint_holder` table).

### Reading instances takes the admin key

`GET /sutra/instances`, its `?alias=` search and `GET /sutra/instances/{id}` now sit behind the admin gate
when admin auth is on (`sutra.admin.auth.*` or `sutra.admin.oidc.*`).

- No credential, or a wrong one, gets `401`. A valid OIDC token without the admin role gets `403`.
- Send what `/admin/*` takes: the admin key in `X-API-Key` (or the header you set with
  `SUTRA_ADMIN_AUTH_HEADER`), or the bearer token.
- `POST /sutra/instances/{id}/cancel` is not part of this change.

```console
$ curl -si "$B/sutra/instances?alias=orderId:O-100"
HTTP/1.1 401 Unauthorized

{"error":"unauthorized","reason":"missing or invalid admin auth key/secret"}
```

**An engine with no admin configuration at all still answers these routes without a key.** The gate applies
only when admin auth is configured, so an engine that never set it up behaves as before. Anyone who can reach
it can list instances and read one by id, including a value found through an alias. Either configure admin auth
(see [Configuration reference](configuration.md)) or keep that engine where only operators can reach it.

### A flow with no `<q:reply>` answers an empty body

On a synchronous HTTP channel (`ack-mode: on-complete`, the default), a flow with no `<q:reply>` now answers
`200` with an empty body. Every earlier version, from 0.2.0-rc.1 through 0.6.17, returned the instance's whole
variable map as JSON: `event.body`, the request's headers including the caller's `X-Api-Key`, and every variable
the flow set. A declared reply, and status codes, are unchanged.

What to do:

1. List the HTTP channels whose flow has no `<q:reply>` and whose callers read the answer.
2. Add a `<q:reply>` that returns exactly what the caller needs, and change the client to read only that.
3. If a log, a proxy or a client stored the old answers, they hold those credentials. Rotate the keys.

### Also changed

- A `202` from an `on-persist` HTTP channel that used to be empty now carries a JSON body when the flow replied
  nothing: [Acceptance receipts](../building/acceptance-receipts.md).
- A second deployment on a taken route, queue or consumer group is refused, and a new version drains the old one
  whole: [One endpoint, one deployment](../building/endpoint-claims.md).
- A declared `<q:source dedupKey>` now always dedupes. The recognised forms are `header.<name>`, `ce.id`,
  `body.<path>` and `amqp.message-id`. A new package with any other form is refused with
  `SUTRA.PARSE.Q_SOURCE.DEDUP_KEY_UNRECOGNISED`; one already deployed keeps running, dedupes nothing as before,
  and logs the code as an error. A repeat that used to run now answers as a duplicate. Don't key on a secret
  header: the value is stored in `inbox_seen` and can appear in refusal text and logs.
- Messages with no content type, refused deliveries, and references in connection properties:
  [Refused deliveries and connection references](inbound-refusals.md).
- A package with no `tenant` or `module` label on the `db` source gets a slot of its own and no longer replaces
  another unlabeled package. Undeploy the old one first, or label it.

## 0.6.19

**Check these against what you run:**

- **A connection property that starts with a secret scheme and a colon.** `env:`, `secret:`, `vault:`, `aws-secrets:`, `azure-kv:` and `gcp-secret:` now mean a reference in the properties listed in [References in connection properties](connection-references.md), so a Kafka broker called `vault` written `bootstrap.servers: vault:9092`, or a queue called `env:orders`, now fails to resolve and stops the channel. Write such a value through a default: `${BROKER:vault:9092}`. Other text with a colon, such as `kafka:9092`, is unaffected.
- **A `${NAME}` that 0.6.18 refused.** It now resolves, so the channel starts. Before 0.6.18 such a value was used as a literal name, so if you move a Kafka `group.id` from a literal `${NAME}` to a resolved one, it is a new consumer group and starts from `auto.offset.reset` (default `earliest`), not from the old group's offsets.
- **`RAW_BODY_UNMASKED` and `RAW_BODY_STORED` warn in more places.** They now also fire on a flow that reads a store a masking flow wrote raw text to. These are warnings, and `RAW_BODY_UNMASKED` becomes an error in a later release.

There is no migration, archive format, deploymentId or snapshot format change.

## 0.6.20

Two additive migrations run at boot: V1003 (deployments; it adds
`deployment_archive.retains_channels`, `FALSE` for rows drained before it existed) and V904
(coverage, at the store's next first use). There is no archive format, deploymentId or snapshot
format change.

**Check these against what you run:**

- **A `q:send` to a literal `local://` address that is not one of the package's own `transport: local` channels.** Another package, another version of this package, and a bare `local://<name>` are now refused by `sutra lint`, `sutra package` and every deploy path, with `SUTRA.CONFIG.SEND.LOCAL_DESTINATION_CROSSES_PACKAGE`. A destination containing `${` is not judged. A stored `db` deployment with such a send keeps running and logs the error at each load. **A file in a deployments folder with one goes `Failed` at the next scan, including the first boot after the upgrade.** Replace the send with an outbound channel the other package listens on.
- **A `calledElement`, or a `<q:dispatch>` case or default, that names no process of the package** is refused the same way, with `SUTRA.CONFIG.CALL_ACTIVITY.UNKNOWN_CALLED_ELEMENT`, with the same exemption for stored rows and the same effect on a folder. A `calledElement` that a `<q:dispatch>` replaces is never used, so it is not checked.
- **An old version can now hold an endpoint for as long as it has running instances.** If you move an endpoint from one module to another (another owner) while the old module's previous version is draining, the deploy is refused until that version retires. A version with instances parked indefinitely holds its channels indefinitely. `/sutra/deployments` shows the count under `drainingInstances`.
- **New traffic can start on the old version after the flip,** on the channels it keeps. Moving that traffic to the new version is up to your integration.
- **New warnings.** `SUTRA.CONFIG.PROPERTY.BLANK_REFERENCE`, `SUTRA.DEPLOY.ENDPOINT.CHANNEL_CHANGED`, `SUTRA.DEPLOY.ENDPOINT.START_ON_WAIT` and the lint warning `SUTRA.CONFIG.CHANNEL.START_AND_WAIT` warn about a deploy that changes a channel an older version has instances parked on, a start event that listens where an older version waits, and a blank reference. None of them refuses anything.

**Versions already draining when you upgrade the engine stop serving as before.** Only a version
superseded on 0.6.20 or later keeps the channels only it declares. The behaviour is described in
[Upgrading a deployment in place](../building/upgrading-in-place.md) and
[One endpoint, one deployment](../building/endpoint-claims.md).

## 0.6.21

There is no migration, and no archive format, deploymentId or snapshot format change.

**Check these against what you run:**

- **Kafka's `kafka.*` passthrough now refuses `sasl.*`, `ssl.*` and `enable.ssl.certificate.verification`.** A channel that sets one of them stops at startup. Use the typed properties in [Connecting to a TLS and SASL broker](broker-tls-sasl.md) instead. They could not have secured a connection before, because the engine's Kafka client was built without TLS.
- **A Kafka `sasl.username`, `sasl.password` or `tls-ca-pem` written as a literal is refused** with `SUTRA.STARTUP.REFUSED.HARDCODED_SECRET`, like the AMQP and RabbitMQ credentials. Write a reference.
- **A plaintext AMQP sink whose credentials the broker refuses now reports `SUTRA.OUTBOUND.AMQP.BROKER_AUTH_FAILED`,** where it reported `SEND_FAILED`. Update an alert that matches the old code.
- **The engine binary now includes its own OpenSSL 3.6.3, for the Kafka client** (librdkafka has no other TLS backend). The engine still loads no system libssl: `readelf -d` lists only libgcc_s, libm, libc and the loader. **An image scanner cannot see this copy;** it is tracked through `rust/Cargo.lock`, so `cargo audit` reports an advisory filed against the `openssl-src` crate. The image is about 8 MB larger. **Building from source now needs `perl`**, for OpenSSL's build.
- **Extension code that builds `AmqpChannelProperties` or `KafkaChannelProperties` with a struct literal** must add the new field (`tls_settings`, `security`).

## 0.6.22

Two additive migrations run at first boot: V305 and V306 (inbox). There is no archive format,
deploymentId or snapshot format change.

**Check these against what you run:**

- **A channel with both a start event and a wait of a compatible message type.** A message that
  correlates to a parked instance now resumes it and starts nothing, also with one version.
  `sutra lint` already warns these with `SUTRA.CONFIG.CHANNEL.START_AND_WAIT`. A flow that re-sent a
  business key on such a channel to start a second instance now answers the first.
- **A message whose key names a running instance that has not reached its wait yet** is refused with
  a retryable `WAIT_PENDING` answer instead of starting a new instance.
- **A retry across an upgrade is a duplicate** (202, naming the original instance). A changed key
  header, `dedupKey` path or channel name produces another key, and that message runs again.
- **A non-owning database role** needs `SELECT, INSERT` on the new `deployment_owner` table, which
  `inbox_seen`'s row-security policy reads.
- **`inbox_seen` gets an index built concurrently at first boot** (V306). It adds I/O in proportion
  to the table and blocks no writes. Two replicas booting together build it once.

**Known:** **`SUTRA.INBOUND.CAPABILITY_MISMATCH` answers HTTP 500.** A body the channel's codec or format
  contract cannot take (a nested body on a flat `csv` channel, a content type the codec does not
  accept) is the caller's fault, and a later release will answer it with 415. Nothing changes in
  0.6.22.

## 0.6.25

There is no migration, and no archive format, deploymentId or snapshot format change.

**Check this against what you run:**

- **If you expect timer surges, run more than one shard.** Set `sutra.engine.shards`
  (`SUTRA_ENGINE_SHARDS`, default `1`; see [Configuration](configuration.md)). Due timers now
  fire as fast as they fall due. With one shard, that work shares the single
  [execution lane](../architecture/execution-lanes.md) with new work, so new instances answer more
  slowly while a timer backlog drains. In a test at 200 new instances a second, each
  parking a 1 s timer, the median new-instance answer went from 2.5 ms to 59 ms with one shard, and
  from 1.9 ms to 2.6 ms with four.
