# audit-points: named points, read from each audit store

One process records five **named audit points**: a name, a lookup key and a few fields at a node.
An observer outside the engine reads them from the audit store that is configured. The same process
is run three times here: with the file store, with the SQL store, and with an observability
environment as the only store.

```
POST /channels/documents          { docId, pages, note }         point document.received
  Size           size := "long" or "short"                       point document.sized
  AwaitReview    POST /channels/documents/review
                 { docId, decision, reviewer }                   point review.answered
  Decide         outcome := "published" or "returned"            point document.decided
  End                                                            point document.closed
```

The points are declared in
[`document-review.bpmn`](deployments-src/default--audit-points--1.0.0/bpmn/document-review.bpmn).
`key` names the fact (`d-1|sized`), and the start event's `<q:alias>` gives every record the
correlation key `docId`. The field `message` holds the note's text, recorded because these commands
set `SUTRA_AUDIT_MESSAGE_TEXT=on`.

## Before you start

Docker, `jq`, the `sutra` CLI and an engine image, both 0.9.4 or later (set `SUTRA_ENGINE_IMAGE` for
a locally built image). All commands run from the repository root.

```bash
E=examples/audit-points
D=$E/deploy
sutra lint $E/deployments-src/default--audit-points--1.0.0 --audit
sutra package $E/deployments-src/default--audit-points--1.0.0 --out $D/deployments
```

Each run starts the stack with one store file (`compose.files.yaml`, `compose.sql.yaml` or
`compose.observability.yaml`), sends two messages and removes the stack again. After the
`up` of each run:

```bash
PORT=$($C port engine 8080 | cut -d: -f2)
H=(-H 'Content-Type: application/json' -H 'X-Api-Key: dev-only-audit-points-key')
until curl -sf http://127.0.0.1:$PORT/sutra/deployments | grep -q '"phase":"Active"'; do sleep 1; done
send() { curl -s -w " HTTP %{http_code}\n" -X POST "http://127.0.0.1:$PORT/channels/documents$1" "${H[@]}" -d "$2"; }

send ""      '{"docId":"d-1","pages":3,"note":"first draft"}'
send /review '{"docId":"d-1","decision":"approve","reviewer":"r-7"}'
curl -s "http://127.0.0.1:$PORT/admin/audit/position?settle=PT10S"
```

The position answers `"settled":true` once the store holds everything done before the request.

The lint lists the five points:

```text
bpmn/document-review.bpmn  process document-review: points · metadata → (engine default)
  AwaitReview  audited      explicit: review.answered (entered and left)
  Decide       audited      explicit: document.decided (left)
  End          audited      explicit: document.closed (left)
  Size         audited      explicit: document.sized (left)
  Start        audited      explicit: document.received (left)
```

## 1. Files

```bash
C="docker compose -f $D/compose.yaml -f $D/compose.files.yaml"
SUTRA_AUDIT_MESSAGE_TEXT=on $C up -d --wait
# send the two messages and wait for the position, as above
$C cp engine:/var/lib/sutra/audit ./audit
jq -c 'select(.point) | [.point,.key,.fields]' ./audit/*.jsonl
jq -c 'select(.key=="d-1|sized")' ./audit/*.jsonl
$C down -v
```

What it printed (2027-01-01; ids, times and ports differ from run to run):

```text
send ""       -> HTTP 200
send /review  -> HTTP 200
position      -> {"spoolId":"36def0d9-12c2-468d-a444-ac95ba0796f0","durable":14,"stores":[{"store":"jsonl","shipped":14,"last":12}],"settled":true}

jq of the points:
["document.received","d-1|received",{"docId":"d-1","message":"first draft","pages":3}]
["document.sized","d-1|sized",{"docId":"d-1","size":"short"}]
["review.answered","d-1|review",{"decision":"approve","docId":"d-1","reviewer":"r-7"}]
["document.decided","d-1|decided",{"docId":"d-1","outcome":"published"}]
["document.closed","d-1|closed",{"docId":"d-1","outcome":"published"}]

jq of one key:
{"instanceId":"283dfb81-570a-4d2f-9f13-ac85b41be850","deploymentId":"dep-32e11444517800922ce9412b","tenant":"default","seq":3,"at":"2027-01-01T03:51:49.267593405Z","eventType":"POINT","nodeId":"Size","payload":{},"correlation":{"docId":"d-1"},"point":"document.sized","key":"d-1|sized","fields":{"docId":"d-1","size":"short"},"attemptId":"0ecb961e-dfa1-44f4-8e82-bae967a030f7","attemptBase":0,"attemptAt":"2027-01-01T03:51:49.267363985Z","diagnosticJson":null,"spoolRef":"36def0d9-12c2-468d-a444-ac95ba0796f0:3"}
```

## 2. SQL

The reader gets a login of its own that can read the view `audit_point` and nothing else.

```bash
C="docker compose -f $D/compose.yaml -f $D/compose.sql.yaml"
SUTRA_AUDIT_MESSAGE_TEXT=on $C up -d --wait
# send the two messages and wait for the position, as above
$C exec engine-db psql -U postgres -d sutra_audit -c "CREATE ROLE point_reader LOGIN PASSWORD 'reader-dev-only'; GRANT USAGE ON SCHEMA public TO point_reader; GRANT SELECT ON audit_point TO point_reader; ALTER ROLE point_reader SET sutra.audit_across = 'on';"
$C exec -e PGPASSWORD=reader-dev-only engine-db psql -h 127.0.0.1 -U point_reader -d sutra_audit -c "SELECT name, key, fields, spool_ref FROM audit_point ORDER BY id"
$C exec -e PGPASSWORD=reader-dev-only engine-db psql -h 127.0.0.1 -U point_reader -d sutra_audit -c "SELECT count(*) FROM audit_point WHERE correlation @> '{\"docId\":\"d-1\"}'"
$C down -v
```

What it printed (2027-01-01; ids, times and ports differ from run to run):

```text
send ""       -> HTTP 200
send /review  -> HTTP 200
position      -> {"spoolId":"1cff500b-f70e-46db-ab11-455153135f88","durable":14,"stores":[{"store":"sql","shipped":14,"last":12}],"settled":true}

       name        |     key      |                           fields                           |                spool_ref                
-------------------+--------------+------------------------------------------------------------+-----------------------------------------
 document.received | d-1|received | {"docId": "d-1", "pages": 3, "message": "first draft"}     | 1cff500b-f70e-46db-ab11-455153135f88:2
 document.sized    | d-1|sized    | {"size": "short", "docId": "d-1"}                          | 1cff500b-f70e-46db-ab11-455153135f88:3
 review.answered   | d-1|review   | {"docId": "d-1", "decision": "approve", "reviewer": "r-7"} | 1cff500b-f70e-46db-ab11-455153135f88:9
 document.decided  | d-1|decided  | {"docId": "d-1", "outcome": "published"}                   | 1cff500b-f70e-46db-ab11-455153135f88:10
 document.closed   | d-1|closed   | {"docId": "d-1", "outcome": "published"}                   | 1cff500b-f70e-46db-ab11-455153135f88:11
(5 rows)

 count 
-------
     5
(1 row)
```

## 3. An observability environment as the only store

The environment is the single-image stack of [`deploy/observability`](../../deploy/observability/README.md),
whose collector passes Loki's own answer back to the engine. The engine joins its network
(`OBSERVABILITY_NETWORK`, by default `sutra-observability_default`).

```bash
docker compose -f deploy/observability/compose.yaml up -d
UI=$(docker compose -f deploy/observability/compose.yaml port observability 3000)
until curl -sf -u admin:admin http://$UI/api/datasources/proxy/uid/loki/loki/api/v1/labels >/dev/null; do sleep 2; done

C="docker compose -f $D/compose.yaml -f $D/compose.observability.yaml"
SUTRA_AUDIT_MESSAGE_TEXT=on $C up -d --wait
# send the two messages and wait for the position, as above

Q="curl -s -u admin:admin -G http://$UI/api/datasources/proxy/uid/loki/loki/api/v1/query_range"
$Q --data-urlencode 'query={service_name="sutra-audit"} | sutra_audit_point!=""' | jq -r '.data.result[].values[][1]' | jq -c '[.point,.key,.fields,.spoolRef]'
$Q --data-urlencode 'query={service_name="sutra-audit"} | sutra_audit_key="d-1|sized"' | jq -r '.data.result[].values[][1]'
$Q --data-urlencode 'query={service_name="sutra-audit"} | correlation_docId="d-1"' | jq '[.data.result[].values[]] | length'

$C down -v
docker compose -f deploy/observability/compose.yaml down -v
```

What it printed (2027-01-01; ids, times and ports differ from run to run):

```text
send ""       -> HTTP 200
send /review  -> HTTP 200
position      -> {"spoolId":"f8744524-74f0-4c2a-ac5f-5066daf7e66f","durable":14,"stores":[{"store":"otel","shipped":14,"last":12}],"settled":true}

all points:
["review.answered","d-1|review",{"decision":"approve","docId":"d-1","reviewer":"r-7"},"f8744524-74f0-4c2a-ac5f-5066daf7e66f:9"]
["document.decided","d-1|decided",{"docId":"d-1","outcome":"published"},"f8744524-74f0-4c2a-ac5f-5066daf7e66f:10"]
["document.closed","d-1|closed",{"docId":"d-1","outcome":"published"},"f8744524-74f0-4c2a-ac5f-5066daf7e66f:11"]
["document.sized","d-1|sized",{"docId":"d-1","size":"short"},"f8744524-74f0-4c2a-ac5f-5066daf7e66f:3"]
["document.received","d-1|received",{"docId":"d-1","message":"first draft","pages":3},"f8744524-74f0-4c2a-ac5f-5066daf7e66f:2"]

one key:
{"instanceId":"774b03fa-3ddd-42ac-9f07-08d521f94b48","deploymentId":"dep-32e11444517800922ce9412b","tenant":"default","seq":3,"at":"2027-01-01T03:52:44.601573281Z","eventType":"POINT","nodeId":"Size","payload":{},"correlation":{"docId":"d-1"},"point":"document.sized","key":"d-1|sized","fields":{"docId":"d-1","size":"short"},"attemptId":"63eff893-7587-4790-9f51-05923a0f2d67","attemptBase":0,"attemptAt":"2027-01-01T03:52:44.601491808Z","diagnosticJson":null,"spoolRef":"f8744524-74f0-4c2a-ac5f-5066daf7e66f:3"}

records with the correlation key docId:
10
```

The last query counts every record of the instance, the points and the other audit events.
Loki does not answer in the order of the flow.

A record can arrive at this store twice: drop repeats by `spoolRef`. What a reader may rely on in
each store is in the guide
[Recording audit points](https://sutra.startr.trade/building/recording-audit-points.html#named-audit-points).
