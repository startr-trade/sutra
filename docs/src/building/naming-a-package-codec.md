# Naming a package codec

A **schema bundle** is a `schemas/<folder>/` whose `codec-manifest.yaml` names a kind that a codec
extension serves (see
[Schema bundles](deployment-packages.md#schema-bundles-when-a-codec-is-a-whole-profile)). The engine
registers the codec it builds for that package alone, as `urn:sutra:codec:<folder>`. From 0.9.2 the manifest may also give the codec a name of its own, so
the channels and flows of a package refer to a name that stays when the folder moves.

This applies to bundle kinds only. The `xsd` and `json-schema` codecs are referenced by their
folder path, `urn:<folder>`, and refuse the two keys. The `sutra` CLI and engine image as released
serve no bundle kind: the kinds come from the distribution you build or install.

## The two keys

```yaml
# schemas/order-list/codec-manifest.yaml
schemaKind: sample-xsd
urn: "urn:acme:codec:order-list"        # the reference to write
aliases: ["urn:sutra:codec:orders"]     # still resolves, with a warning
```

| Rule | |
|---|---|
| Form | `urn` and each alias are `urn:<namespace>:codec:<name>`, lowercase letters, digits and `-`: 2 to 32 in the namespace, up to 64 in the name |
| `urn` | may not start with `urn:sutra:`, which is the engine's own |
| `aliases` | at most 32. An alias may start with `urn:sutra:codec:` and take the name of a built-in codec, for this package only. It may not take the name of a built-in format (`json`, `xml` and the rest) |
| Folder name | `urn:sutra:codec:<folder>` always resolves, without a warning. A bare name, `orders`, means `urn:sutra:codec:orders` |
| Scope | a reference resolves inside the package that declares it, ahead of a built-in codec. Another package may give the same reference a different codec |

The references work wherever a package names a codec: a channel's `codec`, the `codec` of
`<q:send>`, `<q:reply>` and `<q:decode>`, and a data store's `structure.schema`. A data store takes
its columns from the XSD files in the bundle's folder, and also accepts `urn:<folder>`. Everywhere
else `urn:<folder>` does not reach a bundle.

Both `sutra lint` and the deploy judge the package with the bundle's codec: its message types,
attributes and shapes, not those of a built-in of the same name.

Engine 0.9.1 and earlier ignore both keys, so a package that uses its `urn` needs 0.9.2.

## Diagnostics

| Code | Severity | When |
|---|---|---|
| `SUTRA.CONFIG.CODEC_MANIFEST.INVALID` | error | a malformed `urn` or `aliases`, or either key on an `xsd` or `json-schema` codec. `sutra lint` reports it inside `SUTRA.CONFIG.CODEC_MANIFEST.REJECTED` |
| `SUTRA.CONFIG.CODEC.REFERENCE_CONFLICT` | error | two codecs of one package answer to one reference, or an alias names a built-in format |
| `SUTRA.CONFIG.CODEC.RETIRED_FOLDER` | error | an alias `urn:sutra:codec:<x>` takes over `schemas/<x>/`, which still has files and no manifest of its own. Move them into the bundle's folder |
| `SUTRA.CONFIG.CODEC.DEPRECATED_REFERENCE` | warning | a package file uses an alias. `sutra lint` reports it, and the engine logs it at deploy and returns it with the deploy's diagnostics |

While a bundle manifest is at fault, a channel's codec is not also reported "not found": the check
cannot know what the manifest would have named. Fix the fault and run it again.

## Walkthrough

The walkthrough needs a `sutra` and an engine that serve a bundle kind. Step 1 adds a small one to
both, in a checkout of this repository; run every command from its root. [Before you try a
walkthrough](../getting-started/walkthroughs.md) lists the tools. With a distribution that has its
own kind, start at step 2 and use that kind's name and files.

### 1. A sample bundle kind

The kind `sample-xsd` builds one codec from the XSD files in its folder. Append this to
`rust/crates/sutra-cli/src/main.rs` and `rust/crates/sutra-dist/src/main.rs`:

```rust
/// Sample bundle kind: the folder's XSD files make one codec.
fn build_sample_xsd(
    source: &sutra_codec_schema::bundle::BundleSource<'_>,
) -> Result<sutra_codec_schema::bundle::BundleFactory, sutra_codec_schema::bundle::BundleError> {
    let name = source.codec_name().to_string();
    let xsds: Vec<Vec<u8>> = source
        .files()
        .filter(|(path, _)| path.ends_with(".xsd"))
        .map(|(_, content)| content.to_vec())
        .collect();
    Ok(std::sync::Arc::new(move || {
        let refs: Vec<&[u8]> = xsds.iter().map(Vec::as_slice).collect();
        let codec = sutra_codec_schema::StructuralCodec::compile_with_formats(
            &name,
            &refs,
            &["xml", "json", "yaml"],
        )
        .unwrap_or_else(|_| sutra_codec_schema::StructuralCodec::compile(&name, &refs));
        std::sync::Arc::new(codec)
            as std::sync::Arc<dyn sutra_codec_spi::PayloadCodec>
    }))
}

inventory::submit! {
    sutra_codec_schema::bundle::BundleCodecKind {
        kind: "sample-xsd",
        build: build_sample_xsd,
    }
}
```

Add these under `[dependencies]` in both crates' `Cargo.toml` (`sutra-cli` already has
`sutra-codec-spi`), then build the CLI and the image:

```toml
inventory = "0.3.24"
sutra-codec-schema = { path = "../sutra-codec-schema" }
sutra-codec-spi = { path = "../sutra-codec-spi" }
```

```bash
(cd rust && cargo build -p sutra-cli)
export PATH="$PWD/rust/target/debug:$PATH"   # the sutra you just built
make image IMAGE=sutra-sample-codec:dev      # the engine, under a tag of its own
```

### 2. The package

```
pkg/
  package.yaml
  channels.yaml
  bpmn/order-count.bpmn
  templates/answer.hbs
  schemas/order-list/codec-manifest.yaml
  schemas/order-list/order.xsd
```

`package.yaml`:

```yaml
labels:
  "tenant": "default"
  "module": "lists"
  "version": "1.0.0"
engine:
  minContract: 1
```

`schemas/order-list/codec-manifest.yaml`:

```yaml
schemaKind: sample-xsd
urn: "urn:acme:codec:order-list"
aliases: ["urn:sutra:codec:orders"]
```

`schemas/order-list/order.xsd`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema"
           targetNamespace="urn:acme:orders" xmlns="urn:acme:orders" elementFormDefault="qualified">
  <xs:element name="order">
    <xs:complexType>
      <xs:sequence>
        <xs:element name="item" type="xs:string"/>
        <xs:element name="quantity" type="xs:positiveInteger"/>
      </xs:sequence>
    </xs:complexType>
  </xs:element>
</xs:schema>
```

`channels.yaml`:

```yaml
channels:
  - name: order-in
    transport: http
    bind: "POST /channels/orders"
    codec: urn:acme:codec:order-list
    cloudevents-mode: none
    auth: { scheme: apikey, apikey: { value: env:ORDERS_API_KEY, header: X-Api-Key } }
```

`bpmn/order-count.bpmn`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:q="urn:sutra:q:1.0"
                  targetNamespace="urn:sutra:module:lists:1.0.0">
  <bpmn:process id="order-count" isExecutable="true">
    <bpmn:extensionElements><q:audit capture="metadata"/></bpmn:extensionElements>
    <bpmn:startEvent id="Start">
      <bpmn:extensionElements><q:source channel="order-in" messageType="order"/><q:onValidation mode="reject"/></bpmn:extensionElements>
    </bpmn:startEvent>
    <bpmn:serviceTask id="Answer" implementation="answer.hbs">
      <bpmn:extensionElements><q:reply mode="native" contentType="text/plain"/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:endEvent id="End"/>
    <bpmn:sequenceFlow id="F1" sourceRef="Start" targetRef="Answer"/>
    <bpmn:sequenceFlow id="F2" sourceRef="Answer" targetRef="End"/>
  </bpmn:process>
</bpmn:definitions>
```

`templates/answer.hbs`:

```
Order accepted: {{payload.quantity}} x {{payload.item}}
```

### 3. Lint

```console
$ sutra lint pkg
0 error(s), 0 warning(s)
```

### 4. An alias

Change the channel's `codec` to `urn:sutra:codec:orders`:

```console
$ sutra lint pkg
[WARN] SUTRA.CONFIG.CODEC.DEPRECATED_REFERENCE — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): codec reference 'urn:sutra:codec:orders' is deprecated: write 'urn:acme:codec:order-list' (used in channels.yaml)
0 error(s), 1 warning(s)
```

### 5. A reference nobody declares

Change it to `urn:acme:codec:invoice-list`. The template warnings follow from the missing codec:

```console
$ sutra lint pkg
[ERROR] SUTRA.INBOUND.CODEC_NOT_FOUND — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): channel 'order-in' binds codec 'urn:acme:codec:invoice-list', which is neither a bundled codec nor a module schema codec of namespace 'urn:sutra:module:lists:1.0.0'
[WARN] SUTRA.CONFIG.TEMPLATE.FIELD_UNVERIFIABLE — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): process 'order-count' (serviceTask 'Answer' template 'answer.hbs') reads payload.quantity, unverifiable: the codec 'urn:acme:codec:invoice-list' exposes no schema
[WARN] SUTRA.CONFIG.TEMPLATE.FIELD_UNVERIFIABLE — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): process 'order-count' (serviceTask 'Answer' template 'answer.hbs') reads payload.item, unverifiable: the codec 'urn:acme:codec:invoice-list' exposes no schema
1 error(s), 2 warning(s)
```

The folder path is not a reference to a bundle either. With `urn:order-list` the message names the
one to write:

```console
$ sutra lint pkg
[ERROR] SUTRA.INBOUND.CODEC_NOT_FOUND — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): channel 'order-in' binds codec 'urn:order-list', which is neither a bundled codec nor a module schema codec of namespace 'urn:sutra:module:lists:1.0.0' — schemas/order-list is a schema bundle: reference it as 'urn:acme:codec:order-list'
[WARN] SUTRA.CONFIG.TEMPLATE.FIELD_UNVERIFIABLE — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): process 'order-count' (serviceTask 'Answer' template 'answer.hbs') reads payload.quantity, unverifiable: the codec 'urn:order-list' exposes no schema
[WARN] SUTRA.CONFIG.TEMPLATE.FIELD_UNVERIFIABLE — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): process 'order-count' (serviceTask 'Answer' template 'answer.hbs') reads payload.item, unverifiable: the codec 'urn:order-list' exposes no schema
1 error(s), 2 warning(s)
```

A `sutra` without the kind cannot judge the package at all:

```console
$ sutra lint pkg
[ERROR] SUTRA.INBOUND.CODEC_NOT_FOUND — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): channel 'order-in' binds codec 'urn:acme:codec:order-list', which is neither a bundled codec nor a module schema codec of namespace 'urn:sutra:module:lists:1.0.0' — schemas/order-list declares kind 'sample-xsd', which this build does not serve
[WARN] SUTRA.CONFIG.TEMPLATE.FIELD_UNVERIFIABLE — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): process 'order-count' (serviceTask 'Answer' template 'answer.hbs') reads payload.quantity, unverifiable: the codec 'urn:acme:codec:order-list' exposes no schema
[WARN] SUTRA.CONFIG.TEMPLATE.FIELD_UNVERIFIABLE — deployment default/lists/1.0.0 (dep-ffffffffffffffffffffffff): process 'order-count' (serviceTask 'Answer' template 'answer.hbs') reads payload.item, unverifiable: the codec 'urn:acme:codec:order-list' exposes no schema
1 error(s), 2 warning(s)
```

Set the channel back to `urn:acme:codec:order-list`.

### 6. Deploy and send a message

The delivery-window example's
compose file runs an engine and its database. Copy it, give the engine the channel's key, and put
the sealed package in the folder it watches:

```bash
mkdir -p run/deployments
cp examples/delivery-window/deploy/{compose.yaml,engine-db-init.sh} run/
sed -i 's/WINDOW_API_KEY: .*/ORDERS_API_KEY: dev-only-orders-key/' run/compose.yaml
sutra package pkg --out run/deployments
SUTRA_ENGINE_IMAGE=sutra-sample-codec:dev docker compose -p naming-a-codec -f run/compose.yaml up -d --wait
PORT=$(docker compose -p naming-a-codec -f run/compose.yaml port engine 8080 | cut -d: -f2)
until curl -sf "http://127.0.0.1:$PORT/sutra/deployments" | grep -q '"phase":"Active"'; do sleep 1; done
```

Send one order, and one whose quantity the schema refuses:

```bash
send() { curl -s -w " HTTP %{http_code}\n" -X POST "http://127.0.0.1:$PORT/channels/orders" \
  -H 'Content-Type: application/json' -H 'X-Api-Key: dev-only-orders-key' -d "$1"; }
send '{"order":{"item":"pencil","quantity":3}}'
send '{"order":{"item":"pencil","quantity":0}}'
```

```
Order accepted: 3 x pencil
 HTTP 200
{"type":"urn:bpm:diag:SUTRA.INBOUND.VALIDATION_REJECT","title":"SUTRA.INBOUND.VALIDATION_REJECT","status":400,"detail":"Inbound rejected on intake node Start of process order-count: 2 validation issue(s); mode=reject.","code":"SUTRA.INBOUND.VALIDATION_REJECT","attributes":{"issueCount":"2","nodeId":"Start","processId":"order-count"}} HTTP 400
```

The answer carries fields the codec decoded, and the refusal comes from the schema in the bundle's
folder: the channel reached the codec by its `urn`.

A package that still writes the alias deploys and answers the same way. The engine's log then
carries one warning:

```json
{"code":"SUTRA.CONFIG.CODEC.DEPRECATED_REFERENCE","deployment":"/deployments/pkg.sutra","timestamp":"2026-12-28T14:43:50.731+00:00","sequence":12,"level":"WARN","loggerName":"sutra_engine::deploy","message":"codec reference 'urn:sutra:codec:orders' is deprecated: write 'urn:acme:codec:order-list' (used in channels.yaml)","threadName":"tokio-rt-worker","service.name":"sutra-engine"}
```

Remove the stack, the image and the sample kind when done. The last line discards every uncommitted
change under `rust/`:

```bash
docker compose -p naming-a-codec -f run/compose.yaml down -v
docker image rm sutra-sample-codec:dev
rm -r run pkg
git restore rust
```
