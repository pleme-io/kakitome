# kakitome

書留 (*kakitome*, registered mail): mail that is tracked and signed for, so the
sender holds proof of delivery.

kakitome is test tooling that proves delivery. It sends numbered records,
keeps a receipt ledger of what the pipeline acknowledged, and proves
count-in == count-out at every sink, under faults. It never sits in a
production data path.

```mermaid
flowchart LR
  L[kakitome-load<br/>numbered records<br/>dialed rate] -->|NATS / HTTP / stdout| P[pipeline under test]
  L -->|acked keys| LG[(receipt ledger<br/>JSONL, sealed)]
  P --> S1[kakitome-receive]
  P --> S2[JetStream]
  P --> S3[ClickHouse]
  P --> S4[object store]
  P --> S5[Splunk]
  LG --> V{kakitome-verify}
  S1 & S2 & S3 & S4 & S5 --> V
  V -->|ensaio DeliveryLedger JSON| E[ensaio]
  V -->|VENDAVAL_OBSERVATION line| W[vendaval]
```

| Rule | Why |
|---|---|
| Every record carries `producer:incarnation:sequence` | a key is unique per producer restart, so a gap has an address |
| The ledger records an ack only after the pipeline acknowledged it | the acked set is the claim the sinks are judged against |
| The verifier refuses an unsealed ledger | in-flight records would read as lost |
| The verifier refuses to run without a positive control | a checker that cannot show a planted gap proves nothing by reporting zero |

## Binaries

| Binary | Does | Exit |
|---|---|---|
| `kakitome-load --config load.yaml` | sends numbered records, writes and seals the ledger | 0 sealed, 1 failed, 2 config refused |
| `kakitome-receive --config receive.yaml` | records every key it receives; serves `/keys`, `/metrics`, `/health` | 0 on drain |
| `kakitome-verify --config verify.yaml --emit ensaio\|observation\|report` | proves count-in == count-out per sink | 0 printed, 1 loss (`report` only), 2 blind or refused |
| `kakitome-verify --config verify.yaml --standby` | waits for every ledger seal, then holds the pod for `--standby-for-s` | 0 |

## Record and ledger

A record body (the default HTTP template, the NATS payload and the stdout line):

```json
{"producer":1,"incarnation":0,"sequence":42,"msg_id":"1:0:42","sent_at":"2026-01-01T00:00:00Z","pad":"xxxx"}
```

On NATS the `Nats-Msg-Id` header is the message id, so a retried publish is
deduplicated by the stream inside its window. The same value goes out as the
`Event-Id` header (`output.nats.event_id_header`, `null` for none): the
permanent event id a sink can deduplicate on with no window. One ledger line per record and HTTP sink:

```json
{"producer":1,"incarnation":0,"sequence":42,"outcome":"acked","published_at":"…","acked_at":"…","stream_seq":9001,"event_time_ns":1767225600000000000,"sink":"collector"}
```

`outcome` is `acked`, `unacked` (with `error`) or `planted` (never sent on
purpose). `event_time_ns` is the record's event time: the send time, or the
backfill clock. `sink` names the HTTP sink when the output names one.
`<ledger>.sealed` holds the counts when the run ends.

With a `shape`, a record also carries its variant's fields, and its length is
the variant's `length` within `length_jitter`.

Key extraction is the same everywhere: an object with numeric
`producer`/`incarnation`/`sequence`, or an `event_id` or `msg_id` string, found at any depth,
also inside a string that holds JSON (a log line or a `_raw` field).

## Configuration

Each binary reads one YAML file. Unknown fields are refused, a partial file
folds onto the defaults, and secrets are file paths, never values. Worked
files: [`examples/`](examples/).

<details><summary>load</summary>

| Field | Default | Meaning |
|---|---|---|
| `producer` | `0` | producer id |
| `incarnation` | `clock` | `clock` = start time in ns, new on every start whatever the ledger, declared `Event-Id-Source: process` (the only source a sink keyed on the event id accepts); `next` = one above the ledger's highest for this producer (a new ledger file starts again at 0 and reuses ids); declared `ledger`; `{fixed: N}`, declared `fixed`, refuses an N the ledger already holds |
| `start_sequence` | `0` | first sequence |
| `rate_per_s`, `burst` | `100`, `10` | leaky bucket: steady rate, catch-up allowance |
| `stop` | `{count: 1000}` | or `{duration_s: N}`; SIGTERM drains and seals |
| `payload_bytes` | `256` | record size, padded; a `shape` variant's `length` replaces it |
| `max_in_flight` | `64` | concurrent unacknowledged sends |
| `ledger` | `ledger.jsonl` | the receipt ledger |
| `planted_gap` | none | `{first, last}`: sequences recorded `planted` and never sent |
| `output` | `stdout` | `stdout`, `{nats: {url, subject, ack_timeout_ms, max_attempts, creds_file, event_id_header}}`, `{http: {…}}` or `{http_sinks: [{name, …}]}` |
| `linger_s` | `0` | stay alive after sealing |
| `shape` | none | a measured workload: a weighted mix of record variants and a rate curve |
| `backfill` | none | event times from a past range instead of now |

| `http` field | Default | Meaning |
|---|---|---|
| `url` | required | `POST` target |
| `name` | none | the ledger's `sink`; required and unique in `http_sinks` |
| `body_template` | the record JSON | one record's body |
| `headers`, `secret_headers` | none | header values, or files that hold them |
| `timeout_ms`, `max_attempts` | `5000`, `3` | a retry resends the same records |
| `batch` | none | `{records, format, linger_ms}`: up to `records` per request, `ndjson` (default) or `json_array`, sent when full or `linger_ms` (default `200`) after its first record |

`http_sinks` sends every record to every sink and writes one ledger line per
record and sink. A batch is acked only when its request returns 2xx; then
each of its records gets an `acked` line. Records go out in the largest batch
any sink asks for.

| `shape` field | Default | Meaning |
|---|---|---|
| `seed` | `1` | seeds the mix, the jitter and the rate curve |
| `variants` | required | `[{weight, length, fields}]`: picked by `weight`; `fields` are string values added to the record |
| `length_jitter` | `0` | +/- bytes around a variant's `length`, padded with `pad` |
| `rate_quantiles` | none | `[{q, value}]`: once per second the rate is `rate_per_s` times a value drawn from this curve over its median (q 0.5) |

| `backfill` field | Meaning |
|---|---|
| `from_unix_s`, `until_unix_s` | the event-time range; the run ends at `until_unix_s` |
| `density_per_s` | records per second of event time |
| `wall_rate_per_s` | records per second sent; replaces `rate_per_s` |

With `backfill`, `stop` does not apply and the rate curve is not used.

A `body_template` takes `{{producer}}`, `{{incarnation}}`, `{{sequence}}`,
`{{msg_id}}`, `{{sent_at}}`, `{{pad}}`, `{{event_time_rfc3339_nanos}}`,
`{{event_time_unix_nanos}}` and `{{field.NAME}}` for a shape field. It is
refused at load unless it renders to JSON that carries the record key, for
every shape variant, and every `{{field.NAME}}` is a field of every variant.
</details>

<details><summary>receive</summary>

| Field | Default | Meaning |
|---|---|---|
| `http.listen` | `0.0.0.0:8080` | `POST` any path: one object, an array, NDJSON, gzip |
| `tcp.listen` | off | newline-framed lines (syslog over TCP) |
| `output` | `received.jsonl` | one key and its `received_at_ns` per line; a request is answered after its keys are written |
</details>

<details><summary>verify</summary>

| Field | Default | Meaning |
|---|---|---|
| `ledgers` | `[ledger.jsonl]` | one or more ledgers |
| `require_sealed` | `true` | refuse an unsealed, changed or torn ledger |
| `positive_control` | required | `producer/incarnation/first-last`: a delivered range the checker must report missing when it is removed |
| `max_duplicates` | `0` | the `report` exit-code bound |
| `timeout_ms` | `30000` | per sink request |
| `sinks` | required | `{name, source, load_sink, upstream}` list; `load_sink` judges the sink against the records that load HTTP sink acked (default: acked by any); `upstream` names the sink this one reads from (the stream), and the report adds `absorbed: {upstream_duplicates, stored_duplicates, absorbed}` |
| `window` | none | `{from_unix_s, until_unix_s}`: judge only records with an event time in the range; without `until_unix_s`, up to the newest record the sink holds, so a reader still behind is not loss |

With a receiver source, the `report` gives each sink `minutes`: per minute of
receive time, the records received and the mean and max lag (receive time
minus event time, seconds). A `window` needs a ledger with event times.

| Source | Reads |
|---|---|
| `receiver_file: {path}` | a receiver's output file |
| `receiver_http: {url}` | a receiver's `/keys` |
| `clickhouse: {url, query, user, password_file}` | `query` + `FORMAT JSONEachRow`, `readonly=1`; alias the key columns |
| `object_store: {url, options, format}` | every object under the prefix (`s3://`, `gs://`, `az://`, `file://`); NDJSON, gzip by name, magic or `format` |
| `jetstream: {url, stream, first_seq, last_seq, creds_file}` | the stream by sequence range; key from `Nats-Msg-Id` |

Every sink reports `distinct` (distinct event ids) and `duplicates` (copies
stored beyond the first). A table deduplicated by event id at merge time
(`ReplacingMergeTree ORDER BY event_id`) is read exactly with `FINAL`; read it
twice, with and without `FINAL`, to see copies stored before a merge.
| `splunk: {url, search, token_file, earliest, latest, export_path, auth_scheme, ca_file}` | the export endpoint; **final rows only**, preview rows are ignored |
</details>

## How ensaio and vendaval consume it

`--emit ensaio` prints the JSON ensaio's `DeliveryLedger` assertion reads:

```json
{"acked":[{"producer":1,"incarnation":0,"sequence":0,"streamSeq":1}],"sinks":{"receiver":[{"producer":1,"incarnation":0,"sequence":0}]}}
```

Planted keys are listed in `acked` and absent from every sink, so ensaio's
`:planted-gap` (`1/0/100-109` for a load `planted_gap` of 100..109) must be
reported missing by each sink.

```lisp
(:id "delivered" :kind DeliveryLedger :target "sinks" :target-namespace "lab"
 :selector "app.kubernetes.io/component=load" :container "verify"
 :command ("kakitome-verify" "--config" "/etc/kakitome/verify.yaml")
 :planted-gap "1/0/100-109")
```

`--emit observation` prints one `VENDAVAL_OBSERVATION {json}` line with the
`sinks` field (`missing`, `duplicates` per sink) for a vendaval process storm.

## Build

```bash
nix build .#kakitome-load .#kakitome-receive .#kakitome-verify
nix build .#checks.aarch64-darwin.tests
nix build .#packages.x86_64-linux.kakitome-verify-dockerImage-amd64
```

The Helm chart is `kakitome` in [pleme-io/helmworks](https://github.com/pleme-io/helmworks).

## License

MIT.
