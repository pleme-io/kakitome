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
deduplicated by the stream. One ledger line per record:

```json
{"producer":1,"incarnation":0,"sequence":42,"outcome":"acked","published_at":"…","acked_at":"…","stream_seq":9001}
```

`outcome` is `acked`, `unacked` (with `error`) or `planted` (never sent on
purpose). `<ledger>.sealed` holds the counts when the run ends.

Key extraction is the same everywhere: an object with numeric
`producer`/`incarnation`/`sequence`, or a `msg_id` string, found at any depth,
also inside a string that holds JSON (a log line or a `_raw` field).

## Configuration

Each binary reads one YAML file. Unknown fields are refused, a partial file
folds onto the defaults, and secrets are file paths, never values. Worked
files: [`examples/`](examples/).

<details><summary>load</summary>

| Field | Default | Meaning |
|---|---|---|
| `producer` | `0` | producer id |
| `incarnation` | `next` | `next` = one above the ledger's highest for this producer; `{fixed: N}` refuses an N the ledger already holds |
| `start_sequence` | `0` | first sequence |
| `rate_per_s`, `burst` | `100`, `10` | leaky bucket: steady rate, catch-up allowance |
| `stop` | `{count: 1000}` | or `{duration_s: N}`; SIGTERM drains and seals |
| `payload_bytes` | `256` | record size, padded |
| `max_in_flight` | `64` | concurrent unacknowledged sends |
| `ledger` | `ledger.jsonl` | the receipt ledger |
| `planted_gap` | none | `{first, last}`: sequences recorded `planted` and never sent |
| `output` | `stdout` | `stdout`, `{nats: {url, subject, ack_timeout_ms, max_attempts, creds_file}}` or `{http: {url, body_template, headers, secret_headers, timeout_ms, max_attempts}}` |
| `linger_s` | `0` | stay alive after sealing |

A `body_template` takes `{{producer}}`, `{{incarnation}}`, `{{sequence}}`,
`{{msg_id}}`, `{{sent_at}}` and `{{pad}}`, and is refused at load unless it
renders to JSON that carries the record key.
</details>

<details><summary>receive</summary>

| Field | Default | Meaning |
|---|---|---|
| `http.listen` | `0.0.0.0:8080` | `POST` any path: one object, an array, NDJSON, gzip |
| `tcp.listen` | off | newline-framed lines (syslog over TCP) |
| `output` | `received.jsonl` | one key per line; a request is answered after its keys are written |
</details>

<details><summary>verify</summary>

| Field | Default | Meaning |
|---|---|---|
| `ledgers` | `[ledger.jsonl]` | one or more ledgers |
| `require_sealed` | `true` | refuse an unsealed, changed or torn ledger |
| `positive_control` | required | `producer/incarnation/first-last`: a delivered range the checker must report missing when it is removed |
| `max_duplicates` | `0` | the `report` exit-code bound |
| `timeout_ms` | `30000` | per sink request |
| `sinks` | required | `{name, source}` list |

| Source | Reads |
|---|---|
| `receiver_file: {path}` | a receiver's output file |
| `receiver_http: {url}` | a receiver's `/keys` |
| `clickhouse: {url, query, user, password_file}` | `query` + `FORMAT JSONEachRow`, `readonly=1`; alias the key columns |
| `object_store: {url, options, format}` | every object under the prefix (`s3://`, `gs://`, `az://`, `file://`); NDJSON, gzip by name, magic or `format` |
| `jetstream: {url, stream, first_seq, last_seq, creds_file}` | the stream by sequence range; key from `Nats-Msg-Id` |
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
