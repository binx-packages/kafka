# kafka

A Kafka client for [BinX](https://github.com/binx-lang/compiler), written in BinX. It works with Apache Kafka 2.8 and newer, Redpanda, Amazon MSK, Confluent Cloud, Aiven and any other broker that speaks Kafka's protocol.

```sh
binx add github.com/binx-packages/kafka
```

```
import kafka

fn main() -> ! {
  let client = kafka.connect(kafka.brokers(["127.0.0.1:9092"]))?

  let done = client.produce(kafka.record("deliveries", "montreal-1", "{\"to\": \"Quebec\"}"))?
  print("written to {done.topic}/{done.partition} at {done.offset}")

  let dispatch = kafka.join_group(client, "dispatch", ["deliveries"])?
  for r in dispatch.poll()? {
    print("{r.key_text()}: {r.text()}")
  }

  dispatch.close()
  client.close()
}
```

What it does, in short:

- **Producing**: idempotent by default (no duplicates, order kept through retries), batches per partition, linger, the sticky, hash (murmur2, as Java's) and round-robin partitioners, **gzip, snappy, lz4 and zstd**, headers, acks all/1/0, a delivery time limit.
- **Consuming**: whole topics or chosen partitions from chosen offsets, seek, pause and resume, read-committed, out-of-range offsets reset by themselves.
- **Consumer groups**: the **cooperative-sticky** (KIP-429), sticky, range and roundrobin balancers, static members (KIP-345), racks, auto commit or commits by hand; a rebalance waits for the next `poll`, so records being handled are never taken away mid-way.
- **Admin**: topics (create, delete, list, partitions, settings), offsets (start, end, by time, delete records), broker settings, groups (list, describe, lag, delete).
- **TLS** with certificates always checked, client certificates (mTLS), **SASL PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and OAUTHBEARER**.
- **Failures with a kind** (`NotFound` for a missing topic, `Forbidden` for an ACL refusal, `Unavailable` for what passes), each with Kafka's code and its name.
- Every setting from **`.env`** (`kafka.from_env()`).
- Tested against **Redpanda and Apache Kafka 4.1**, with every line of the package run by the tests.

The example that uses most of it: [examples/deliveries.bx](examples/deliveries.bx).

## Contents

- [Connecting](#connecting)
- [Settings](#settings)
- [From the environment](#from-the-environment)
- [Producing](#producing)
- [Records](#records)
- [Consuming](#consuming)
- [Consumer groups](#consumer-groups)
- [Admin](#admin)
- [Failures](#failures)
- [Compared with franz-go and rdkafka](#compared-with-franz-go-and-rdkafka)
- [Benchmarks](#benchmarks)
- [Compatibility](#compatibility)
- [Security](#security)
- [Tests](#tests)
- [License](#license)

## Connecting

```
let client = kafka.connect(kafka.brokers(["kafka-1.montreal.local:9092", "kafka-2.montreal.local:9092"]))?
```

The brokers given are where the client starts: it learns the others (and every topic's leaders) from them. `connect` fails if none of them can be reached.

A client is a process that keeps one connection per broker and per kind of work (producing, fetching, everything else, and one per group member), so a long fetch never holds up a produce. Requests on a connection don't wait for the answer before them: up to `max_in_flight` (5) are on their way at once, and a reader process hands each answer to its caller. A `Client` value only holds channels to that process: copy it to as many processes as you like; they share its connections and batches.

`client.close()` writes what's still waiting, then closes everything. Calls after it fail with `Unavailable` ("the client is closed").

TLS and logins:

```
// TLS, trusting this computer's authorities (MSK, Confluent Cloud...)
let s = kafka.brokers(["b-1.depot.kafka.ca-central-1.amazonaws.com:9096"])
  .with_tls()
  .with_login(kafka.scram_sha512("depot-laval", password))

// TLS with your own authority, and a client certificate (mTLS)
let s = kafka.brokers(["kafka.quebec.local:9093"])
  .trusting("certs/ca.pem")
  .with_cert("certs/client.pem", "certs/client.key")

// The other logins
kafka.plain("depot-laval", password)
kafka.scram_sha256("depot-laval", password)
kafka.oauth_bearer(token)
```

## Settings

`kafka.brokers([...])` gives the defaults (franz-go's and the Java client's); each method below returns a copy with one thing changed.

| Method | What it does | Default |
|---|---|---|
| `client_id(name)` | The name the brokers see (their logs and quotas). | `binx` |
| `with_tls()` | TLS, trusting this computer's authorities. | off |
| `trusting(ca_file)` | TLS, trusting the authorities in a PEM file. | |
| `with_cert(cert_file, key_file)` | A client certificate and its key (PEM), for mTLS. | |
| `with_login(sasl)` | `kafka.plain`, `kafka.scram_sha256`, `kafka.scram_sha512` or `kafka.oauth_bearer`. | none |
| `dial_timeout(ms)` | The longest wait to connect, TLS and login included. | 10000 |
| `request_timeout(ms)` | The longest wait for an answer. | 30000 |
| `max_in_flight(n)` | How many requests may be on their way on one connection (Produce: to one broker) before the next waits for an answer, as franz-go's. | 5 |
| `metadata_max_age(ms)` | How long topics and leaders are trusted before they're asked again. | 300000 |
| `allow_auto_topic_creation()` | Asking for a topic that doesn't exist creates it (if the brokers allow it). | off |
| `retry_unknown_topics(times)` | How many times a topic the brokers don't know yet (just created) is asked for again before it's `NotFound`. | 4 |
| `retry(times, backoff_ms, max_backoff_ms)` | Retries of a request that failed for a reason that passes (a leader moving), the wait doubling between them. | 20, 100, 1000 |
| `required_acks(n)` | -1: every in-sync replica; 1: the leader; 0: nobody answers. Anything but -1 turns idempotence off. | -1 |
| `without_idempotence()` | Idempotent writes off: a retried batch can then be written twice. | on |
| `linger_ms(ms)` | How long a batch waits for more records (franz-go's default). 0 sends at once (records still gather while a request is on its way). `produce_all` and `flush` don't wait for it. | 10 |
| `batch_max_bytes(n)` | The largest batch (Kafka's `max.message.bytes`). | 1000012 |
| `max_buffered_records(n)` | How many records may wait before `produce` waits too. | 50000 |
| `compress(codec, level)` | `none`, `gzip`, `snappy`, `lz4`, `zstd`, with a level (0: the codec's default). | `none` |
| `delivery_timeout(ms)` | How long a record may take to be written, retries included. 0: no limit. | 120000 |
| `partition_by(how)` | `sticky`, `hash` or `round-robin` (see [Producing](#producing)). | `sticky` |
| `sticky_after_bytes(n)` | Sticky: how many bytes go to one partition before records move to another (franz-go's UniformBytes partitioner). A `produce_all`'s records are all there already, so they stay for 128 KB unless you set this. | 65536 |
| `send_early_after_bytes(n)` | `produce_all`: how many bytes of a partition are worth sending while the rest of the records are still being packed. | 131072 |
| `fetch(max_wait_ms, min_bytes, max_bytes, partition_bytes)` | How long a fetch waits for `min_bytes`, and the most it brings back, in all and per partition. | 5000, 1, 50000000, 1000000 |
| `only_committed()` | Only records of committed transactions (read-committed). | off |
| `reset_offset(where)` | Where a partition without a committed offset starts: `start` or `end`. | `start` |
| `group_timeouts(session_ms, rebalance_ms, heartbeat_ms)` | A group member's session, the longest rebalance, the time between heartbeats. | 45000, 60000, 3000 |
| `balance_with(names)` | The balancers, preferred first: `cooperative-sticky`, `sticky`, `range`, `roundrobin`. | `cooperative-sticky` |
| `without_auto_commit()` | Offsets are committed only by `commit`. | auto |
| `auto_commit_every(ms)` | How often auto commit runs. | 5000 |
| `instance_id(id)` | A static member (KIP-345): a restart within the session keeps its partitions without a rebalance. | none |
| `in_rack(rack)` | The client's rack, given to the brokers and the balancers. | none |

A number out of range (0 or less where that makes no sense) falls back to the default.

## From the environment

```
let client = kafka.connect(kafka.from_env()?)?
```

| Variable | |
|---|---|
| `KAFKA_BROKERS` | `host:port,host:port` (required) |
| `KAFKA_CLIENT_ID` | the client's name |
| `KAFKA_TLS` | `true` for TLS with this computer's authorities |
| `KAFKA_CA_FILE` | TLS, trusting these authorities |
| `KAFKA_CERT_FILE`, `KAFKA_KEY_FILE` | a client certificate and its key (both or neither) |
| `KAFKA_SASL_MECHANISM` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER` |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | for PLAIN and SCRAM |
| `KAFKA_TOKEN` | for OAUTHBEARER |
| `KAFKA_COMPRESSION` | `none`, `gzip`, `snappy`, `lz4`, `zstd` |
| `KAFKA_ACKS` | `all` (default), `1` or `0` |
| `KAFKA_LINGER_MS` | milliseconds |

```sh
# .env
KAFKA_BROKERS=b-1.depot.kafka.ca-central-1.amazonaws.com:9096,b-2.depot.kafka.ca-central-1.amazonaws.com:9096
KAFKA_TLS=true
KAFKA_SASL_MECHANISM=SCRAM-SHA-512
KAFKA_USERNAME=depot-laval
KAFKA_PASSWORD=...
KAFKA_COMPRESSION=zstd
```

`from_env` fails with `Invalid` naming every variable that's missing or wrong at once. The settings it gives can still be changed: `kafka.from_env()?.client_id("depot-montreal")`.

## Producing

```
// One record, waiting until the brokers have it
let done = client.produce(kafka.record("deliveries", "montreal-1", "colis 1"))?
print("{done.topic}/{done.partition} at {done.offset}, {done.timestamp}")

// Many, waiting for all: one result each, in order; much faster
let results = client.produce_all(records)
for r in results {
  let done = r?
}

// Without waiting: results come on a channel, flush waits for all of them
let results: Channel[kafka.Produced!] = channel(1000)
for r in records {
  client.send(r, results)
}
client.flush()
```

Records produced at the same time, from any number of processes, share batches. Where a record goes:

- `to_partition(n)` chooses.
- With a key, the murmur2 hash of the key, as the Java client: the same key always lands in the same partition, whichever client wrote it.
- Without a key (`sticky`, the default): records go to one partition for 64 KB (`sticky_after_bytes`), or until its batch is full, then to another, as franz-go's UniformBytes partitioner: partitions fill evenly, and a batch rarely spills a record into a request of its own.
- `partition_by("round-robin")`: one partition after the other, keys ignored. `partition_by("hash")`: as sticky.

`Produced` holds `topic`, `partition`, `offset` and `timestamp` (the broker's, for topics with log-append time). With acks 0 the offset is -1: nobody answers.

Idempotence (the default) means a batch retried after a lost answer is never written twice, and records keep their order through retries: one batch per partition is on its way at a time, while up to `max_in_flight` requests (for other partitions) go to the same broker. The producer id is asked for while the first records gather. A batch that can't be written (an ACL refusal, a record too large) fails its records only; the next batch starts a new producer id.

Compression (`compress("zstd", 0)`) is per batch. The codecs come from the [gzip](https://github.com/binx-lang/compiler) standard library and the [snappy](https://github.com/binx-packages/snappy), [lz4](https://github.com/binx-packages/lz4) and [zstd](https://github.com/binx-packages/zstd) packages; every one is read back by Kafka's own tools (the tests check this with `rpk`). Reading decompresses whatever comes, the old message formats v0 and v1 included.

## Records

```
let r = kafka.record("deliveries", "montreal-1", "{\"to\": \"Quebec\"}")
  .with_header("depot", "montreal-est")
  .to_partition(2)
  .at(1_797_000_000_000)                  // Unix milliseconds; 0: when it's produced

let raw = kafka.record_bytes("deliveries", none, payload)   // a null key, any bytes

r.text()            // the value as text ("" when null or not UTF-8)
r.key_text()
r.header("depot")   // Bytes?, the first with that name
```

A `Record` has `topic`, `key` and `value` (`Bytes?`: null is not empty), `headers`, `partition`, `timestamp`, and once read, `offset` and `epoch`.

## Consuming

Without a group, the program chooses:

```
// Every partition of these topics, from the start (or the end: reset_offset("end"))
let c = kafka.consume_topics(client, ["deliveries"])?

// Chosen partitions, from chosen offsets: kafka.START, kafka.END or an offset
let c = kafka.consume_partitions(client, [
  kafka.Start("deliveries", 0, kafka.START),
  kafka.Start("deliveries", 1, 1500),
])?

while true {
  for r in c.poll()? {
    print("{r.partition}/{r.offset}: {r.text()}")
  }
}
```

`poll` gives what arrived, after waiting up to the fetch's `max_wait_ms` for something; positions move past what it gives. Every partition's leader is fetched from at once.

| Method | |
|---|---|
| `poll()` | The next records. They are made in the process that calls `poll`, from the batches as fetched (their CRCs already checked), so they are never copied between processes; a batch whose records can't be read fails the poll and is fetched again. |
| `seek(topic, partition, offset)` | Reads a partition from there (`kafka.START`, `kafka.END` or an offset). |
| `pause(topics)`, `resume(topics)` | Stops fetching these topics, keeping their positions; and starts again. |
| `assigned()` | The partitions it reads, with their next offsets (`Position`). |
| `close()` | Ends it (in a group: commits, with auto commit, then leaves). |

An offset that no longer exists (deleted by retention) starts again from the start or the end, as `reset_offset` says.

## Consumer groups

```
let s = kafka.brokers(seeds).balance_with(["cooperative-sticky"]).instance_id("depot-laval-1")
let client = kafka.connect(s)?
let dispatch = kafka.join_group(client, "dispatch", ["deliveries"])?

while true {
  let records = dispatch.poll()?
  handle(records)
  dispatch.commit()?          // or leave it to auto commit
}
```

Every member of a group shares the topics' partitions; when one joins or leaves, they're shared again. With `cooperative-sticky` (the default) a member keeps what it had and gives up only what moves, so it never stops reading the rest. Heartbeats go on between polls; a rebalance waits for the next `poll`, so the records a program is handling are never taken away mid-way (franz-go's `BlockRebalanceOnPoll`).

| Method | |
|---|---|
| `commit()` | Commits the positions of every record `poll` gave. |
| `commit_records(records)` | Commits these records as done (the highest of each partition counts). |
| `commit_positions(positions)` | Commits exact offsets: the next to read. |

With auto commit (the default), positions are committed every `auto_commit_every` ms, between polls, and at `close`; a member that leaves hands on exactly where it stopped.

`kafka.fetch_committed(client, group, [])` gives a group's committed offsets, by `"topic/partition"`.

## Admin

```
// Topics
kafka.create_topic(client, kafka.topic("deliveries", 6, 3).with_config("retention.ms", "604800000"))?
let results = kafka.create_topics(client, [kafka.topic("returns", 3, 3)], 30_000, false)?   // validate_only: true checks only
kafka.delete_topics(client, ["returns"], 30_000)?
kafka.create_partitions(client, "deliveries", 12)?
let topics = kafka.list_topics(client, false)?         // true: the internal ones too

// Settings
let configs = kafka.topic_configs(client, "deliveries", ["retention.ms"])?    // [] for all
kafka.alter_topic_configs(client, "deliveries", {"retention.ms": "259200000"}, ["segment.ms"])?   // set, and back to the default
let broker = kafka.broker_configs(client, 1, [])?

// Offsets
let starts = kafka.start_offsets(client, ["deliveries"])?
let ends = kafka.end_offsets(client, ["deliveries"])?
let since = kafka.offsets_after(client, ["deliveries"], unix_ms)?   // -1 when every record is older
kafka.delete_records(client, "deliveries", {0: 1500})?             // records before offset 1500 go

// Groups
let groups = kafka.list_groups(client)?
let d = kafka.describe_group(client, "dispatch")?     // state, protocol, members and what they read
let lag = kafka.group_lag(client, "dispatch")?        // committed, end and lag per partition
kafka.delete_groups(client, ["dispatch-old"])?

// The cluster
let m = client.metadata([], true)?                    // brokers, controller, topics and leaders
let versions = kafka.api_versions(client, 1)?         // what a broker speaks
```

`create_topics` and `delete_topics` give one `TopicResult` per topic (`ok()`, `check()` for its failure); `create_topic` fails at once. A topic that exists is `Conflict`.

## Failures

Every failure has a kind, and one from the brokers keeps Kafka's code and name: `e.fields["code"]` (`"3"`) and `e.fields["name"]` (`"UNKNOWN_TOPIC_OR_PARTITION"`).

| Kind | When |
|---|---|
| `Unavailable` | A broker can't be reached, didn't answer in time, or answered with a code worth trying again (a leader moving, a coordinator loading): `e.fields["retry"]` is `"yes"`. Retries already happened before you see it. |
| `NotFound` | A topic, partition, group or setting that doesn't exist. |
| `Conflict` | A topic that exists, a group that isn't empty. |
| `Forbidden` | An ACL refused it (topic, group, cluster, transactional id). |
| `Unauthorized` | A wrong login: a password, a token (with the broker's reason), a mechanism the broker doesn't offer, a broker that couldn't prove it knows the SCRAM password. |
| `Invalid` | A request the broker refused: a bad setting, a record too large, a partition that doesn't exist, a wrong group generation. |
| `Failed` | Anything else, and answers that can't be read. |

```
match client.produce(r) {
  ok(done) -> print("at {done.offset}")
  err(e) -> match e.kind {
    Unavailable -> keep_for_later(r)
    _ -> print("{e.message} ({e.fields["name"] ?? ""})")
  }
}
```

`kafka.code_name(code)` and `kafka.retriable(code)` give a code's name and whether it's worth trying again.

## Compared with franz-go and rdkafka

| | kafka (BinX) | franz-go | rdkafka (librdkafka, rust-rdkafka) |
|---|---|---|---|
| Kafka 2.8+, Redpanda, MSK, Confluent Cloud | ✅ | ✅ (0.8+) | ✅ (0.8+) |
| Idempotent producer, on by default | ✅ | ✅ | ✅ |
| Sticky, murmur2 hash (as Java), round-robin partitioners | ✅ | ✅ | ✅ |
| Linger, batch size, buffered-record limit, delivery timeout | ✅ | ✅ | ✅ |
| gzip, snappy, lz4, zstd | ✅ | ✅ | ✅ |
| Old message formats v0/v1 read | ✅ | ✅ | ✅ |
| Headers | ✅ | ✅ | ✅ |
| Seek, pause/resume, read-committed | ✅ | ✅ | ✅ |
| Groups: cooperative-sticky, sticky, range, roundrobin | ✅ | ✅ | ✅ |
| Static members (KIP-345) | ✅ | ✅ | ✅ |
| Rebalances wait for the next poll | ✅ | ✅ (an option) | ✅ (callbacks) |
| Admin: topics, partitions, configs, offsets, delete records, groups, lag | ✅ | ✅ (kadm) | ✅ |
| TLS, mTLS | ✅ | ✅ | ✅ |
| SASL PLAIN, SCRAM-SHA-256/512, OAUTHBEARER (a token you give) | ✅ | ✅ | ✅ |
| Everything from `.env` | ✅ | ❌ | ✅ (properties) |
| Failures with a kind and Kafka's code name | ✅ | ✅ (kerr) | ✅ |
| Transactions (producer API, exactly-once) | planned (read-committed works) | ✅ | ✅ |
| The new consumer group protocol (KIP-848) | planned | ✅ | ✅ |
| Fetch sessions (KIP-227) | planned (full fetches) | ✅ | ✅ |
| Following a preferred read replica (KIP-392) | planned (the rack is sent) | ✅ | ✅ |
| SASL GSSAPI (Kerberos), AWS_MSK_IAM | planned | ✅ (MSK IAM, Kerberos) | ✅ |
| ACL admin, quotas, reassignments | planned | ✅ | ✅ |
| Metrics and tracing hooks | planned | ✅ | ✅ (statistics) |

## Benchmarks

`binx bench` ([kafka_bench.bx](kafka_bench.bx)) against the Redpanda of `test.sh` on the same Apple Silicon Mac, compared with franz-go v1.22.4 doing the same work ([testdata/bench](testdata/bench): `go run . produce [tuned]`, `go run . consume [tuned]`). Each call connects, moves 20,000 records of 100 bytes (2 MB) and closes. Milliseconds per call, lower is better; the broker's own time is in every number, and runs vary by ±20% from one to the next.

| 20,000 records | BinX default | BinX tuned | franz-go default | franz-go tuned |
|---|---|---|---|---|
| produce (acks all, idempotent) | **14.3** | **15.1** | 20.1 | 16.2 |
| consume (3 partitions, from the start) | **7.5** | **7.5** | 9.1 | 8.8 |

Medians of 5 interleaved runs (December 2026). BinX's default and tuned runs differ by less than they vary: `produce_all` never lingers, so the tuned settings change little.

- **Default**: `binx bench`, and both clients with their default settings.
- **Tuned**: BinX built with `--unchecked` (no overflow or bounds checks: `binx bench --unchecked`). The produce settings are `linger_ms(5)` and `max_buffered_records(40000)` (franz-go: `ProducerLinger(5ms)`, `MaxBufferedRecords(40000)`); the consume setting is a 10 MB `partition_bytes` (franz-go: `FetchMaxPartitionBytes(10MB)`).

Where producing's time goes: about 1 ms to connect, 3.5 ms to pack the 20,000 records, and the rest is the broker's. `produce_all` doesn't wait for the packing: a partition's first 128 KB (`send_early_after_bytes`) are on their way while the rest is packed, and the connection and the producer id are asked for while the list is handed over. The checksum (CRC32C) uses the processor's own instructions.

## Compatibility

- **Apache Kafka 2.8 and newer**: every request is written in its "flexible" versions, which Kafka 2.8 brought. Tested against Apache Kafka 4.1 (KRaft).
- **Redpanda**: tested against v26.1 (plain, TLS, mTLS, SASL).
- **Amazon MSK** (TLS + SCRAM-SHA-512, or mTLS), **Confluent Cloud** (TLS + PLAIN), **Aiven**, **Azure Event Hubs** (TLS + PLAIN): they speak the same protocol through the same TLS and SASL, which the tests cover on Redpanda; they aren't tested themselves. MSK's IAM login isn't there yet.
- Brokers older than ApiVersions v3 get the v0 question, as the protocol asks; brokers older than 2.8 are refused with a clear message.

## Security

- TLS certificates are always checked: against this computer's authorities, or the ones you give. There's no setting to skip the check.
- SCRAM (RFC 5802 and 7677): the password never travels, and the broker must prove it knows it too; a broker that can't is refused (`Unauthorized`).
- PLAIN sends the password as is: only over TLS.
- The login in `Settings` is `#[Sensitive]`: it never shows in logs or printed values.
- A security problem goes to GitHub's private [Report a vulnerability](https://github.com/binx-packages/kafka/security/advisories/new) form, never a public issue.

## Tests

```sh
./test.sh                                  # Redpanda in Docker, every test, coverage must be 100%
KAFKA_IMAGE=apache/kafka:4.1.1 ./test.sh   # Apache Kafka (KRaft) as the plain broker
./test.sh --up                             # starts the brokers and leaves them running:
binx test group_test.bx                    #   then run one file
binx bench                                 #   or the benchmarks
./test.sh --down                           # and removes them
```

`test.sh` starts two brokers on 127.0.0.1: a plain one on 21092 (Redpanda, or Apache Kafka) and a Redpanda with TLS (21093), SASL over TLS (21094: SCRAM-SHA-256, SCRAM-SHA-512, PLAIN) and mTLS (21095), with test users and the tests' own certificates ([testdata/make-certs.sh](testdata/make-certs.sh)). It runs `binx test --coverage --min 100`, then the example. Every line of `kafka.bx` and `wire.bx` runs, on both brokers.

Pretend brokers in [pretend_test.bx](pretend_test.bx) (ports 21100 to 21199) play what a real one won't: old protocol versions, answers to another request, answers cut short or too big, connections dropped mid-answer, brokers that never answer, a SCRAM server that can't prove the password, OAUTHBEARER, leaders that move, coordinators that load, groups that keep rebalancing, every error code a fetch, a join or a commit can give. Each must end in a clear answer or a clear failure.

## License

[Apache License, Version 2.0](LICENSE).
