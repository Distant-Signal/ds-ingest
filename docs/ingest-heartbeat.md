# The heartbeat log line

Most ingest services log little when they are healthy, so a quiet log could
mean a quiet feed or a stalled process. Each of the six (`ingest-writer`,
`movement-relay`, `darwin-relay`, `trust-consumer`, `trust-backlog-consumer`,
`full-coverage-consumer`) therefore writes one INFO line every
`HEARTBEAT_INTERVAL_SECS` (default `60`; `0` turns it off). The code is the
`heartbeat` crate, the only crate every service shares; ds-core's crates are
not ours to change.

```json
{"timestamp":"2026-12-01T09:31:00.004211Z","level":"INFO","service":"trust-consumer","target":"heartbeat","message":"heartbeat","uptime_secs":3600,"items_since_last":412,"items_total":25011,"idle_seconds":0}
```

| field | meaning |
|---|---|
| `uptime_secs` | seconds since the heartbeat started, early in startup |
| `items_since_last` | items counted since the previous heartbeat |
| `items_total` | items counted since the process started |
| `idle_seconds` | seconds since the last item; since start when there has been none |
| `lag` | Kafka messages behind, summed over the assigned partitions: `movement-relay` and `darwin-relay` only, from librdkafka's statistics every 30 s; absent until the first sample |

What an item is, per service (counted where the service already bumps its
own counter or ACK, so they track the metrics):

| service | item |
|---|---|
| `movement-relay` | a Kafka record published in full and committed (`movement_relay_records_committed_total`) |
| `darwin-relay` | a Kafka record in a committed batch |
| `trust-consumer`, `trust-backlog-consumer`, `full-coverage-consumer` | a `movement-events` entry ACKed (`movement_feed` commit) |
| `ingest-writer` | an ingest stream entry handled without error (applied or a duplicate), across every stream |

Reading it: a growing `idle_seconds` with a log that is otherwise quiet is
a stall or an empty feed; compare with `lag` (a relay with `lag` above zero
and no items is stuck, one at zero is waiting on the feed) and with the
service's own `/livez`. A missing heartbeat means the process is down or
wedged hard enough to starve the runtime. The line holds counts and times
only: no payload, no ids, nothing per item. The ingest-writer's counts are
all streams together; the per-stream counters are in
`distant_signal_ingest_stream_*`.

The heartbeat reads a few atomics the services already keep for this, on its
own tokio task; it never blocks a service loop, and it stops with the
process. No metric or alert reads it, and no metric was renamed for it.
