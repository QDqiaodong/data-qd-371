# Selective channel migration

A collector stores immutable integer events for `north` and `south`. `PUT /channels/<channel>/<event>` records a sample and returns the authoritative owner. The same event and value can be retried, and a different value for the same event ID returns 409. `GET /channels/<channel>` returns all recorded events. Each channel holds up to 512 event IDs.

## Online cutover between two gateways

Two router gateways front the same source/target node pair and open the *same* routing database, which is also their coordination point. Either gateway may start a migration, and reads/writes never block on an unresponsive target.

The routing database (WAL SQLite) holds two tables:

* `route` — the committed owner of each channel.
* `migration` — a lease-based handoff slot (holder token, `copying`/`switching` phase, deadline), so only one gateway moves a channel at a time. A stale slot is taken over once its lease expires.

A `POST /move/<channel>` runs as follows:

1. Acquire the channel's handoff slot. All event PUTs keep going to the source while the target may be stalled, so confirmed writes still return inside the latency budget.
2. Probe the target, then place a per-channel **fence** on the source via its local `POST /fence/<channel>` admin endpoint. A fenced source rejects single-event PUTs with `423`; snapshot reads and writes still work. The fence carries a token and a lease, and is released with `POST /unfence/<channel>`.
3. Mark the slot `switching` and run the drain loop: read both stores, reject `409` on any divergent same-ID value or target-only event, push the missing source events to the target, and only commit once two consecutive reads match exactly.
4. Flip `route` to `target` and release the slot in one transaction.

Gateways re-read the shared state on every request. A PUT that meets a fenced source (`423`), or that arrives during `switching`, waits briefly for the commit and is retried against the new owner; the response reports the owner that accepted it. Because the source is fenced before the final drain, no confirmed event is lost, duplicated or changed across gateways. An unavailable or divergent target prevents the switch (`503` retryable, or `409`) and leaves the owner as source. Migrating one channel never touches the other. Route state is saved in the router's SQLite file, so reopening a router reuses the committed owner.

## Paired two-station sampling with crash recovery

A collector can submit one observation containing exactly one event for each channel: `PUT /pairs/<batch>` with body `{"north":{"n":11},"south":{"s":12}}`. The batch ID follows the event ID format; a body that is not exactly those two channel objects with one integer event each is rejected with `400`. On success the gateway returns `200` with the original body after writing each leg through the ordinary per-channel event path to that channel's *current* owner (so after `north` has moved to `target` and `south` remains on `source`, the two samples land on different nodes and are immediately readable through the original `/channels/<channel>/<event>` entry points).

`GET /pairs/<batch>` returns the same two-station document from the shared routing database; an uncommitted or unknown batch is `404`. A committed batch is idempotent: the same content retried on either gateway returns the same document, while different content returns `409`. At most 512 committed batches are retained; a new batch beyond that returns `507` (retries of existing batches still succeed).

Pair legs obey the same event identity and the same 512-event-per-channel cap as single PUTs: an existing same-value sample joins the pair, a different value is `409`, and a channel with no room for a new identity is `507`. A rejected batch rolls back every row it marked with the batch ID, so it leaves neither its new samples nor its capacity occupied; samples that pre-existed or were confirmed by an independent single write are never deleted.

In-flight batches are lease-backed rows in the shared routing database. While a batch is unresolved, its new identities are hidden from gateway list/single reads (they answer `404`), and a concurrent single PUT for the same identity may receive a retryable `503`; if that single write wins the node race first (`200`), it is preserved and a retried batch re-validates against the current conflicts and capacity. The saga validates both legs before writing, retries short node outages, and is idempotent on every leg, so an unknown-result batch is either fully committed or fully absent and can be queried (`404`/`200`) and retried with the same batch ID from either gateway or a reopened one. A background reaper releases expired leases and undoes marked partial legs; after both nodes answer again this completes within five seconds. Contention or overlap with a cutover may surface as retryable `503`; on success the pair is delivered to the owners committed at commit time.

## Store-and-forward intake receipts (`PUT /intake/<ticket>`)

When a station link is down, a collector can hand a single sample to *either* gateway instead of retrying ordinary writes itself. `PUT /intake/<ticket>` takes one JSON document `{"channel":"north","event":"n","value":11}`; the ticket id follows the same `[a-zA-Z0-9_-]{1,48}` rule as event ids, the channel is `north`/`south`, and the value is a signed 32-bit integer. Any malformed ticket, body, channel, event or value is rejected with `400`. A new ticket is inserted durably into the shared routing database (`intake_tickets`, with a monotonic enqueue `seq`) and the request returns `202` with exactly `{"state":"pending"}`; this only confirms the gateway took the receipt.

The same ticket id with the same normalized content is idempotent: a retry (or `GET /intake/<ticket>`) returns the persisted state **and its HTTP status code** — `202 {"state":"pending"}` while queued, and `200 {"state":...}` once terminal. Same id with different content returns `409` and never appends another delivery. An unknown ticket answers `404`. Pending and terminal rows together are capped at 128; when full only a brand-new id gets `507`, while retries of existing tickets still return their current state. A fixed terminal receipt is released with a bodyless `POST /intake/<ticket>/retire`, which returns `200 {}` and deletes the row (freeing the cap slot and the id); retiring a pending ticket is `409`, an unknown one `404`.

A dispatcher thread in every gateway scans pending rows and drives each receipt through the ordinary per-channel write path to the channel's current authoritative owner, carrying an `X-Intake-Ticket` provenance header; routing, fence/cutover waiting, pair-contention and capacity rules apply unchanged, and any retryable station outage leaves the receipt pending for later attempts. Different tickets for the same `(channel, event)` are linearized by durable enqueue order: a later same-key ticket is not dispatched while an earlier one is unresolved, so it can never preempt the event identity. After delivery the receipt is fixed to one of four terminal states returned with `200`:

* `stored` — this receipt's marked delivery performed the creating insert; the value is immediately readable through the normal `/channels/<channel>/<event>` entry on either gateway.
* `duplicate` — the authoritative station already held the same value before this receipt's delivery (an ordinary write, pair leg or backfill that got there first).
* `conflict` — the station holds a different value for the event id (including an earlier ordered receipt of the same chain).
* `full` — the channel's 512-event capacity rejected the new identity.

Attribution survives the unknown-result crash window: each station keeps an `intake_records` row in the same transaction as the event insert made by a marked intake delivery (a pre-existing same-value event never gets one). If the station committed the queue-head sample but the gateway never received the answer and both gateways then exit, reopening the gateways on the original routing and station data disks resumes the queue and reconciliation finds that evidence, so the head receipt still reports `stored`; a sample that already existed (for example `old=7` written through the ordinary entry before the pause) is reported `duplicate`, never as the receipt's new insert. Terminal states are durable in the routing database and are queryable from either reopened gateway; same-id retries return the original terminal state and changed content still `409`. Overlap between intake delivery and a contending ordinary write, an unresolved pair/backfill frame, or a same-channel cutover may surface a retryable `503` on the old interfaces; the intake itself keeps the receipt pending and converges once the overlap settles.

The latency contract is enforced by construction: accepting a ticket is one short durable SQLite insert (the `202` body returns well inside 1.5 s), and a healthy station with ~100 ms round trips settles its receipts within the same 1.5 s terminal/readability budget even while the other station is unresponsive, because each receipt runs in its own worker and only same-key chains are ordered. With at most eight pending receipts across the two gateways, a reopened gateway reports every unresolved terminal state within eight seconds. `test_intake.py` covers the protocol, the 128 cap/retire lifecycle, all four outcomes, cross-gateway ordering and the exact crash/reopen acceptance from the task.

## Disconnection recorder replay (`POST /replay`)

A recorder that loses its uplink keeps a binary packet of the two stations' samples and, on reconnect, posts the whole packet to either gateway as `POST /replay` with `Content-Type: application/octet-stream`. The packet starts with byte `7E`; afterwards each segment ends with `7E` and is one frame. Inside a segment `7D 5E` unescapes to `7E` and `7D 5D` to `7D`; every other `7D` pair is a bad escape. An unescaped frame is: one channel byte (`0` north, `1` south), one ID length byte, the ASCII ID in the normal event format, a four-byte signed big-endian sample, and a four-byte big-endian CRC-32 (zlib) over all preceding bytes. Packets are at most 16 KiB and 64 frames. A missing header, an empty packet, no segment, or an over-limit packet is a fatal `400` and no sample is accepted; an empty segment, bad escape, invalid content/CRC, or a trailing unclosed non-empty segment is one per-frame bad position.

A packet that parses returns `200` with `{"frames":[status,…]}` in original packet position order; bad positions are `400` and later valid frames are still replayed. Each valid frame goes through the ordinary per-channel write path to that channel's current authoritative owner, so same-value retries are `200`, different values `409`, a new id with no room is `507`, contention with an unresolved pair is retryable `503` with no write, fences and cutover waiting are respected, and a temporarily unwritable station yields per-frame retryable `503`. Within one channel the frame results and store effects are linearized exactly like reporting the frames in occurrence order (repeated ids and the last capacity slots are ordered); the two channels run as concurrent lanes, so a stalled north owner never blocks the healthy south backfill. Retry budgets keep the complete answer inside the client's six-second window and a station that recovers within 2.5 seconds still receives that channel's valid frames in the original request. A `200` frame is immediately readable through the normal `/channels/<channel>/<id>` entry point on either gateway. The optional `replay.py` builds/manifests and sends such packets from the recorder side.

## Rebuilding after a total routing-disk loss

When the shared routing database and every file beside it are permanently lost, a replacement empty disk can rebuild authoritative ownership and the committed pair batches from evidence kept on the two station data disks. This only applies when both stations and their stores are intact and no migration or pairing is in flight; all ordinary read/write, migration and pairing rules and capacity limits keep working afterwards.

Each station durably records two kinds of evidence:

* `route_state` — the owner committed for a channel, written to **both** stations inside a cutover before the routing transaction flips.
* `pair_records` — one row per committed pair leg, inserted atomically with its event (including a leg that joins a pre-existing same-value event) and carrying the canonical batch document.

An empty replacement routing disk does not guess authority. If both stations answer and hold no evidence at all (a genuinely fresh cluster) it enrolls with the default source ownership; otherwise every channel stays gated with retryable `503` until an operator runs recovery.

`POST /recover` takes no body and is idempotent and repeatable from either gateway. It probes both stations and returns `200` with `{"north": owner, "south": owner}`, each value the currently serviceable `"source"`, `"target"`, or `null` while ownership cannot be settled.

* With both stations reachable, ownership is inferred from the channel snapshots and confirmed against the durable markers; divergent same-ID values leave the channel undecided (`null`) and unserveable until reconciled.
* With one station unreachable, only the surviving station's own marker (or a non-empty, never-cut-over source) is serviceable. A channel whose owner cannot be confirmed answers retryable `503` for reads and writes, even if the healthy station keeps a complete old copy. Paired reads/writes and migrations always return `503` until both stations answer again.
* Healthy, owned channels keep their original single-read, single-write and same-value retry semantics, and up to eight concurrent single PUTs still return inside the 1.5 s budget. Samples belonging to an unresolved batch stay hidden until the batch settles.
* Committed pairs are reconstructed only when both legs' evidence is present and agrees; the same batch retried stays idempotent and a changed document returns `409`. A batch with evidence on only one station never committed: its batch-marked rows and evidence are rolled back (freeing the event capacity), while pre-existing same-value samples are never deleted. A batch whose answer was lost but whose two legs did commit is rebuilt as committed.

Recovery leaves the per-channel 512-event and 512-batch limits intact. Once both stations answer again, a further `POST /recover` returns both channels' authoritative ownership within five seconds and the previously confirmed samples and pairs are readable through their original entry points.

Storage nodes and administration endpoints are intended for a dedicated local network, with regular clients writing only through the router.

Use Python 3.11 and standard-library SQLite. The unit suites use loopback HTTP, two real databases and two gateways sharing one routing database. The full demo requires Docker Compose and the cached `solo-lite-verifier:20261126-v3` image. Set `CHANNEL_IMAGE` to select another local Python 3.11 image with SQLite. Compose starts two SQLite service containers, the router and a load client on an internal network. Test data is synthetic and temporary.

```sh
python3 -B -m unittest -v
sh check.sh
```

`test_channels.py` covers the per-channel lock, conflict handling and route persistence; `test_handoff.py` covers the two-gateway stall window, cross-gateway writes and retries, the 1.5s latency budget under eight concurrent PUTs, target-only conflicts, retryable outages and route reopen. `test_intake.py` covers the receipt protocol and 128-ticket cap, the `stored`/`duplicate`/`conflict`/`full` outcomes, per-event FIFO ordering, the healthy-channel budget beside a stalled station, and the commit-without-ack crash window with reopen from the original three data disks.

The demo checks 120 confirmed writes, all 90 north events at the destination, all 30 south events at the source, and an explicit conflict for an unequal retry.
