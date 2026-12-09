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

Storage nodes and administration endpoints are intended for a dedicated local network, with regular clients writing only through the router.

Use Python 3.11 and standard-library SQLite. The unit suites use loopback HTTP, two real databases and two gateways sharing one routing database. The full demo requires Docker Compose and the cached `solo-lite-verifier:20261126-v3` image. Set `CHANNEL_IMAGE` to select another local Python 3.11 image with SQLite. Compose starts two SQLite service containers, the router and a load client on an internal network. Test data is synthetic and temporary.

```sh
python3 -B -m unittest -v
sh check.sh
```

`test_channels.py` covers the per-channel lock, conflict handling and route persistence; `test_handoff.py` covers the two-gateway stall window, cross-gateway writes and retries, the 1.5s latency budget under eight concurrent PUTs, target-only conflicts, retryable outages and route reopen.

The demo checks 120 confirmed writes, all 90 north events at the destination, all 30 south events at the source, and an explicit conflict for an unequal retry.
