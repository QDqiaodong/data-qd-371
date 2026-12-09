# Selective channel migration

A collector stores immutable integer events for `north` and `south`. `PUT /channels/<channel>/<event>` records a sample and returns the authoritative owner. The same event and value can be retried, and a different value for the same event ID returns 409. `GET /channels/<channel>` returns all recorded events. Each channel holds up to 512 event IDs.

`POST /move/north` acquires only that channel's route lock, copies its snapshot into a second SQLite node, verifies the destination and commits the route. An unavailable or divergent target prevents the switch. Calls to the moving channel wait while copying. Other channels can still write to the source. Route state is saved in the router's SQLite file. Run one gateway per node pair. Its storage nodes and administration endpoints are intended for a dedicated local network, with regular clients writing only through the router.

Use Python 3.11 and standard-library SQLite. The unit suite uses loopback HTTP and two real databases. The full demo requires Docker Compose and the cached `solo-lite-verifier:20261126-v3` image. Set `CHANNEL_IMAGE` to select another local Python 3.11 image with SQLite. Compose starts two SQLite service containers, the router and a load client on an internal network. Test data is synthetic and temporary.

```sh
python3 -B -m unittest -v
sh check.sh
```

The demo checks 120 confirmed writes, all 90 north events at the destination, all 30 south events at the source, and an explicit conflict for an unequal retry.
