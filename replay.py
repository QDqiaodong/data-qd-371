"""Recorder-side client for the two-station disconnection backfill.

The recorder leaves one binary packet per disconnect on its local disk.  This
module builds that packet (same codec the gateway validates in
``channels.parse_replay_packet``) and sends it to either router gateway as
``application/octet-stream``::

    from replay import Frame, build_packet, send_replay

    packet = build_packet([
        Frame(channel=0, event='north-1', value=-17),
        Frame(channel=1, event='south-2', value=42),
    ])
    status, body = send_replay('127.0.0.1:8080', packet)
    # body == {'frames': [200, 200]}

Frame statuses come back in packet position order; ``400`` marks a bad frame
and does not stop later frames.  A caller resends only the positions whose
status is retryable (``503``) or that it wants to reconcile; ``200``/``409``/
``507`` are terminal per-frame answers for that packet's content.

The CLI is a small manifest driver for manual recovery::

    python3 -B replay.py build manifest.json packet.bin
    python3 -B replay.py send 127.0.0.1:8080 packet.bin

Manifest JSON is a list of ``{"channel": "north"|"south"|0|1,
"id": "ascii-id", "value": 123, "bad_crc": false}`` objects.
"""
import argparse
import json
import time
from http.client import HTTPConnection

from channels import (
    REPLAY_MAX_BYTES,
    REPLAY_MAX_FRAMES,
    build_replay_packet,
)

CHANNEL_BY_NAME = {'north': 0, 'south': 1, 0: 0, 1: 1}


class Frame:
    """One recorder frame specification."""

    __slots__ = ('channel', 'event', 'value', 'bad_crc')

    def __init__(self, channel, event, value, bad_crc=False):
        if isinstance(channel, str):
            if channel not in CHANNEL_BY_NAME:
                raise ValueError(f'unknown channel {channel!r}')
            channel = CHANNEL_BY_NAME[channel]
        self.channel = channel
        self.event = event
        self.value = value
        self.bad_crc = bad_crc

    def spec(self):
        return (self.channel, self.event, self.value, self.bad_crc)


def build_packet(frames):
    """Build and validate the on-wire packet from :class:`Frame` objects."""
    specs = [f.spec() if isinstance(f, Frame) else f for f in frames]
    if len(specs) > REPLAY_MAX_FRAMES:
        raise ValueError(f'packet has {len(specs)} frames, limit is '
                         f'{REPLAY_MAX_FRAMES}')
    packet = build_replay_packet(specs)
    if len(packet) > REPLAY_MAX_BYTES:
        raise ValueError(f'packet is {len(packet)} bytes, limit is '
                         f'{REPLAY_MAX_BYTES}')
    return packet


def parse_endpoint(endpoint):
    endpoint = endpoint.removeprefix('http://').removeprefix('https://')
    host, _, port_text = endpoint.partition(':')
    return host or '127.0.0.1', int(port_text or 8080)


def send_replay(endpoint, packet, timeout=6.0):
    """POST a packet to ``endpoint`` and return ``(http_status, body, timing)``.

    ``timing`` records monotonic timestamps around the request so a driver can
    measure the send-complete-to-result window the protocol budget talks
    about.  The gateway answers with ``{"frames": [...]}`` on a accepted
    packet; fatal wire errors are ordinary HTTP 400 JSON errors.
    """
    if not isinstance(packet, (bytes, bytearray)):
        raise TypeError('packet must be bytes')
    host, port = parse_endpoint(endpoint)
    conn = HTTPConnection(host, port, timeout=timeout)
    timing = {'started': time.monotonic(), 'sent': None, 'responded': None}
    try:
        conn.request(
            'POST', '/replay', body=bytes(packet),
            headers={'Content-Type': 'application/octet-stream',
                     'Content-Length': str(len(packet))})
        # request() has written the complete body when it returns.
        timing['sent'] = time.monotonic()
        response = conn.getresponse()
        raw = response.read()
        timing['responded'] = time.monotonic()
        try:
            body = json.loads(raw.decode('utf-8'))
        except (UnicodeDecodeError, json.JSONDecodeError):
            body = {'raw': raw.decode('utf-8', 'replace')}
        return response.status, body, timing
    finally:
        conn.close()


def _load_manifest(path):
    with open(path, 'r', encoding='utf-8') as handle:
        entries = json.load(handle)
    if not isinstance(entries, list):
        raise SystemExit('manifest must be a JSON list of frame objects')
    return [Frame(e['channel'], e['id'], e['value'], e.get('bad_crc', False))
            for e in entries]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    build = sub.add_parser('build', help='encode a manifest into a packet file')
    build.add_argument('manifest')
    build.add_argument('output')
    send = sub.add_parser('send', help='send a packet file to a gateway')
    send.add_argument('endpoint')
    send.add_argument('packet_file')
    send.add_argument('--timeout', type=float, default=6.0)
    args = parser.parse_args(argv)
    if args.command == 'build':
        packet = build_packet(_load_manifest(args.manifest))
        with open(args.output, 'wb') as handle:
            handle.write(packet)
        print(f'wrote {len(packet)} bytes, {len(_load_manifest(args.manifest))} '
              f'frames to {args.output}')
    else:
        with open(args.packet_file, 'rb') as handle:
            packet = handle.read()
        status, body, timing = send_replay(args.endpoint, packet, args.timeout)
        elapsed = timing['responded'] - timing['sent']
        print(json.dumps({'status': status, 'body': body,
                          'send_to_response': round(elapsed, 3)},
                         ensure_ascii=False))
        raise SystemExit(0 if status == 200 else 1)


if __name__ == '__main__':
    main()
