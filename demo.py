"""Drive real concurrent writers against a Docker-isolated channel router."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from threading import Barrier
import time

from channels import request


def checked(endpoint, method, path, body=None, status=200):
    observed, result = request(endpoint, method, path, body)
    if observed != status:
        raise AssertionError(f'{method} {path}: expected {status}, got {observed}: {result}')
    return result


def ready(endpoint):
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        try:
            if request(endpoint, 'GET', '/channels/north')[0] == 200:
                return
        except (OSError, HTTPException):
            pass
        time.sleep(0.05)
    raise TimeoutError(f'{endpoint} did not start')


def run(router, source, destination):
    for endpoint in (source, destination, router):
        ready(endpoint)
    field = '/channels/north'
    control = '/channels/south'
    gates = Barrier(5, timeout=10)

    def writer(number):
        channel = field if number < 3 else control
        observed = {}
        for position in range(30):
            if position in (2, 20):
                gates.wait()
            identity = f'probe-{number}-{position}'
            sample = number * 1000 + position
            answer = checked(router, 'PUT', channel + '/' + identity, sample)
            assert answer['result'] == sample
            observed[identity] = (sample, answer['owner'])
        return observed

    with ThreadPoolExecutor(4) as pool:
        writers = [pool.submit(writer, number) for number in range(4)]
        try:
            gates.wait()
            changed = checked(router, 'POST', '/move/north')
            assert changed['owner'] == 'target'
            gates.wait()
            results = [task.result(timeout=10) for task in writers]
        finally:
            gates.abort()
    north = {key: row for result in results[:3] for key, row in result.items()}
    south = results[3]
    north_source = {key: sample for key, (sample, owner) in north.items() if owner == 'source'}
    assert 6 <= len(north_source) <= 60 and changed['copied'] == len(north_source)
    assert all(owner == 'source' for _, owner in south.values())
    assert checked(source, 'GET', field) == north_source
    assert checked(destination, 'GET', field) == {key: sample for key, (sample, _) in north.items()}
    assert checked(source, 'GET', control) == {key: sample for key, (sample, _) in south.items()}
    assert checked(destination, 'GET', control) == {}
    assert checked(router, 'PUT', field + '/probe-0-0', 0) == {'owner': 'target', 'result': 0}
    error = checked(router, 'PUT', field + '/probe-0-0', -1, status=409)
    assert error == {'error': 'event identity conflict'}
    print(f'{len(north) + len(south)} confirmed writes, {changed["copied"]} migrated; '
          f'north target={len(north)}, south source={len(south)}, south target=0; conflicting retry rejected')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('router')
    parser.add_argument('source')
    parser.add_argument('target')
    args = parser.parse_args()
    run(args.router, args.source, args.target)
