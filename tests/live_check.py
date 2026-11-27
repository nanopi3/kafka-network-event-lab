"""Run against a fresh local lab topic; creates only temporary consumer groups."""
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from events import encode


def wait_for_count(path, expected):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        try:
            with sqlite3.connect(path) as db:
                if db.execute('SELECT COUNT(*) FROM events').fetchone()[0] >= expected:
                    return
        except sqlite3.Error:
            pass
        time.sleep(0.25)
    raise AssertionError(f'consumer did not store {expected} unique events')


def stop(process):
    process.send_signal(signal.SIGINT)
    process.wait(timeout=10)
    assert process.returncode == 0, process.returncode


def main():
    # Use a fresh topic/volume so counts only describe this test's data.
    group = 'check-' + uuid.uuid4().hex
    producer = Producer({'bootstrap.servers': 'localhost:19092', 'enable.idempotence': True})
    def send(identifier):
        value = {'event_id': identifier, 'observed_at': datetime.now(timezone.utc).isoformat(),
                 'node': 'node-test', 'latency_ms': 12.0, 'state': 'ok'}
        producer.produce('network-events', key=identifier, value=encode(value))
        if producer.flush(20):
            raise RuntimeError('producer delivery timed out')
    def consume(group_name, path):
        return subprocess.Popen([sys.executable, 'src/consume.py', '--group', group_name,
                                 '--db', str(path)], cwd=ROOT, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
    with tempfile.TemporaryDirectory() as tmp:
        projection = Path(tmp) / 'projection.sqlite3'
        process = consume(group, projection)
        try:
            one, two, three = (str(uuid.uuid4()) for _ in range(3))
            send(one); send(one); send(two)
            wait_for_count(projection, 2)
            stop(process)
            process = consume(group, projection)
            send(three); wait_for_count(projection, 3); stop(process)
            replay_db = Path(tmp) / 'replay.sqlite3'
            process = consume(group + '-replay', replay_db)
            wait_for_count(replay_db, 3); stop(process)
            with sqlite3.connect(replay_db) as db:
                assert db.execute('SELECT COUNT(*) FROM events').fetchone()[0] == 3
            print('PASS: duplicate handling, group restart, offset recovery and replay')
        finally:
            if process.poll() is None:
                process.terminate(); process.wait(timeout=10)

if __name__ == '__main__':
    main()
