import argparse
import asyncio
import sqlite3
import signal
import threading
import time
from datetime import datetime, timezone
from events import decode

def persist(db, value):
    with db:
        cursor = db.execute('INSERT OR IGNORE INTO events VALUES (?, ?, ?, ?)',
                            (value['event_id'], value['node'], value['state'], value['latency_ms']))
        return cursor.rowcount == 1

def run(group, db_path, stop):
    from confluent_kafka import Consumer, KafkaException
    db = sqlite3.connect(db_path)
    db.execute('CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, node TEXT, state TEXT, latency REAL)')
    consumer = Consumer({'bootstrap.servers':'localhost:19092', 'group.id':group,
                         'enable.auto.commit':False, 'auto.offset.reset':'earliest'})
    consumer.subscribe(['network-events'])
    try:
        while not stop.is_set():
            msg = consumer.poll(1)
            if msg is None: continue
            if msg.error(): raise KafkaException(msg.error())
            value = decode(msg.value())
            new = persist(db, value)
            # Commit only after SQLite's transaction. Replay after a crash is safe
            # for this local side effect because event_id has a unique constraint.
            consumer.commit(message=msg, asynchronous=False)
            latency = (datetime.now(timezone.utc) - datetime.fromisoformat(value['observed_at'])).total_seconds() * 1000
            print(f"new={new} partition={msg.partition()} offset={msg.offset()} latency_ms={latency:.2f}", flush=True)
    finally:
        consumer.close(); db.close()

async def main():
    p=argparse.ArgumentParser();p.add_argument('--group',default='lab-readers');p.add_argument('--db',default='events.sqlite3');a=p.parse_args()
    stop=threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    await asyncio.to_thread(run,a.group,a.db,stop)

if __name__ == '__main__':
    try: asyncio.run(main())
    except KeyboardInterrupt: pass
