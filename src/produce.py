import argparse
import asyncio
from events import event, encode

def run(count: int, duplicate_every: int) -> None:
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": "localhost:19092", "enable.idempotence": True, "acks": "all"})
    failures = []
    def delivered(err, message):
        if err: failures.append(str(err))
    for n in range(count):
        raw = encode(event(n))
        for _ in range(2 if duplicate_every and n % duplicate_every == 0 else 1):
            while True:
                try:
                    p.produce("network-events", key=str(n), value=raw, callback=delivered)
                    break
                except BufferError:
                    p.poll(0.1)
            p.poll(0)
    if p.flush(30) or failures:
        raise RuntimeError(f"delivery incomplete: {failures}")
    print(f"sent {count} distinct synthetic events")

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--count', type=int, default=100)
    parser.add_argument('--duplicate-every', type=int, default=10)
    args = parser.parse_args()
    if args.count < 1 or args.duplicate_every < 0: parser.error('invalid count')
    await asyncio.to_thread(run, args.count, args.duplicate_every)

if __name__ == '__main__': asyncio.run(main())
