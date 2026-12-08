"""Run the same resumable cycle as Lambda. One writer per namespace."""
import argparse
import json
import time
from src.orchestrator.handler import handler

if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--interval-seconds', type=float, default=5)
    p.add_argument('--batch-size', type=int, default=20)
    p.add_argument('--max-batches', type=int)
    args = p.parse_args()
    if args.interval_seconds < 0 or args.batch_size <= 0 or (args.max_batches is not None and args.max_batches <= 0):
        p.error('interval must be nonnegative; batch size and max batches must be positive')
    count = 0
    try:
        while args.max_batches is None or count < args.max_batches:
            result = handler({'batch_size_override': args.batch_size}, None)
            print(json.dumps(result, default=str))
            if result['status'] == 'EXHAUSTED':
                break
            count += 1
            if args.max_batches is None or count < args.max_batches:
                time.sleep(args.interval_seconds)
    except KeyboardInterrupt:
        print('Stopped; the next run resumes any pending batch.')
