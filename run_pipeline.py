"""Run one resumable micro-batch cycle."""
import json
from src.orchestrator.handler import handler

if __name__ == '__main__':
    print(json.dumps(handler({}, None), indent=2, default=str))
