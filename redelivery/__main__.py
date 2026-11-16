import argparse
import http.client
import json
import sys

from .demo import consumer
from .probe import probe


def main():
    parser = argparse.ArgumentParser(description="Replay a confirmed test event and count its business effects.")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="run a temporary HTTP + SQLite reference consumer")
    demo.add_argument("--consumer", choices=("naive", "idempotent"), default="idempotent")
    demo.add_argument("--visibility-delay", type=float, default=0,
                      help="delay visibility of committed SQLite rows (seconds, 0..60)")
    target = sub.add_parser("probe", help="exercise your own loopback test consumer")
    target.add_argument("origin", help="e.g. http://127.0.0.1:8080")
    for command in (demo, target):
        command.add_argument("--observe-seconds", type=float, default=0,
                             help="bounded polling window after each delivery (0..60; default: immediate)")
    args = parser.parse_args()
    try:
        if args.command == "demo":
            with consumer(args.consumer, args.visibility_delay) as origin:
                report = probe(origin, args.observe_seconds)
        else:
            report = probe(args.origin, args.observe_seconds)
    except (ValueError, OSError, http.client.HTTPException) as exc:
        print(f"redelivery-lab: inconclusive: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report))
    return 0 if report["verdict"] == "one_effect" else 1


if __name__ == "__main__":
    sys.exit(main())
