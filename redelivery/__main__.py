import argparse
import http.client
import json
import sqlite3
import sys

from .demo import consumer
from .payload import concurrent_distinct_events_demo, concurrent_payload_demo, payload_demo
from .payload_restart import payload_ack_loss_race, payload_restart_demo
from .probe import probe
from .race import concurrent_probe
from .restart import restart_demo
from .transactions import STRATEGIES, transaction_demo


def main():
    parser = argparse.ArgumentParser(description="Replay a confirmed test event and count its business effects.")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="run a temporary HTTP + SQLite reference consumer")
    demo.add_argument("--consumer", choices=("naive", "idempotent"), default="idempotent")
    demo.add_argument("--visibility-delay", type=float, default=0,
                      help="delay visibility of committed SQLite rows (seconds, 0..60)")
    target = sub.add_parser("probe", help="exercise your own loopback test consumer")
    target.add_argument("origin", help="e.g. http://127.0.0.1:8080")
    race_demo = sub.add_parser("race-demo", help="compare check-then-write and a unique constraint under concurrency")
    race_demo.add_argument("--consumer", choices=("check-then-write", "idempotent"), default="idempotent")
    race_target = sub.add_parser("race-probe", help="send two simultaneous events to a disposable loopback consumer")
    race_target.add_argument("origin", help="e.g. http://127.0.0.1:8080")
    restart = sub.add_parser("restart-demo", help="replay after a real worker process restart with durable SQLite")
    restart.add_argument("--consumer", choices=("naive", "idempotent"), default="idempotent")
    transactions = sub.add_parser("transaction-demo", help="inject a process exit between deduplication and effect commits")
    transactions.add_argument("--strategy", choices=STRATEGIES, default="atomic")
    transactions.add_argument("--before-commit", action="store_true",
                              help="with atomic, stop after both writes but before commit")
    payload = sub.add_parser("payload-demo", help="replay the same event ID with identical and changed bytes")
    execution = payload.add_mutually_exclusive_group()
    execution.add_argument("--concurrent", action="store_true", help="race two submissions")
    execution.add_argument("--restart", action="store_true", help="reject changed bytes in a second worker process")
    payload.add_argument("--confirm-original-replay", action="store_true",
                         help="with --restart, send the original bytes again in a third process")
    payload.add_argument("--lose-first-ack", action="store_true",
                         help="with --restart, exit after committing without a reply, then try both replays")
    payload.add_argument("--race-replays", action="store_true",
                         help="with --restart --lose-first-ack, start both replays together")
    payload.add_argument("--with-new-event", action="store_true",
                         help="with --race-replays, submit a new event ID alongside both replays")
    payload.add_argument("--replay-new-event", action="store_true",
                         help="with --with-new-event, submit the new event twice in the same race")
    payload.add_argument("--conflict-new-event", action="store_true",
                         help="with --replay-new-event, submit different payloads for the new ID")
    payload.add_argument("--verify-post-race", action="store_true",
                         help="reopen SQLite in new workers to replay the original event after the race")
    variant = payload.add_mutually_exclusive_group()
    variant.add_argument("--same-payload", action="store_true",
                         help="submit identical bytes instead of different bytes in the concurrent demo")
    variant.add_argument("--different-event-ids", action="store_true",
                         help="submit identical bytes with two distinct IDs in the concurrent demo")
    for command in (demo, target):
        command.add_argument("--observe-seconds", type=float, default=0,
                             help="bounded polling window after each delivery (0..60; default: immediate)")
    args = parser.parse_args()
    if args.command == "payload-demo" and args.same_payload and not args.concurrent:
        payload.error("--same-payload requires --concurrent")
    if args.command == "payload-demo" and args.different_event_ids and not args.concurrent:
        payload.error("--different-event-ids requires --concurrent")
    if args.command == "payload-demo" and args.confirm_original_replay and not args.restart:
        payload.error("--confirm-original-replay requires --restart")
    if args.command == "payload-demo" and args.lose_first_ack and not args.restart:
        payload.error("--lose-first-ack requires --restart")
    if args.command == "payload-demo" and args.race_replays and not (args.restart and args.lose_first_ack):
        payload.error("--race-replays requires --restart --lose-first-ack")
    if args.command == "payload-demo" and args.with_new_event and not args.race_replays:
        payload.error("--with-new-event requires --race-replays")
    if args.command == "payload-demo" and args.replay_new_event and not args.with_new_event:
        payload.error("--replay-new-event requires --with-new-event")
    if args.command == "payload-demo" and args.conflict_new_event and not args.replay_new_event:
        payload.error("--conflict-new-event requires --replay-new-event")
    if args.command == "payload-demo" and args.verify_post_race and not args.race_replays:
        payload.error("--verify-post-race requires --race-replays")
    expected = "one_effect"
    try:
        if args.command == "demo":
            with consumer(args.consumer, args.visibility_delay) as origin:
                report = probe(origin, args.observe_seconds)
        elif args.command == "probe":
            report = probe(args.origin, args.observe_seconds)
        elif args.command == "race-demo":
            with consumer(args.consumer, concurrent=True) as origin:
                report = concurrent_probe(origin)
        elif args.command == "restart-demo":
            report = restart_demo(args.consumer)
        elif args.command == "transaction-demo":
            report = transaction_demo(args.strategy, before_commit=args.before_commit)
        elif args.command == "payload-demo":
            if args.race_replays:
                report = payload_ack_loss_race(with_new_event=args.with_new_event,
                                               replay_new_event=args.replay_new_event,
                                               conflict_new_event=args.conflict_new_event,
                                               verify_post_race=args.verify_post_race)
                if args.with_new_event:
                    expected = "two_effects"
            elif args.restart:
                report = payload_restart_demo(confirm_original_replay=args.confirm_original_replay,
                                              lose_first_ack=args.lose_first_ack)
            elif args.different_event_ids:
                report = concurrent_distinct_events_demo()
                expected = "two_effects"
            else:
                report = concurrent_payload_demo(same_payload=args.same_payload) if args.concurrent else payload_demo()
        else:
            report = concurrent_probe(args.origin)
    except (ValueError, OSError, http.client.HTTPException, sqlite3.Error) as exc:
        print(f"redelivery-lab: inconclusive: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report))
    return 0 if report["verdict"] == expected else 1


if __name__ == "__main__":
    sys.exit(main())
