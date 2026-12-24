"""Единая точка входа стенда: python -m cli <команда>."""
import argparse
import threading

from common import config
from common.streaming import ensure_topics


def cmd_topics(_args) -> None:
    ensure_topics({
        config.WEB_LOGS_TOPIC: config.PARTITIONS,
        config.ERROR_LOGS_TOPIC: config.PARTITIONS,
        config.DEBUG_LOGS_TOPIC: config.PARTITIONS,
        config.IOT_READINGS_TOPIC: config.PARTITIONS,
        config.IOT_WINDOWS_TOPIC: config.PARTITIONS,
        config.TRANSACTIONS_TOPIC: config.PARTITIONS,
        config.FRAUD_ALERTS_TOPIC: config.PARTITIONS,
        config.RAW_MOVIES_TOPIC: config.PARTITIONS,
        config.RAW_EVENTS_TOPIC: config.PARTITIONS,
        config.RAW_RECOMMENDATIONS_TOPIC: config.PARTITIONS,
        config.ETL_DLQ_TOPIC: 1,
        config.MOVIES_TOPIC: config.PARTITIONS,
        config.USER_EVENTS_TOPIC: config.PARTITIONS,
        config.RECOMMENDATIONS_TOPIC: config.PARTITIONS,
        config.DLQ_TOPIC: 1,
    })


def cmd_prepare(_args) -> None:
    from etl import prepare
    prepare.run()


def cmd_train(_args) -> None:
    from fraud import model
    model.run()


def cmd_generate(args) -> None:
    from fraud import generator as fraud_gen
    from logs import generator as logs_gen
    threads = [
        threading.Thread(target=logs_gen.run,
                         kwargs={"rounds": args.rounds, "sleep_s": args.sleep}),
        threading.Thread(target=fraud_gen.run,
                         kwargs={"rounds": args.rounds, "sleep_s": args.sleep}),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def main() -> None:
    parser = argparse.ArgumentParser(prog="cli")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("topics").set_defaults(func=cmd_topics)
    sub.add_parser("prepare").set_defaults(func=cmd_prepare)
    sub.add_parser("train").set_defaults(func=cmd_train)

    g = sub.add_parser("generate")
    g.add_argument("--rounds", type=int, default=90)
    g.add_argument("--sleep", type=float, default=1.0)
    g.set_defaults(func=cmd_generate)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
