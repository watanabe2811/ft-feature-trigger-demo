import argparse
import logging

from event_generator.config import GeneratorConfig
from event_generator.generator import run_generator

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="FT synthetic event generator")
    parser.add_argument("--tps", type=int, default=50, help="Events per second (default: 50)")
    parser.add_argument("--bootstrap-servers", default=None, help="Kafka bootstrap servers")
    parser.add_argument("--topic", default=None, help="Target Kafka topic")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = GeneratorConfig()
    if args.tps:
        config.tps = args.tps
    if args.bootstrap_servers:
        config.bootstrap_servers = args.bootstrap_servers
    if args.topic:
        config.topic = args.topic
    run_generator(config)


if __name__ == "__main__":
    main()
