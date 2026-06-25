import argparse
import logging

from feature_pipeline.config import PipelineConfig
from feature_pipeline.pipeline import run_pipeline

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="FT Feature Pipeline (PySpark Structured Streaming)")
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--trigger-interval", default=None)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = PipelineConfig()
    if args.bootstrap_servers:
        config.kafka_bootstrap_servers = args.bootstrap_servers
    if args.trigger_interval:
        config.trigger_interval = args.trigger_interval
    run_pipeline(config)


if __name__ == "__main__":
    main()
