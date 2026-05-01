import os
import logging

from producer.producer import Producer


logging.basicConfig(level=logging.INFO)


def main() -> None:
    p = Producer(
        items_file_path=os.environ["INPUT_FILE"],
        backup_file_path=os.environ["BACKUP_FILE"],
        kafka_brokers=os.environ["KAFKA_BROKERS"],
        request_topic=os.environ.get("REQUEST_TOPIC", "req"),
        response_topic=os.environ.get("RESPONSE_TOPIC", "resp"),
        done_file_path=os.environ.get("DONE_FILE"),
        results_file_path=os.environ.get("RESULTS_FILE"),
        window_size=int(os.environ.get("WINDOW_SIZE", "100")),
        results_buffer_size=int(os.environ.get("RESULTS_BUFFER_SIZE", "10")),
        response_group_id=os.environ.get("KAFKA_RESPONSE_GROUP_ID", "producer-response-consumer"),
        kafka_drain_timeout_ms=int(os.environ.get("KAFKA_DRAIN_TIMEOUT_MS", "50")),
    )
    p.run()


if __name__ == "__main__":
    main()

