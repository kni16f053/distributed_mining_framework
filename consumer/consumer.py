"""Потребитель Kafka: читает запросы, вызывает пользовательскую функцию синтаксического анализа, отправляет ответы."""
"""Kafka consumer: reads requests, calls user parse function, sends responses."""

import json
import logging
import signal
import os
import time
from pathlib import Path
from typing import Callable, Optional, Dict, Any

from confluent_kafka import Consumer as KafkaConsumer, Producer as KafkaProducer, KafkaError
import requests

logger = logging.getLogger(__name__)

ParseInput = Any
ParseReturn = Any


class ParserConsumer:
    def __init__(
        self,
        parse_function: Callable[[ParseInput], ParseReturn],
        kafka_brokers: str,
        input_topic: str,
        output_topic: str,
        group_id: str,
        auto_commit: bool = False,
    ):
        self.parse_function = parse_function
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.running = True
        self.auto_commit = auto_commit

        consumer_config = {
            "bootstrap.servers": kafka_brokers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": auto_commit,
            "session.timeout.ms": 30000,
            "max.poll.interval.ms": 300000,
        }
        self.consumer = KafkaConsumer(consumer_config)
        self.consumer.subscribe([input_topic])

        producer_config = {
            "bootstrap.servers": kafka_brokers,
            "acks": "all",
            "retries": 3,
            "enable.idempotence": True,
        }
        self.producer = KafkaProducer(producer_config)

        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        logger.info(
            "Consumer initialized: group_id=%s, input=%s, output=%s",
            group_id,
            input_topic,
            output_topic,
        )

    @staticmethod
    def load_parse_function_from_file(file_path: str, func_name: str = "parse") -> Callable[[ParseInput], ParseReturn]:
        from importlib.machinery import SourceFileLoader

        p = Path(file_path).expanduser().resolve()
        if not p.is_file():
            raise FileNotFoundError(f"Parser file not found: {p}")

        module = SourceFileLoader("user_parser", str(p)).load_module()
        func = getattr(module, func_name, None)
        if not callable(func):
            raise AttributeError(f"Function {func_name!r} not callable in {p}")
        return func

    def _signal_handler(self, signum, frame):
        logger.info("Got signal %s, stopping...", signum)
        self.running = False

    def _send_response(
        self,
        request_id: str,
        result: Any,
        error: Optional[Dict[str, Any]] = None,
    ) -> None:
        response = {"request_id": request_id, "result": result, "error": error}
        self.producer.produce(
            self.output_topic,
            key=request_id.encode("utf-8"),
            value=json.dumps(response, ensure_ascii=False).encode("utf-8"),
        )
        self.producer.poll(0)

    def run(self) -> None:
        logger.info("Consumer started, waiting for messages...")

        base_url = os.getenv("BASE_URL", "").strip()
        retry_seconds = float(os.getenv("CONNECT_RETRY_SECONDS", "5") or "5")
        connect_timeout = float(os.getenv("CONNECT_TIMEOUT_SECONDS", "10") or "10")
        user_agent = os.getenv(
            "USER_AGENT",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        )
        connect_attempt = 0

        while self.running:
            if base_url:
                while self.running:
                    try:
                        r = requests.get(
                            base_url, timeout=connect_timeout, headers={"User-Agent": user_agent}
                        )
                        if r.status_code < 500:
                            break
                    except Exception:
                        pass
                    connect_attempt += 1
                    logger.warning(
                        "No connection to BASE_URL=%s. Attempt %s. Retrying in %ss...",
                        base_url,
                        connect_attempt,
                        retry_seconds,
                    )
                    time.sleep(retry_seconds)

            msg = self.consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka error: %s", msg.error())
                continue

            try:
                request_data = json.loads(msg.value().decode("utf-8"))
                request_id = request_data.get("request_id")
                if not request_id:
                    logger.error("Bad message (no request_id): %s", request_data)
                    continue

                item = request_data.get("item")
                try:
                    parsed = self.parse_function(item)
                    self._send_response(request_id, result=parsed, error=None)
                except Exception as e:
                    logger.error("Parse error for %s: %s", request_id, e)
                    self._send_response(
                        request_id,
                        result=None,
                        error={"code": "exception", "message": str(e), "retryable": True},
                    )

                if not self.auto_commit:
                    self.consumer.commit(msg)
            except Exception as e:
                logger.error("Message handling error: %s", e)

        self.close()

    def close(self) -> None:
        logger.info("Closing consumer...")
        self.producer.flush(30)
        self.consumer.close()

