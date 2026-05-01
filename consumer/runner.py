import os
import logging

from dotenv import load_dotenv

from consumer.consumer import ParserConsumer


logging.basicConfig(level=logging.INFO)


def main() -> None:
    load_dotenv(dotenv_path=os.getenv("ENV_FILE", ".env"), override=False)

    parser_path = os.getenv("PARSER_PATH")
    parser_name = os.getenv("PARSER_NAME", "parse")

    pc_kwargs = dict(
        kafka_brokers=os.environ["KAFKA_BROKERS"],
        input_topic=os.getenv("INPUT_TOPIC", "req"),
        output_topic=os.getenv("OUTPUT_TOPIC", "resp"),
        group_id=os.getenv("GROUP_ID", "parser-consumers"),
        auto_commit=False,
    )

    if not parser_path:
        raise RuntimeError("No parser configured. Set PARSER_PATH and (optional) PARSER_NAME.")

    parse_fn = ParserConsumer.load_parse_function_from_file(parser_path, parser_name)
    pc = ParserConsumer(parse_function=parse_fn, **pc_kwargs)
    pc.run()


if __name__ == "__main__":
    main()

