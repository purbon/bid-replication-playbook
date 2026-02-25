import re
from concurrent.futures import ThreadPoolExecutor

from resy.kafka import WriterDriver, ReaderDriver


def write_into_kafka(topic, writer: WriterDriver, label=""):
    writer.write_messages(topic=topic, label=label, count=10)


def read_from_kafka(topic, reader: ReaderDriver, expression_to_check=None, messages=None):
    if messages is None:
        messages = []

    def validate(msg):
        messages.append(msg)
        return len(messages) == 10

    reader.read_messages(topics=[topic], validate=validate)
    payloads = [str(msg.value()) for msg in messages]
    msg_ok = check_messages_for(payloads, expression_to_check)

    if len(messages) != 10 or not msg_ok:
        raise Exception("Validation Error", len(messages), msg_ok)


def check_messages_for(msgs, expression):
    rok = True
    for msg in msgs:
        rok = re.search(expression, msg)
        if not rok:
            break

    return rok


if __name__ == "__main__":
    print("Scenario 1: Messages written in cluster A")
    config_file = "conf/kafkaA.json"
    configB_file = "conf/kafkaB-consumer.json"
    configA_file = "conf/kafkaA-consumer.json"

    topic = "topic.topic.source"

    writer = WriterDriver(config_file=config_file)
    readerB = ReaderDriver(config_file=configB_file)
    readerA = ReaderDriver(config_file=configA_file)

    is_valid = True
    msgA, msgB = [], []
    readerA_future, readerB_future = None, None
    with ThreadPoolExecutor(max_workers=5) as executor:
        writer_future = executor.submit(write_into_kafka, topic, writer, "clusterA")
        readerA_future = executor.submit(read_from_kafka, topic, readerA, "clusterA", msgA)
        readerB_future = executor.submit(read_from_kafka, topic, readerB, "clusterA", msgB)

    if readerB_future and readerB_future.exception():
        print("Reader B failed: " + str(len(msgB)))
    if readerA_future and readerA_future.exception():
        print("Reader A failed: " + str(len(msgA)))

    print("Done!")
