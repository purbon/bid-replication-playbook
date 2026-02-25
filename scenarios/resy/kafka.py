import json
import random
import string
import sys

import confluent_kafka
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, ConfigResource, RESOURCE_TOPIC


class WriterDriver:

    def __init__(self, config_file: str):
        self.producer = Producer()
        self.producer.configure_from_file(config_file=config_file)

    def write_messages(self, topic, label="", count=-1):
        i = 0
        try:
            while count == -1 or i < count:
                payload = self.random_str() if len(label) == 0 else f"{self.random_str()}-{label}"
                # print("Writing into Kafka: " + payload)
                self.producer.write(topic=topic, payload=payload)
                i += 1
        except Exception as e:
            print("Error while producing into Kafka: ", e)
        finally:
            self.producer.close()

    def random_str(self, n=128):
        return ''.join(random.choice(string.ascii_uppercase + string.digits) for _ in range(n))


class ReaderDriver:

    def __init__(self, config_file: str):
        self.consumer = Consumer()
        self.consumer.configure_from_file(config_file=config_file)

    def read_messages(self, topics, validate):
        self.consumer.subscribe(topics=topics)

        def process_func(msg):
            # do something
            validate(msg)

        try:
            self.consumer.consume(process_func=process_func)
        except Exception as e:
            print("Error while consuming from Kafka: ", e)
        finally:
            self.consumer.close()


class AdminDriver:

    def __init__(self, config_file: str):
        self.admin_mgr = AdminManager()
        self.admin_mgr.configure_from_file(config_file=config_file)

    def update_config(self, topic, config_key, config_value):
        self.admin_mgr.update_config(topic=topic,
                                     config_key=config_key,
                                     config_value=config_value)

    def get_configs(self, topic, config_keys=None):
        return self.admin_mgr.read_configs(topic=topic, config_keys=config_keys)


class Producer:

    def __init__(self):
        self.producer = None
        self.data = None

    def configure_from_file(self, config_file: str):
        with open(config_file, "r") as file:
            self.data = json.load(file)
            self.configure_from_dict(config_dict=self.data)

    def configure_from_dict(self, config_dict: dict):
        self.data = config_dict
        self.producer = confluent_kafka.Producer(config_dict)

    def write(self, topic: str, payload: str):
        self.producer.produce(topic=topic, value=payload)

    def close(self):
        self.producer.flush()
        self.producer.close()


class Consumer:

    def __init__(self):
        self.consumer = None
        self.data = None
        self.running = False

    def configure_from_file(self, config_file: str):
        with open(config_file, "r") as file:
            self.data = json.load(file)
            self.configure_from_dict(config_dict=self.data)

    def configure_from_dict(self, config_dict: dict):
        self.data = config_dict
        self.consumer = confluent_kafka.Consumer(config_dict)

    def subscribe(self, topics):
        self.consumer.subscribe(topics=topics)

    def consume(self, process_func):
        self.running = True
        i = 0
        while self.running:
            msg = self.consumer.poll(timeout=1.0)
            if msg is None:
                self.running = (i > 100)
                i += 1
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition event
                    sys.stderr.write('%% %s [%d] reached end at offset %d\n' %
                                     (msg.topic(), msg.partition(), msg.offset()))
                elif msg.error():
                    raise KafkaException(msg.error())
            else:
                process_func(msg)
                self.consumer.commit(asynchronous=True)

    def close(self):
        self.consumer.close()


class AdminManager:

    def __init__(self):
        self.config = None
        self.adminClient = None

    def configure_from_file(self, config_file: str):
        with open(config_file, "r") as file:
            self.config = json.load(file)
            self.configure_from_dict(config_dict=self.config)

    def configure_from_dict(self, config_dict: dict):
        self.config = config_dict
        self.adminClient = AdminClient(config_dict)

    def update_config(self, topic, config_key, config_value):
        new_cfg = {
            config_key: config_value
        }
        resource = ConfigResource(
            RESOURCE_TOPIC,
            topic,
            set_config=new_cfg
        )
        fs = self.adminClient.alter_configs([resource])
        for res, f in fs.items():
            try:
                f.result(timeout=10)  # raises on failure
                print(f"config update OK for {res.name}")
            except Exception as e:
                print(f"config update FAILED for {res.name}: {e}")

    def read_configs(self, topic, config_keys=None):
        if config_keys is None:
            config_keys = []
        configs = []
        config_resource = ConfigResource(
            restype=ConfigResource.Type.TOPIC,
            name=topic
        )

        futures = self.adminClient.describe_configs([config_resource])
        future = futures[config_resource]

        for name, entry in future.result(timeout=10).items():
            if len(config_keys) == 0:
                configs.append(entry)
            elif config_keys.__contains__(name):
                configs.append(entry)

        return configs
