import time

from resy.kafka import AdminDriver


def print_config_for_cluster(admin_client, topic, config_key, cluster=None):
    if cluster is not None:
        print("Cluster: "+cluster)
    config = admin_client.get_configs(topic=topic, config_keys=[config_key])
    print(config)


if __name__ == "__main__":
    print("Scenario 2: Config changes in cluster A")
    config_fileA = "conf/kafkaA.json"
    config_fileB = "conf/kafkaB.json"
    configB_file = "conf/kafkaB-consumer.json"
    configA_file = "conf/kafkaA-consumer.json"

    topic = "topic.topic.source"

    config_key = "retention.ms"
    config_value_default = "604800000"
    config_value = "804800000"

    admin_driverA = AdminDriver(config_file=config_fileB)
    admin_driverB = AdminDriver(config_file=config_fileA)

    print_config_for_cluster(admin_client=admin_driverA, topic=topic, config_key=config_key, cluster="A")
    print_config_for_cluster(admin_client=admin_driverB, topic=topic, config_key=config_key, cluster="B")

    admin_driverA.update_config(topic=topic,
                                config_key=config_key,
                                config_value=config_value)

    #time.sleep(2.0)

    print_config_for_cluster(admin_client=admin_driverA, topic=topic, config_key=config_key, cluster="A")
    print_config_for_cluster(admin_client=admin_driverB, topic=topic, config_key=config_key, cluster="B")