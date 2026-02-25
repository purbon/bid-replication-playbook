#!/usr/bin/env sh

echo "Creating a Replicator"

curl -i -X POST -H "Accept:application/json" \
    -H  "Content-Type:application/json" http://localhost:8083/connectors/ \
    -d '{
      "name": "replicator-BA",
      "config": {
               "connector.class":  "io.confluent.connect.replicator.ReplicatorSourceConnector",
               "dest.kafka.bootstrap.servers": "brokerA:29092",
               "dest.topic.replication.factor": "1",
               "src.kafka.bootstrap.servers": "brokerB:39092",
               "src.consumer.group.id": "replicatorBA",
               "src.kafka.timestamps.topic.replication.factor": 1,
               "confluent.topic.replication.factor": 1,
               "producer.override.bootstrap.servers": "brokerA:29092",
               "consumer.override.bootstrap.servers": "brokerB:39092",
               "tasks.max": "2",
               "topic.config.sync": "true",
               "topic.config.sync.interval.ms": "100",
               "offset.translator.tasks.max": "1",
               "offset.translator.tasks.separate": "true",
               "offset.translator.batch.period.ms": "10000",
               "provenance.header.enable": "true",
               "topic.whitelist": "topic.topic.source",
               "key.converter": "io.confluent.connect.replicator.util.ByteArrayConverter",
               "value.converter": "io.confluent.connect.replicator.util.ByteArrayConverter"
      }
    }'

sleep 5