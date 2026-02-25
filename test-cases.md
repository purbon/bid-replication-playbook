# Validating Bidirectional Replication

## Setup

* Cluster A
* Cluster B
* Replicator backed by cluster A, replicating  A -> B and B <- A directions

## Test cases

* Partial cluster failure
* Complete cluster failure / DC
* Network partition between clusters
* Network degradation between clusters
* Replicator Connect Worker failure
* Topic Configuration Drift & topic.config.sync in Bidirectional Flows
* Consumer Offset Translation & Failover (If Used)
* Message Loop Prevention & Provenance Header Behavior
* Transactions & Isolation Levels (isolation.level=read_committed || isolation.level=read_uncommitted)
* Schema Registry DR via Replicator (If Used)