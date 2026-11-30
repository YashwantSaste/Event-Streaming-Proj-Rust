# Event Streaming Project in Rust

A distributed event streaming system written in Rust: a cluster of brokers with replicated
partitions and automatic failover, producers and consumers that follow the cluster as it
changes, consumer groups, and wire protocols you can choose or write yourself.

## What it does

- **Many brokers, one cluster.** Topics are split into partitions and every partition is
  replicated to several brokers. One replica leads; the others copy its log.
- **No external coordinator.** The brokers elect a controller among themselves (Raft) and
  replicate the cluster metadata through it. There is nothing like ZooKeeper to run.
- **Automatic failover.** When a broker dies, the controller moves its partition
  leaderships to replicas that have every acknowledged record. When the controller dies,
  the remaining voters elect a new one.
- **Many producers and consumers.** Clients discover the cluster from any broker, send each
  request to the right leader, and retry while leadership moves. Consumers in a group share
  the partitions of a topic and are rebalanced when members join or leave.
- **Configurable wire protocol.** A connection starts by naming the protocol it will
  speak. `binary` and `json` are built in; adding your own takes one small type.
- **Configurable everywhere.** Every setting can come from a file, an environment variable
  or a command-line option.

## Workspace

| Crate      | Role                                                                          |
|------------|-------------------------------------------------------------------------------|
| `common`   | Models, protocol messages, wire protocols, connections, configuration         |
| `broker`   | Storage, replication, the controller quorum, the server                       |
| `client`   | What every client needs: metadata, leader routing, retries, topic management  |
| `producer` | Partitioning and batching on top of `client`, plus a console producer         |
| `consumer` | Consumer groups, offsets and polling on top of `client`, plus a console consumer |
| `cli`      | Workspace setup and commands for brokers, topics, producing and consuming     |

Inside the broker:

| Module        | Responsibility                                                                   |
|---------------|----------------------------------------------------------------------------------|
| `storage`     | Checksummed segment files per partition, with crash recovery and truncation      |
| `replication` | Leader and follower behaviour of a replica, in-sync replicas, the high watermark |
| `consensus`   | The Raft node that replicates the metadata log, with snapshots                   |
| `controller`  | The metadata state machine, leader election rules, consumer group coordination   |
| `network`     | Connection handling and routing of requests                                      |
| `application` | Configuration and wiring                                                         |

## Quick start: one broker

```bash
cargo build

# Terminal 1: a single-broker cluster on 127.0.0.1:9092
cargo run -p broker

# Terminal 2
cargo run -p cli -- create-topic --topic demo --partitions 3
cargo run -p cli -- produce --topic demo --key user-1 --message "hello"
cargo run -p cli -- consume --topic demo --group readers --show-offsets
```

`produce` without `--message` publishes every line read from standard input. `consume`
runs until interrupted, or until `--max-messages N` records were printed.

## A three-broker cluster

Every broker lists the same controller voters. On one machine, one configuration file is
enough when the id and port are overridden per broker:

```bash
VOTERS="1@127.0.0.1:9092,2@127.0.0.1:9093,3@127.0.0.1:9094"
cargo run -p broker -- --broker.id 1 --broker.port 9092 --cluster.controller_voters $VOTERS
cargo run -p broker -- --broker.id 2 --broker.port 9093 --cluster.controller_voters $VOTERS
cargo run -p broker -- --broker.id 3 --broker.port 9094 --cluster.controller_voters $VOTERS
```

Create a topic whose partitions live on all three brokers and need two of them for a write:

```bash
cargo run -p cli -- create-topic --topic orders --partitions 3 \
  --replication-factor 3 --min-in-sync-replicas 2
cargo run -p cli -- describe-cluster
```

```text
Active controller: broker 1
Brokers:
  1  127.0.0.1:9092  alive
  2  127.0.0.1:9093  alive
  3  127.0.0.1:9094  alive
Topics:
  orders (replication factor 3, min in-sync replicas 2)
    partition 0: leader 1, epoch 0, replicas [1, 2, 3], in sync [1, 2, 3]
    partition 1: leader 2, epoch 0, replicas [2, 3, 1], in sync [2, 3, 1]
    partition 2: leader 3, epoch 0, replicas [3, 1, 2], in sync [3, 1, 2]
```

Stop any broker and keep producing and consuming: clients retry until the new leaders are
elected, and `describe-cluster` shows the broker as dead and its partitions led elsewhere.
Start it again and it catches up and returns to the in-sync replicas.

To grow the cluster, start another broker with a new id and the same voter list. It
registers itself with the voters, receives the cluster metadata, and becomes eligible for
the replicas of topics created from then on.

## Consistency and availability

These are the guarantees, and the settings that trade one for the other.

**Writes.** A producer chooses how much must hold a record before it is acknowledged:

| `producer.acks` | Acknowledged when                               | Survives a leader failure |
|-----------------|-------------------------------------------------|---------------------------|
| `all` (default) | every in-sync replica has the record            | yes                       |
| `leader`        | the leader has the record                       | not guaranteed            |

With `all`, a write is refused when fewer than `min_in_sync_replicas` replicas are in
sync, rather than being acknowledged on too few copies.

**Reads.** Consumers only see records that every in-sync replica has (everything below the
high watermark), so a record that was read never disappears after a failover.

**Failover.** A new leader is chosen from the in-sync replicas only. If all of them are
down the partition is offline until one returns. Setting `unclean_leader_election = true`
(per topic or as the broker default) lets an out-of-sync replica take over instead: the
partition stays writable, at the cost of the records that replica had not copied.

**Metadata.** Topics, partition leadership, consumer group membership and committed
offsets are replicated by the controller quorum and survive as long as a majority of the
voters does. With three voters the cluster tolerates one failed voter, with five, two.
Without a majority, existing leaders keep serving reads and writes, but no leader can be
replaced and no topic, group or offset can change.

**Delivery.** Both sides are at-least-once. A producer retries a request whose outcome it
could not learn, which can store a record twice. A consumer should commit after processing;
during a rebalance a partition can briefly be read by its old and its new owner, and
commits from the old owner are rejected.

**Ordering.** Records sent to one partition by one producer are stored in the order they
were sent. Records with the same key go to the same partition.

**Durability on one machine.** `storage.sync_on_append = true` (the default) forces every
write to disk before it is acknowledged. Turning it off is much faster and relies on the
other replicas to survive a machine crash.

## Configuration

Settings are read in this order, later sources overriding earlier ones:

1. a TOML file: [assets/broker.toml](assets/broker.toml) for brokers,
   [assets/client.toml](assets/client.toml) for clients (both list every setting with its
   default and an explanation);
2. environment variables named `ES_<SECTION>_<KEY>`, for example `ES_BROKER_PORT=9093`;
3. command-line options named `--<section>.<key>`, for example `--producer.linger-ms 5`.

The broker reads `assets/broker.toml` unless `--config <file>` names another file. Clients
use built-in defaults unless `--config <file>` is given. Common client settings have short
options:

| Option                | Setting                      |
|-----------------------|------------------------------|
| `--bootstrap-servers` | `client.bootstrap_servers`   |
| `--protocol`          | `client.protocol`            |
| `--acks`              | `producer.acks`              |
| `--partitioner`       | `producer.partitioner`       |
| `--group`             | `consumer.group_id`          |
| `--max-records`       | `consumer.fetch_max_records` |
| `--offset-reset`      | `consumer.auto_offset_reset` |

## Commands

```text
cli init <name> [--path <dir>]            create a workspace with documented config files
cli start-broker [--workspace <dir>] [--config <file>] [--<section>.<key> <value> ...]
cli create-topic --topic <name> [--partitions N] [--replication-factor N]
                 [--min-in-sync-replicas N] [--unclean-leader-election true|false]
                 [--segment-max-bytes N]
cli list-topics
cli describe-cluster
cli produce --topic <name> [--message <text>] [--key <key>] [--partition N]
cli consume --topic <name> [--group <id>] [--partition N [--offset N]]
            [--commit true] [--max-messages N] [--show-offsets]
```

Client commands read `config/client.toml` of the workspace when it exists. The workspace is
`--workspace <dir>`, else the one most recently created with `init`, else the current
directory. The `producer` and `consumer` binaries are the `produce` and `consume` commands
on their own:

```bash
cargo run -p producer -- --topic demo --message "hello"
cargo run -p consumer -- --topic demo --group readers
```

## Wire protocols

Every connection opens with a short, fixed handshake in which the client names the
protocol it will use; all frames after that are in this protocol. A broker can therefore
serve clients speaking different protocols at the same time.

- `network.accepted_protocols` lists what a broker lets clients use (`binary,json` by default).
- `client.protocol` selects what a client speaks (`binary` by default).
- `cluster.inter_broker_protocol` selects what brokers speak among themselves.

`binary` is compact and fast. `json` is readable and convenient for debugging and for
clients in other languages.

### Writing your own protocol

A protocol turns requests and responses into the bytes of a frame and back. There are two
ways to define one:

- implement `SerdeFormat` when a serde data format describes your wire layout. Three
  methods are enough and `SerdeWireProtocol` derives the rest;
- implement `WireProtocol` when you want full control over the bytes.

```rust
struct PrettyJsonFormat;

impl SerdeFormat for PrettyJsonFormat {
    fn name(&self) -> &str {
        "pretty-json"
    }

    fn serialize<T: Serialize>(&self, message: &T) -> Result<Vec<u8>, ProtocolError> {
        serde_json::to_vec_pretty(message)
            .map_err(|error| ProtocolError::with_cause("Failed to encode pretty JSON", error))
    }

    fn deserialize<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, ProtocolError> {
        serde_json::from_slice(bytes)
            .map_err(|error| ProtocolError::with_cause("Failed to decode pretty JSON", error))
    }
}

let protocols = ProtocolRegistry::with_built_in_protocols()
    .with(SerdeWireProtocol::new(PrettyJsonFormat));

// The broker knows the protocol and `network.accepted_protocols` allows it ...
let broker = BrokerApplication::new(broker_configuration)
    .with_protocols(protocols.clone())
    .start()
    .await?;

// ... and a client with `client.protocol = "pretty-json"` speaks it.
let cluster = ClusterClient::new(client_configuration, &protocols)?;
```

[broker/examples/custom_wire_protocol.rs](broker/examples/custom_wire_protocol.rs) is this
example in full; run it with `cargo run -p broker --example custom_wire_protocol`. The
integration tests contain a protocol written against `WireProtocol` directly.

## Using the clients as libraries

```rust
let configuration = ClientCommandLine::configuration(None, &CommandLineArguments::from_environment())?;
let protocols = ProtocolRegistry::with_built_in_protocols();
let cluster = ClientCommandLine::cluster_client(&configuration, &protocols)?;

let producer = ProducerClient::new(
    Arc::clone(&cluster),
    ProducerConfiguration::from_configuration(&configuration)?,
);
let stored = producer
    .send(&"orders".parse()?, Some(RecordKey::new("customer-7")), RecordPayload::new("paid"))
    .await?;

let mut consumer = ConsumerClient::new(cluster, ConsumerConfiguration::from_configuration(&configuration)?);
consumer.subscribe(vec!["orders".parse()?]).await?;
loop {
    for batch in consumer.poll().await? {
        // process batch.records
    }
    consumer.commit().await?;
}
```

A `ProducerClient` can be shared between tasks; records sent to the same partition while a
batch is in flight are sent together as the next batch. `ProducerClient::with_partitioner`
accepts your own `Partitioner`.

## Tests

```bash
cargo test --workspace
```

`broker/tests/cluster.rs` runs real brokers inside the test process and covers, among
others: the loss of a partition leader without losing acknowledged records, refusing
writes when too few replicas are in sync, controller failover, a broker joining a running
cluster, consumer group rebalancing, restarting a whole cluster, a broker catching up from
a metadata snapshot, and clients speaking JSON and a custom protocol. The rules behind
these (log divergence, in-sync replicas, leader election, votes and log conflicts in the
controller quorum) are tested directly next to the code that implements them.

## Limitations

- Partitions of existing topics are not moved to brokers added later, and topics cannot be
  deleted or given more partitions.
- Records are kept forever; there is no retention or compaction.
- There is no authentication, authorization or encryption.
- The set of controller voters is fixed in the configuration.
- Producers are not idempotent and there are no transactions.
- Every broker and client must run the same release. The connection handshake carries a
  message schema version (`MESSAGE_SCHEMA_VERSION`, to be raised whenever messages change)
  and peers with different versions refuse to connect. Data directories are not migrated
  between releases whose on-disk formats differ.
- A metadata snapshot must fit into one frame (`network.max_frame_bytes`).

## License

No license file is currently present in the repository. Add a `LICENSE` file if you want to define usage terms explicitly.
