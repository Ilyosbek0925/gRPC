# gRPC and Kafka Avro exercise

## Requirements

- Java 21 and `JAVA_HOME` pointing to the JDK. Maven is provided by the wrapper.
- Python 3 and pip for the second gRPC client.
- Docker Desktop with Compose for Kafka and Schema Registry.

Run the following PowerShell commands from the project root. Use separate terminals for the server and each long-running consumer. On macOS/Linux, replace `.\mvnw.cmd` with `./mvnw` and use the equivalent shell commands.

## gRPC

Start the server (port 8080):

```powershell
.\mvnw.cmd spring-boot:run
```

In another terminal, run the Java client:

```powershell
.\mvnw.cmd compile exec:java "-Dexec.mainClass=epam.grpckafka.grpc.GrpcClient"
```

For Python, generate stubs from the same proto and run the client:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r python/requirements.txt
New-Item -ItemType Directory -Force target/python | Out-Null
python -m grpc_tools.protoc -I src/main/proto --python_out=target/python --grpc_python_out=target/python src/main/proto/ping.proto
python python/client.py
```

Both clients print `Pong`. The Java client accepts optional host and port arguments, and the Python client accepts an optional `host:port` argument. These arguments override the environment settings below. These examples use plaintext and are intended for local use.

## Kafka and Avro

Start Kafka and Schema Registry and create the topic:

```powershell
docker compose up -d --wait
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic ping-events --partitions 1 --replication-factor 1
```

Start a consumer using the v2 reader schema, then send one record with each writer schema in another terminal:

```powershell
.\mvnw.cmd compile exec:java "-Dexec.mainClass=epam.grpckafka.avro.AvroConsumer" "-Dexec.args=v2"
```

```powershell
.\mvnw.cmd compile exec:java "-Dexec.mainClass=epam.grpckafka.avro.AvroProducer" "-Dexec.args=v1 Ping"
.\mvnw.cmd compile exec:java "-Dexec.mainClass=epam.grpckafka.avro.AvroProducer" "-Dexec.args=v2 Pong"
```

The v2 reader supplies `source: unknown` for v1 records; v2 records contain `source: java-producer`. To read both records with the v1 schema instead, run the consumer with `-Dexec.args=v1`: the extra v2 field is ignored. The consumers use separate group IDs by reader version and start from the earliest offset for a new group. Set `KAFKA_GROUP_ID` to a new value to replay records again.

Each producer prints the subject's schema version, global schema ID, and the first five payload bytes in hex. The first byte is Confluent's magic byte (`00`); bytes 1-4 are the schema ID in big-endian order, not the subject version. IDs and versions can differ and depend on registry history. Inspect the registered versions and IDs with:

```powershell
Invoke-RestMethod http://localhost:8081/subjects/ping-events-value/versions
Invoke-RestMethod http://localhost:8081/subjects/ping-events-value/versions/1
Invoke-RestMethod http://localhost:8081/subjects/ping-events-value/versions/2
```

Stop consumers with Ctrl+C and stop the services with `docker compose down`.

## Environment settings

Set overrides in every terminal that needs them. For example, set `$env:GRPC_PORT = '50051'` before starting the server and before running either client.

| Variable | Default | Used by |
| --- | --- | --- |
| `GRPC_PORT` | `8080` | gRPC server and both clients |
| `GRPC_HOST` | `localhost` | Both gRPC clients |
| `GRPC_RPC_TIMEOUT_SECONDS` | `5` | Both gRPC clients |
| `KAFKA_PORT` | `9092` | Compose host port and local Kafka client default |
| `SCHEMA_REGISTRY_PORT` | `8081` | Compose host port and local registry client default |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:<KAFKA_PORT>` | Overrides the entire Kafka endpoint |
| `SCHEMA_REGISTRY_URL` | `http://localhost:<SCHEMA_REGISTRY_PORT>` | Overrides the entire registry URL |
| `KAFKA_TOPIC` | `ping-events` | Producer and consumer; use the same name when creating the topic |
| `KAFKA_GROUP_ID` | `ping-reader-<reader-version>` | Consumer |
| `KAFKA_POLL_TIMEOUT_MS` | `1000` | Consumer |
| `SCHEMA_REGISTRY_CACHE_CAPACITY` | `100` | Producer and consumer |

The Compose services keep their existing internal ports. If you change the published registry port or topic, update the registry inspection commands above to match.

## Tests

```powershell
.\mvnw.cmd test
```

The tests cover a real local gRPC call and Avro schema evolution using a mock Schema Registry. They do not replace the Kafka/Schema Registry exercise above.