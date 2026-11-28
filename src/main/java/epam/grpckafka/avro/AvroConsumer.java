package epam.grpckafka.avro;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class AvroConsumer {
    private static final String DEFAULT_GROUP_PREFIX = "ping-reader-";
    private static final String EARLIEST_OFFSET = "earliest";
    private static final String DEFAULT_POLL_TIMEOUT_MS = "1000";

    public static void main(String[] args) throws Exception {
        String readerVersion = args.length > 0 ? args[0] : AvroSupport.SCHEMA_V2;
        AvroSettings settings = AvroSettings.fromEnvironment();
        Duration pollTimeout = Duration.ofMillis(Long.parseLong(System.getenv().getOrDefault(
                "KAFKA_POLL_TIMEOUT_MS", DEFAULT_POLL_TIMEOUT_MS)));
        Schema reader = AvroSupport.schema(readerVersion);
        SchemaRegistryClient registry = new CachedSchemaRegistryClient(settings.registryUrl(), settings.registryCacheCapacity());
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerProperties(settings, readerVersion))) {
            consumer.subscribe(List.of(settings.topic()));
            System.out.printf("Listening on %s with reader schema %s%n", settings.topic(), readerVersion);
            pollRecords(consumer, registry, reader, readerVersion, pollTimeout);
        }
    }

    private static Properties consumerProperties(AvroSettings settings, String readerVersion) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, System.getenv().getOrDefault("KAFKA_GROUP_ID", DEFAULT_GROUP_PREFIX + readerVersion));
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, EARLIEST_OFFSET);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return properties;
    }

    private static void pollRecords(KafkaConsumer<String, byte[]> consumer, SchemaRegistryClient registry,
                                    Schema reader, String readerVersion, Duration pollTimeout) throws Exception {
        while (!Thread.currentThread().isInterrupted()) {
            for (ConsumerRecord<String, byte[]> record : consumer.poll(pollTimeout)) {
                int id = AvroSupport.schemaId(record.value());
                Schema writer = (Schema) registry.getSchemaById(id).rawSchema();
                GenericRecord value = AvroSupport.read(record.value(), writer, reader);
                System.out.printf("Received %s: writer schema id=%d, reader=%s%n", value, id, readerVersion);
            }
        }
    }
}