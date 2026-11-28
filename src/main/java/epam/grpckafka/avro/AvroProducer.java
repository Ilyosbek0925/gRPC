package epam.grpckafka.avro;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.HexFormat;
import java.util.Map;
import java.util.Properties;

public class AvroProducer {
    private static final String DEFAULT_MESSAGE = "Ping";
    private static final String MESSAGE_FIELD = "message";
    private static final String SOURCE_FIELD = "source";
    private static final String SOURCE = "java-producer";
    private static final String VALUE_SUBJECT_SUFFIX = "-value";

    public static void main(String[] args) throws Exception {
        String version = args.length > 0 ? args[0] : AvroSupport.SCHEMA_V1;
        String message = args.length > 1 ? args[1] : DEFAULT_MESSAGE;
        AvroSettings settings = AvroSettings.fromEnvironment();
        GenericRecord record = createRecord(AvroSupport.schema(version), message);
        publish(settings, record);
    }

    private static GenericRecord createRecord(Schema schema, String message) {
        GenericRecord record = new GenericData.Record(schema);
        record.put(MESSAGE_FIELD, message);
        if (schema.getField(SOURCE_FIELD) != null) {
            record.put(SOURCE_FIELD, SOURCE);
        }
        return record;
    }

    private static void publish(AvroSettings settings, GenericRecord record) throws Exception {
        String topic = settings.topic();
        SchemaRegistryClient registry = new CachedSchemaRegistryClient(settings.registryUrl(), settings.registryCacheCapacity());
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        try (KafkaAvroSerializer serializer = new KafkaAvroSerializer(registry);
             KafkaProducer<String, byte[]> producer = new KafkaProducer<>(properties)) {
            serializer.configure(Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, settings.registryUrl()), false);
            byte[] payload = serializer.serialize(topic, record);
            int id = AvroSupport.schemaId(payload);
            int schemaVersion = registry.getVersion(topic + VALUE_SUBJECT_SUFFIX, new AvroSchema(record.getSchema()));
            producer.send(new ProducerRecord<>(topic, payload)).get();
            System.out.printf("Sent %s: schema version=%d, id=%d, header=%s%n", record, schemaVersion,
                    id, HexFormat.of().formatHex(payload, 0, AvroSupport.HEADER_LENGTH));
        }
    }
}