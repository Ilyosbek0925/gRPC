package epam.grpckafka.avro;

import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AvroSupportTest {
    @Test
    void resolvesBothSchemaVersionsAndExposesDifferentIds() throws Exception {
        Schema v1 = AvroSupport.schema("v1");
        Schema v2 = AvroSupport.schema("v2");
        MockSchemaRegistryClient registry = new MockSchemaRegistryClient();
        try (KafkaAvroSerializer serializer = new KafkaAvroSerializer(registry)) {
            serializer.configure(Map.of("schema.registry.url", "mock://test"), false);
            GenericRecord first = new GenericData.Record(v1);
            first.put("message", "Ping");
            GenericRecord second = new GenericData.Record(v2);
            second.put("message", "Pong");
            second.put("source", "test");
            byte[] firstPayload = serializer.serialize("ping-events", first);
            byte[] secondPayload = serializer.serialize("ping-events", second);

            assertNotEquals(AvroSupport.schemaId(firstPayload), AvroSupport.schemaId(secondPayload));
            GenericRecord newerReader = AvroSupport.read(firstPayload, v1, v2);
            assertEquals("Ping", newerReader.get("message").toString());
            assertEquals("unknown", newerReader.get("source").toString());
            GenericRecord olderReader = AvroSupport.read(secondPayload, v2, v1);
            assertEquals("Pong", olderReader.get("message").toString());
            assertThrows(IllegalArgumentException.class, () -> AvroSupport.schemaId(new byte[] {0, 1}));
        }
    }
}