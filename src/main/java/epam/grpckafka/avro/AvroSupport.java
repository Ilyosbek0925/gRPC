package epam.grpckafka.avro;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;

public final class AvroSupport {
    static final String SCHEMA_V1 = "v1";
    static final String SCHEMA_V2 = "v2";
    static final int HEADER_LENGTH = Byte.BYTES + Integer.BYTES;
    private static final int MAGIC_BYTE_OFFSET = 0;
    private static final byte MAGIC_BYTE = 0;
    private static final int SCHEMA_ID_OFFSET = Byte.BYTES;

    private AvroSupport() {
    }

    public static Schema schema(String version) throws IOException {
        if (!SCHEMA_V1.equals(version) && !SCHEMA_V2.equals(version)) {
            throw new IllegalArgumentException("Schema must be v1 or v2: " + version);
        }
        String resource = "/avro/ping-event-" + version + ".avsc";
        try (InputStream input = AvroSupport.class.getResourceAsStream(resource)) {
            if (input == null) {
                throw new IOException("Schema resource not found: " + resource);
            }
            return new Schema.Parser().parse(input);
        }
    }

    public static int schemaId(byte[] payload) {
        if (payload == null || payload.length < HEADER_LENGTH || payload[MAGIC_BYTE_OFFSET] != MAGIC_BYTE) {
            throw new IllegalArgumentException("Expected a Confluent Avro payload with a five-byte header");
        }
        return ByteBuffer.wrap(payload, SCHEMA_ID_OFFSET, Integer.BYTES).getInt();
    }

    public static GenericRecord read(byte[] payload, Schema writer, Schema reader) throws IOException {
        schemaId(payload);
        return new GenericDatumReader<GenericRecord>(writer, reader).read(null,
                DecoderFactory.get().binaryDecoder(payload, HEADER_LENGTH, payload.length - HEADER_LENGTH, null));
    }
}