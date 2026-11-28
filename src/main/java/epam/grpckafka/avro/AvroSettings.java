package epam.grpckafka.avro;

import java.util.Map;

record AvroSettings(String bootstrapServers, String registryUrl, String topic, int registryCacheCapacity) {
    private static final String DEFAULT_KAFKA_PORT = "9092";
    private static final String DEFAULT_REGISTRY_PORT = "8081";
    private static final String DEFAULT_TOPIC = "ping-events";
    private static final String DEFAULT_REGISTRY_CACHE_CAPACITY = "100";

    static AvroSettings fromEnvironment() {
        Map<String, String> env = System.getenv();
        String kafkaPort = env.getOrDefault("KAFKA_PORT", DEFAULT_KAFKA_PORT);
        String registryPort = env.getOrDefault("SCHEMA_REGISTRY_PORT", DEFAULT_REGISTRY_PORT);
        return new AvroSettings(
                env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:" + kafkaPort),
                env.getOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:" + registryPort),
                env.getOrDefault("KAFKA_TOPIC", DEFAULT_TOPIC),
                Integer.parseInt(env.getOrDefault("SCHEMA_REGISTRY_CACHE_CAPACITY", DEFAULT_REGISTRY_CACHE_CAPACITY)));
    }
}