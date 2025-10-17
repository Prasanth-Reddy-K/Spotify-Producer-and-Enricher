package io.confluent.developer.connect;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import io.github.cdimascio.dotenv.Dotenv;
import java.util.Properties;
import java.util.Map;

import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;

public class TopicToSend {
    private KafkaProducer<String, SpotifySchema> producer;
    static String env;
    static String topicName;
    static String bootstrapServers;
    static String kafka_username;
    static String kafka_password;
    static String botName;
    static String fullTopicName;
    static String KAFKA_USERNAME;
    static String KAFKA_PASSWORD;
    static String SCHEMA_REGISTRY_API;
    static String SCHEMA_REGISTRY_SECRET;
    static String KAFKA_BOOTSTRAP_SERVER;
    static String SCHEMA_REGISTRY_URL;

    static {
        Dotenv dotenv = Dotenv.load();
        env = dotenv.get("ENV");
        botName = dotenv.get("BOT_NAME");
        KAFKA_USERNAME = dotenv.get("KAFKA_USERNAME");
         KAFKA_PASSWORD = dotenv.get("KAFKA_PASSWORD");
         SCHEMA_REGISTRY_API = dotenv.get("SCHEMA_REGISTRY_API");
         SCHEMA_REGISTRY_SECRET = dotenv.get("SCHEMA_REGISTRY_SECRET");
         KAFKA_BOOTSTRAP_SERVER = dotenv.get("BOOTSTRAP_SERVERS");
         SCHEMA_REGISTRY_URL = dotenv.get("SCHEMA_REGISTRY_URL");
    }
    public TopicToSend() {
        Properties props = new Properties();
        
        props.put("bootstrap.servers", KAFKA_BOOTSTRAP_SERVER);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaJsonSchemaSerializer.class.getName());
        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.jaas.config",
        String.format(
            "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";",
                KAFKA_USERNAME, KAFKA_PASSWORD)
        );
        props.put("sasl.mechanism", "PLAIN");
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
        props.put("basic.auth.credentials.source", "USER_INFO");
        props.put("basic.auth.user.info",
                SCHEMA_REGISTRY_API+":"+SCHEMA_REGISTRY_SECRET);
        
        this.producer = new KafkaProducer<>(props);
        fullTopicName = generateTopicName("spotify_presences");
        io.confluent.developer.connect.KafkaTopicManager.createTopicIfNotExists(fullTopicName);

    }

    public static String generateTopicName(String eventType) {

        return botName + "_" + eventType.toLowerCase();
    }

    public void sendToKafka(Map<String, SpotifySchema> recordsBuffer) {
        try {

            for (Map.Entry<String, SpotifySchema> entry : recordsBuffer.entrySet()) {
                ProducerRecord<String, SpotifySchema> record = new ProducerRecord<>(
                        fullTopicName,
                        entry.getKey(),
                        entry.getValue());

                producer.send(record, (RecordMetadata metadata, Exception exception) -> {
                    if (exception != null) {
                        System.err.println("Error sending record to Kafka: " + exception.getMessage());
                    } else {
                        System.out.println("Record sent with offset " + metadata.offset());
                    }
                });
            }
            producer.flush();
        } finally {

        }
    }

    public void close() {
        producer.close();

    }
}