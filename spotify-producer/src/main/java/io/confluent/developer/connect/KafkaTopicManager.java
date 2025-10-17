package io.confluent.developer.connect;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import java.util.*;
import java.util.concurrent.TimeUnit;
import io.github.cdimascio.dotenv.Dotenv;

public class KafkaTopicManager {
    private static AdminClient adminClient;
    private static final Set<String> createdTopics = new HashSet<>();
    static String bootstrapServers;
    static String kafka_username;
    static String kafka_password;
    static {
        Dotenv dotenv = Dotenv.load();

        bootstrapServers = dotenv.get("BOOTSTRAP_SERVERS");
        kafka_username = dotenv.get("KAFKA_USERNAME");
        kafka_password = dotenv.get("KAFKA_PASSWORD");
        
        initializeAdminClient();
    }

    private static void initializeAdminClient() {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"" + kafka_username
                        + "\" password=\"" + kafka_password + "\";");

        props.put("sasl.mechanism", "PLAIN");

        adminClient = AdminClient.create(props);
    }

    public static boolean topicExists(String topicName) {
        try {
            ListTopicsResult topics = adminClient.listTopics();
            Set<String> topicNames = topics.names().get(10, TimeUnit.SECONDS);
            return topicNames.contains(topicName);
        } catch (Exception e) {
            System.err.println("Error checking if topic exists: " + e.getMessage());
            return false;
        }
    }

    public static boolean createTopicIfNotExists(String topicName) {
        if (createdTopics.contains(topicName)) {
            return true; // Already created in this session
        }

        if (topicExists(topicName)) {
            createdTopics.add(topicName);
            return true;
        }

        try {
            NewTopic newTopic = new NewTopic(topicName, 1, (short) 3);
            newTopic.configs(Map.of(
                    TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE,
                    TopicConfig.RETENTION_MS_CONFIG, "604800000" // 7 days
            ));

            CreateTopicsResult result = adminClient.createTopics(Collections.singleton(newTopic));
            result.all().get(30, TimeUnit.SECONDS);

            createdTopics.add(topicName);
            System.out.println("Created Kafka topic: " + topicName);
            return true;
        } catch (Exception e) {
            System.err.println("Error creating topic " + topicName + ": " + e.getMessage());
            return false;
        }
    }

  

    public static void close() {
        if (adminClient != null) {
            adminClient.close();
        }
    }
}