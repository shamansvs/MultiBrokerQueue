package com.vitalii.multibroker.config;

import com.vitalii.multibroker.broker.activemq.ActiveMqConfig;
import com.vitalii.multibroker.broker.inmemory.InMemoryConfig;
import com.vitalii.multibroker.broker.kafka.KafkaConfig;
import com.vitalii.multibroker.broker.rabbitmq.RabbitMqConfig;
import com.vitalii.multibroker.broker.sqs.SqsConfig;

import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

public record AppConfig(
        String brokerType,
        String queueName,
        int consumersCount,
        long messagesCount,
        Path validCsvPath,
        Path invalidCsvPath,
        RabbitMqConfig rabbitMqConfig,
        ActiveMqConfig activeMqConfig,
        KafkaConfig kafkaConfig,
        int consumersCompletionTimeoutSeconds,
        InMemoryConfig inMemoryConfig,
        SqsConfig sqsConfig
) {
    public AppConfig {
        if (consumersCount < 1) {
            throw new IllegalArgumentException("consumers.count must be greater than zero");
        }
        if (messagesCount < 1) {
            throw new IllegalArgumentException("messages.count must be greater than zero");
        }
        if (consumersCompletionTimeoutSeconds < 1) {
            throw new IllegalArgumentException("consumers.completion.timeout.seconds must be greater than zero");
        }
    }

    public static AppConfig load() {
        return fromProperties(PropertiesLoader.loadFromResources("application.properties"));
    }

    public static AppConfig load(Path configPath) {
        return fromProperties(PropertiesLoader.loadFromFile(configPath));
    }

    static AppConfig fromProperties(Properties properties) {
        return fromProperties(properties, System.getenv());
    }

    static AppConfig fromProperties(Properties properties, Map<String, String> environment) {
        return new AppConfig(
                properties.getProperty("broker.type"),
                properties.getProperty("queue.name"),
                Integer.parseInt(properties.getProperty("consumers.count")),
                Long.parseLong(properties.getProperty("messages.count")),
                Path.of(properties.getProperty("csv.valid.path")),
                Path.of(properties.getProperty("csv.invalid.path")),
                new RabbitMqConfig(
                        properties.getProperty("rabbitmq.host"),
                        Integer.parseInt(properties.getProperty("rabbitmq.port")),
                        properties.getProperty("rabbitmq.username",
                                environment.getOrDefault("RABBITMQ_DEFAULT_USER", "guest")),
                        properties.getProperty("rabbitmq.password",
                                properties.getProperty("rabbitmq.passwordd", environment.get("RABBITMQ_DEFAULT_PASS")))),
                new ActiveMqConfig(
                        properties.getProperty("activemq.host"),
                        Integer.parseInt(properties.getProperty("activemq.port")),
                        properties.getProperty("activemq.username",
                                environment.getOrDefault("ARTEMIS_USER", "artemis")),
                        properties.getProperty("activemq.password",
                                properties.getProperty("activemq.passwordd", environment.get("ARTEMIS_PASSWORD")))),
                new KafkaConfig(
                        properties.getProperty("kafka.bootstrap.servers"),
                        properties.getProperty("kafka.group.id"),
                        Integer.parseInt(properties.getProperty("kafka.partitions.count"))),
                Integer.parseInt(properties.getProperty("consumers.completion.timeout.seconds")),
                new InMemoryConfig(
                        Integer.parseInt(properties.getProperty("inmemory.queue.capacity")),
                        Integer.parseInt(properties.getProperty("inmemory.send.timeout.seconds"))),
                new SqsConfig(
                        properties.getProperty("sqs.region"),
                        properties.getProperty("sqs.queue.url"),
                        properties.getProperty("sqs.message.group.id"))
        );
    }
}
