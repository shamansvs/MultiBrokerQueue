package com.vitalii.multibroker.broker;

import com.vitalii.multibroker.broker.activemq.ActiveMqConfig;
import com.vitalii.multibroker.broker.rabbitmq.RabbitMqConfig;

public final class IntegrationBrokerConfig {
    private IntegrationBrokerConfig() {
    }

    public static RabbitMqConfig rabbitmq() {
        return new RabbitMqConfig(
                "localhost",
                Integer.parseInt(System.getenv().getOrDefault("RABBITMQ_PORT", "5672")),
                System.getenv().getOrDefault("RABBITMQ_DEFAULT_USER", "guest"),
                requiredEnv("RABBITMQ_DEFAULT_PASS"));
    }

    public static ActiveMqConfig artemis() {
        return new ActiveMqConfig(
                "localhost",
                Integer.parseInt(System.getenv().getOrDefault("ARTEMIS_PORT", "61616")),
                System.getenv().getOrDefault("ARTEMIS_USER", "artemis"),
                requiredEnv("ARTEMIS_PASSWORD"));
    }

    public static String kafkaBootstrapServers() {
        return "localhost:" + System.getenv().getOrDefault("KAFKA_PORT", "9092");
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Set " + name + " before running broker integration tests");
        }
        return value;
    }
}
