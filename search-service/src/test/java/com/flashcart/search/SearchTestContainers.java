package com.flashcart.search;

import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

final class SearchTestContainers {

    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.2"))
            .withEnv("KAFKA_HEAP_OPTS", "-Xms192m -Xmx256m")
            .withStartupTimeout(Duration.ofMinutes(3));

    static final ElasticsearchContainer ELASTICSEARCH = new ElasticsearchContainer(
            DockerImageName.parse("docker.elastic.co/elasticsearch/elasticsearch:8.17.4")
    )
            .withEnv("xpack.security.enabled", "false")
            .withEnv("xpack.ml.enabled", "false")
            .withEnv("ES_JAVA_OPTS", "-Xms384m -Xmx384m")
            .withStartupTimeout(Duration.ofMinutes(3));

    static {
        KAFKA.start();
        ELASTICSEARCH.start();
    }

    private SearchTestContainers() {
    }
}
