package com.baeldung.hotpartitioning;

import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
@EnableScheduling
public class HotPartitionConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean("hotPartitionProducerFactory")
    public ProducerFactory<String, Order> hotPartitionProducerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Use our custom partitioner
        configProps.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, LoadAwarePartitioner.class.getName());

        // Producer optimizations for high throughput
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        configProps.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);

        return new DefaultKafkaProducerFactory<>(configProps, new StringSerializer(), new JsonSerializer(new TypeReference<Order>() {}));
    }

    @Bean("hotPartitionKafkaTemplate")
    public KafkaTemplate<String, Order> hotPartitionKafkaTemplate() {
        return new KafkaTemplate<>(hotPartitionProducerFactory());
    }

    @Bean("standardProducerFactory")
    public ProducerFactory<String, Order> standardProducerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Use default partitioner for comparison
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        return new DefaultKafkaProducerFactory<>(configProps, new StringSerializer(), new JsonSerializer(new TypeReference<Order>() {}));
    }

    @Bean("standardKafkaTemplate")
    public KafkaTemplate<String, Order> standardKafkaTemplate() {
        return new KafkaTemplate<>(standardProducerFactory());
    }

    @Bean("orderProcessingConsumerFactory")
    public ConsumerFactory<String, Order> orderProcessingConsumerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.baeldung.hotpartitioning");
        configProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, Order.class.getName());

        // Consumer optimizations for main order processing
        configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        configProps.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024);
        configProps.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);

        return new DefaultKafkaConsumerFactory<>(configProps, new StringDeserializer(),
            new JsonDeserializer<>(Order.class, false));
    }

    @Bean("analyticsConsumerFactory")
    public ConsumerFactory<String, Order> analyticsConsumerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.baeldung.hotpartitioning");
        configProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, Order.class.getName());

        // Consumer optimizations for analytics processing (higher throughput)
        configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        configProps.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 4096);
        configProps.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 100);

        return new DefaultKafkaConsumerFactory<>(configProps, new StringDeserializer(),
            new JsonDeserializer<>(Order.class, false));
    }

    @Bean("orderProcessingKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, Order> orderProcessingKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Order> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(orderProcessingConsumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setPollTimeout(3000);
        return factory;
    }

    @Bean("analyticsKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, Order> analyticsKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Order> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(analyticsConsumerFactory());
        factory.setConcurrency(5);
        factory.getContainerProperties().setPollTimeout(1000);
        return factory;
    }
}