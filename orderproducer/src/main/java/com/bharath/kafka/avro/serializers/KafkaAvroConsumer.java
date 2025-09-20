package com.bharath.kafka.avro.serializers;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.Properties;

public class KafkaAvroConsumer {
    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";  // Adjust with your Kafka broker address
        String groupId = "OrderGroup";
        String topic = "OrderAvroTopic";  // Adjust with your topic name

        // Set up Kafka Consumer properties
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        props.put("schema.registry.url", "http://0.0.0.0:8081"); // Your Schema Registry URL

        // Create the Kafka Consumer
        KafkaConsumer<String, Object> consumer = new KafkaConsumer<>(props);

        // Subscribe to the topic
        consumer.subscribe(java.util.Collections.singletonList(topic));

        // Poll for records
        try {
            while (true) {
                var records = consumer.poll(1000); // Adjust poll timeout as needed

                for (ConsumerRecord<String, Object> record : records) {
                    // Process the Avro record
                    System.out.println("Consumed record: " + record.value());
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            consumer.close();
        }
    }
}
