package com.kafka.producer;


import java.util.Properties;
import java.util.concurrent.Future;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

public class OrderProducer {

	public static void main(String[] args) {
		Properties props = new Properties();
		props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
		props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
				"org.apache.kafka.common.serialization.StringSerializer");
		props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
				"org.apache.kafka.common.serialization.IntegerSerializer");
		
		
//		  props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
//		  props.setProperty(ProducerConfig.BUFFER_MEMORY_CONFIG, "343434334");
//		  props.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");
//		  props.setProperty(ProducerConfig.RETRIES_CONFIG, "2");
//		  props.setProperty(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "400");
//		  props.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "1024");
//		  props.setProperty(ProducerConfig.LINGER_MS_CONFIG, "500");
//		  props.setProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "200");
		   
		 

		KafkaProducer<String, Integer> producer = new KafkaProducer<String, Integer>(props);
		ProducerRecord<String, Integer> record = new ProducerRecord<>("OrderTopic", "JAVA BOOK", 10);

		try {
			//Future<RecordMetadata> data=producer.send(record);
			producer.send(record, new OrderCallback());
			/*
			 * System.out.println(data.get().partition());
			 * System.out.println(data.get().offset());
			 * System.out.println("Message sent successfully");
			 */
		} catch (Exception e) {
			e.printStackTrace();
		} finally {
			producer.close();
		}

	}

}
