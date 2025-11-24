package ru.kafka_test;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class Main {
	public static void main(String[] args) {
		Properties props = new Properties();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9094");
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "kafka-test-consumer");
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
		props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
		props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000");

		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

		KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

		// Подписываемся на топики Debezium
		consumer.subscribe(Collections.singletonList("debezium.public.users"));

		// Или можно подписаться на несколько топиков:
		// consumer.subscribe(Arrays.asList("debezium.public.users", "debezium.public.orders"));

		System.out.println("Начало чтения сообщений из Kafka...");

		try {
			while (true) {
				ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

				for (ConsumerRecord<String, String> record : records) {
					System.out.println("=== Получено сообщение ===");
					System.out.println("Топик: " + record.topic());
					System.out.println("Партиция: " + record.partition());
					System.out.println("Смещение: " + record.offset());
					System.out.println("Ключ: " + record.key());
					System.out.println("Значение: " + record.value());
					System.out.println("==========================\n");
				}

				Thread.sleep(100);
			}
		} catch (Exception e) {
			System.err.println("Ошибка: " + e.getMessage());
			e.printStackTrace();
		} finally {
			consumer.close();
		}
	}
}