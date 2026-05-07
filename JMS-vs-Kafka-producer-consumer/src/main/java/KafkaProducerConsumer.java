import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

public class KafkaProducerConsumer {
    public static void main(String[] args) {
        String topicName = "lab4-kafka-topic";

        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        KafkaProducer<String, byte[]> producer = new KafkaProducer<>(prodProps);

        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "lab4-group");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);

        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consProps);
        consumer.subscribe(Collections.singletonList(topicName));

        try {
            byte[] payload = Files.readAllBytes(Paths.get("C:\\Users\\carls\\OneDrive\\Desktop\\term 8\\Data intensive\\labs\\lab 4\\JMS-vs-Kafka-producer-consumer\\message (1).txt"));
            ProducerRecord<String, byte[]> record = new ProducerRecord<>(topicName, "key", payload);

            List<Long> produceTimes = new ArrayList<>();
            System.out.println("Sending 1000 messages to Kafka from file...");
            for (int i = 0; i < 1000; i++) {
                long start = System.currentTimeMillis();
                producer.send(record).get();
                produceTimes.add(System.currentTimeMillis() - start);
            }
            Collections.sort(produceTimes);
            System.out.println("SUCCESS! Kafka Produce Median: " + produceTimes.get(produceTimes.size() / 2) + " ms");

            List<Long> consumeTimes = new ArrayList<>();
            System.out.println("Consuming 1000 messages from Kafka...");

            int messagesConsumed = 0;
            while (messagesConsumed < 1000) {
                long start = System.currentTimeMillis();
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(100));
                long responseTime = System.currentTimeMillis() - start;

                if (!records.isEmpty()) {
                    consumeTimes.add(responseTime);
                    messagesConsumed += records.count();
                }
            }
            Collections.sort(consumeTimes);
            System.out.println("SUCCESS! Kafka Consume Median: " + consumeTimes.get(consumeTimes.size() / 2) + " ms");

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
            consumer.close();
        }
    }
}