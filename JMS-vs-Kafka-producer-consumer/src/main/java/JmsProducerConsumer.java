import org.apache.activemq.ActiveMQConnectionFactory;
import javax.jms.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class JmsProducerConsumer {
    public static void main(String[] args) {
        try {
            ConnectionFactory factory = new ActiveMQConnectionFactory("tcp://localhost:61616");
            Connection connection = factory.createConnection();
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Destination queue = session.createQueue("Lab4-Queue");

            MessageProducer producer = session.createProducer(queue);
            MessageConsumer consumer = session.createConsumer(queue);

            byte[] payload = Files.readAllBytes(Paths.get("C:\\Users\\carls\\OneDrive\\Desktop\\term 8\\Data intensive\\labs\\lab 4\\JMS-vs-Kafka-producer-consumer\\message (1).txt"));
            BytesMessage outMessage = session.createBytesMessage();
            outMessage.writeBytes(payload);

            List<Long> produceTimes = new ArrayList<>();
            System.out.println("Sending 1000 messages to ActiveMQ from file...");
            for (int i = 0; i < 1000; i++) {
                long start = System.currentTimeMillis();
                producer.send(outMessage);
                produceTimes.add(System.currentTimeMillis() - start);
            }
            Collections.sort(produceTimes);
            System.out.println("SUCCESS! JMS Produce Median: " + produceTimes.get(produceTimes.size() / 2) + " ms");

            List<Long> consumeTimes = new ArrayList<>();
            System.out.println("Consuming 1000 messages from ActiveMQ...");
            for (int i = 0; i < 1000; i++) {
                long start = System.currentTimeMillis();
                Message msg = consumer.receive();
                long responseTime = System.currentTimeMillis() - start;
                consumeTimes.add(responseTime);
            }
            Collections.sort(consumeTimes);
            System.out.println("SUCCESS! JMS Consume Median: " + consumeTimes.get(consumeTimes.size() / 2) + " ms");

            connection.close();

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}