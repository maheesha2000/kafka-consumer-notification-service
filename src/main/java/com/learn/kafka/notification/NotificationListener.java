package com.learn.kafka.notification;

import com.learn.kafka.notification.event.OrderEvent;
import com.learn.kafka.notification.event.OrderEventType;
import com.learn.kafka.notification.event.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Consumer group "notification-service". It reads the SAME topic as inventory-service but in
 * its own group, so it gets its own copy of every event (publish/subscribe).
 *
 * NON-BLOCKING retries with @RetryableTopic: a failed record is moved to a retry topic
 * (orders-notification-retry-2000, -4000, -8000) and the main partition keeps flowing.
 * Trade-off: a retried email can be sent after later events of the same order, so ordering
 * is lost. Fine for emails, not fine for stock (compare with inventory-service).
 */
@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    private final EmailGateway emailGateway;
    private final List<String> deadLetters = new CopyOnWriteArrayList<>();

    public NotificationListener(EmailGateway emailGateway) {
        this.emailGateway = emailGateway;
    }

    @RetryableTopic(
            attempts = "4",                                      // 1 try + 3 retries
            backOff = @BackOff(delay = 2000, multiplier = 2.0),  // 2s, 4s, 8s
            retryTopicSuffix = "-notification-retry",
            dltTopicSuffix = "-notification-dlt",
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_DELAY_VALUE,
            numPartitions = "${app.topics.partitions:3}",
            replicationFactor = "${app.topics.replicas:1}")
    @KafkaListener(id = "notification-orders", topics = Topics.ORDERS, groupId = "notification-service")
    public void onOrderEvent(OrderEvent event,
                             @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                             @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                             @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("Received {} order={} from {}-{}@{}", event.type(), event.orderId(), topic, partition, offset);
        if (event.type() == OrderEventType.CREATED || event.type() == OrderEventType.SHIPPED
                || event.type() == OrderEventType.CANCELLED) {
            emailGateway.send(event);
        }
    }

    @DltHandler
    public void onDeadLetter(OrderEvent event,
                             @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                             @Header(name = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String error) {
        String line = "order=" + event.orderId() + " customer=" + event.customerId() + " error=" + error;
        deadLetters.add(line);
        log.error("NOTIFICATION GAVE UP ({}): {}", topic, line);
    }

    public List<String> deadLetters() {
        return List.copyOf(deadLetters);
    }
}
