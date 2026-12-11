package com.learn.kafka.notification;

import com.learn.kafka.notification.event.OrderEvent;
import com.learn.kafka.notification.event.Topics;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.math.BigDecimal;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@EmbeddedKafka(partitions = 3, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class NotificationRetryTest {

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    NotificationController controller;

    @Test
    void flakyCustomerRecoversThroughRetryTopicsAndBouncedCustomerEndsInDlt() {
        var flaky = OrderEvent.created("ORD-N1", "flaky-ann", "SKU-1", 1, BigDecimal.ONE);
        var bounce = OrderEvent.created("ORD-N2", "bounce-bob", "SKU-1", 1, BigDecimal.ONE);
        kafkaTemplate.send(Topics.ORDERS, flaky.orderId(), flaky);
        kafkaTemplate.send(Topics.ORDERS, bounce.orderId(), bounce);

        await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
            var state = controller.notifications();
            assertThat(state.get("sent").toString()).contains("ORD-N1");
            assertThat(state.get("deadLetters").toString()).contains("ORD-N2");
        });
    }
}
