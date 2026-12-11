package com.learn.kafka.notification;

import com.learn.kafka.notification.event.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A fake email provider.
 * <ul>
 *   <li>customerId starting with "flaky": fails twice, then succeeds</li>
 *   <li>customerId starting with "bounce": always fails (ends in the notification DLT)</li>
 * </ul>
 */
@Component
public class EmailGateway {

    private static final Logger log = LoggerFactory.getLogger(EmailGateway.class);

    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
    private final List<String> sent = new CopyOnWriteArrayList<>();

    public void send(OrderEvent event) {
        String customer = event.customerId() == null ? "" : event.customerId();
        int attempt = attempts.computeIfAbsent(event.eventId(), k -> new AtomicInteger()).incrementAndGet();
        if (customer.startsWith("bounce") || (customer.startsWith("flaky") && attempt <= 2)) {
            throw new EmailGatewayException("Email provider error for " + customer + " (attempt " + attempt + ")");
        }
        String line = "To " + customer + ": your order " + event.orderId() + " is " + event.type();
        sent.add(line);
        log.info("EMAIL SENT (attempt {}): {}", attempt, line);
    }

    public List<String> sent() {
        return List.copyOf(sent);
    }
}
