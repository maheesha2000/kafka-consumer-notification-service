package com.learn.kafka.notification;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/notifications")
public class NotificationController {

    private final EmailGateway emailGateway;
    private final NotificationListener listener;

    public NotificationController(EmailGateway emailGateway, NotificationListener listener) {
        this.emailGateway = emailGateway;
        this.listener = listener;
    }

    @GetMapping
    public Map<String, Object> notifications() {
        return Map.of("sent", emailGateway.sent(), "deadLetters", listener.deadLetters());
    }
}
