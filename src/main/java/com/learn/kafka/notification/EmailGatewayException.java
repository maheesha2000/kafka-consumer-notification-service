package com.learn.kafka.notification;

public class EmailGatewayException extends RuntimeException {
    public EmailGatewayException(String message) {
        super(message);
    }
}
