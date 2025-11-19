package com.kafka.streams.entity;

public record Transaction(
        String transactionId,
        String userId,
        double amount,
        String timestamp
) {
}
