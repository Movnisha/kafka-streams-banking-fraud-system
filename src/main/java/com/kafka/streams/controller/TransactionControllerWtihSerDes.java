package com.kafka.streams.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.streams.entity.Transaction;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.Random;

@RestController
@RequestMapping("/api/transactions/serdes")
public class TransactionControllerWtihSerDes {

    private final KafkaTemplate<String, Transaction> kafkaTemplate;
    private final ObjectMapper mapper = new ObjectMapper();

    public TransactionControllerWtihSerDes(KafkaTemplate<String, Transaction> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping
    public String sendTransactionWithSerDes() throws Exception {

        for (int i = 0; i < 50; i++) {
            String transactionId = "txn-" + System.currentTimeMillis() + "-" + i;
            double amount = 8000 + new Random().nextDouble() * (11000 - 8000);

            Transaction txn = new  Transaction(
                    transactionId,
                    "USER_" + i,
                    amount,
                    LocalDateTime.now().toString());

            kafkaTemplate.send("transactions",transactionId,txn);
        }

        return "✅ Transaction sent to Kafka!";
    }
}
