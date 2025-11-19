package com.kafka.streams.streamEvents;

import com.kafka.streams.entity.Transaction;
import com.kafka.streams.serdes.TransactionSerde;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JsonSerde;


@Configuration
@EnableKafkaStreams
@Slf4j
public class FraudDetectionStreamSerDes {

    @Bean
    public KStream<String,Transaction> fraudDetectStreamWithSerDes(StreamsBuilder builder){

        // var transactionSerde = new JsonSerde<>(Transaction.class);

        KStream<String, Transaction> stream =
                builder.stream("transactions", Consumed.with(Serdes.String(), new TransactionSerde()));

        stream
                .filter((key, tx) -> tx.amount() > 10000)
                .peek((key, tx) -> log.warn("⚠️ FRAUD ALERT for {}", tx))
                .to("fraud-alerts", Produced.with(Serdes.String(), new TransactionSerde()));

        return stream;
    }
}
