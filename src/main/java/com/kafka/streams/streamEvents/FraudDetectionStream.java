package com.kafka.streams.streamEvents;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.streams.entity.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;


@Configuration
@EnableKafkaStreams
@Slf4j
public class FraudDetectionStream {

    /*
    1. Create bean
    Read a topic
    process filter
    write to destination
     */

    @Bean
    public KStream<String,String> fraudDetectStream(StreamsBuilder builder){

        //Step 1: Read messages from the input topic
        KStream<String,String> transactionsStream = builder.stream("transactions");

        //Step 2: Filter out transactions whose amt > 10k
        KStream<String,String> fraudTransactionStream = transactionsStream
                .filter(
                        (key,value) -> isSuspicious(value)
                        )
                .peek(
                        (key,value) -> {
                            log.warn("⚠️ FRAUD ALERT - transactionId={} , value={}",
                                    key, value);
                        }
                );

        //Step 3: Write the detected fraud transaction stream to an output topic
        fraudTransactionStream.to("fraud-alerts");

        return transactionsStream;
    }

    private boolean isSuspicious(String value){
        try{
            Transaction transaction = new ObjectMapper()
                    .readValue(value, Transaction.class);
            return transaction.amount() > 10000;
        }catch(Exception ex){
            return false;
        }
    }
}
