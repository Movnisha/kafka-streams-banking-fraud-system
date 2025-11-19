package com.kafka.streams.serdes;

import org.apache.kafka.common.serialization.Serdes;
import com.kafka.streams.entity.Transaction;

public class TransactionSerde  extends Serdes.WrapperSerde<Transaction> {

    public TransactionSerde(){
        super(new TransactionSerializer(),new TransactionDeserializer());
    }
}