package com.ppcd.bepurchaseservice.processor;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.pekko.kafka.ConsumerMessage.CommittableMessage;
import org.springframework.stereotype.Component;

@Component
public abstract class BaseApprovedProcessor implements StreamProcessor {


    @Override
    public void process(CommittableMessage<String, String> msg) {
        String key = msg.record().key();
        String value = msg.record().value();
        System.out.println(processorName() + "processor process " + key + " -> " + value);
    }
}