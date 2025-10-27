package com.ppcd.bepurchaseservice.processor;

import org.apache.pekko.kafka.ConsumerMessage.CommittableMessage;
import org.springframework.stereotype.Component;

@Component
public class InitializeProcessor implements StreamProcessor {


    @Override
    public String processorName() {
        return "initialize";
    }

    @Override
    public void process(CommittableMessage<String, String> msg) {
        String key = msg.record().key();
        String value = msg.record().value();
        System.out.println("InitializeProcessor process " + key + " -> " + value);
    }
}

