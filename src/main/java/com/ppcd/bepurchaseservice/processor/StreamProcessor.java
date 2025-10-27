package com.ppcd.bepurchaseservice.processor;

import org.apache.pekko.kafka.ConsumerMessage.CommittableMessage;

public interface StreamProcessor {
    String processorName();
    void process(CommittableMessage<String, String> message);
}
