package com.ppcd.bepurchaseservice.processor;

import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class StreamProcessorRegistry {

    private final Map<String, StreamProcessor> processors = new HashMap<>();

    public StreamProcessorRegistry(List<StreamProcessor> processorList) {
        for (StreamProcessor p : processorList) {
            processors.put(p.processorName().toLowerCase(), p);
        }
        System.out.println("Registered Processors: " + processors.keySet());
    }

    public StreamProcessor get(String name) {
        StreamProcessor p = processors.get(name.toLowerCase());
        if (p == null) throw new IllegalArgumentException("No processor found: " + name);
        return p;
    }
}
