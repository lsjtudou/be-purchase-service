package com.ppcd.bepurchaseservice.workflow;

import com.ppcd.bepurchaseservice.config.KafkaConfig;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Component;

@Component
public class WorkflowRegistry {
    private final KafkaConfig kafkaConfig;
    private final WorkflowRunner runner;

    public WorkflowRegistry(KafkaConfig kafkaConfig, WorkflowRunner runner) {
        this.kafkaConfig = kafkaConfig;
        this.runner = runner;
    }

    @PostConstruct
    public void startAll() {
        kafkaConfig.getWorkflows().forEach(def ->
                runner.runWorkflow(def, kafkaConfig.getBootstrapServers(), kafkaConfig.getGroupId()));
    }
}