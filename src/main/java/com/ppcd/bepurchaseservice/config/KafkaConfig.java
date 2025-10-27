package com.ppcd.bepurchaseservice.config;


import com.ppcd.bepurchaseservice.workflow.WorkflowDefinition;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
@ConfigurationProperties(prefix = "kafka")
@Data
public class KafkaConfig {
    private String bootstrapServers;
    private String groupId;
    private List<WorkflowDefinition> workflows;

}