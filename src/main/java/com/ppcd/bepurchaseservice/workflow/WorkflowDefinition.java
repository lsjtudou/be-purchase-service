package com.ppcd.bepurchaseservice.workflow;


import lombok.Data;

@Data
public class WorkflowDefinition {
    private String name;
    private String inputTopic;
    private String processorName;

}