package com.ppcd.bepurchaseservice.processor;

import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

@Component
public class AccountApprovedProcessor extends BaseApprovedProcessor{
    @Override
    public String processorName() {
        return "AccountApproved";
    }
}
