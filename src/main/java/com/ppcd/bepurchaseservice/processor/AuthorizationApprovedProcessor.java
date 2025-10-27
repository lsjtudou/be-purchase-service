package com.ppcd.bepurchaseservice.processor;

import org.springframework.stereotype.Component;

@Component
public class AuthorizationApprovedProcessor extends BaseApprovedProcessor{
    @Override
    public String processorName() {
        return "AuthorizationApproved";
    }
}
