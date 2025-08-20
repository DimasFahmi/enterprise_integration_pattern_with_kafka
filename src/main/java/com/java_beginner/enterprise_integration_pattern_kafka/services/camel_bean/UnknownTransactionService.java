package com.java_beginner.enterprise_integration_pattern_kafka.services.camel_bean;

import org.apache.camel.Body;
import org.apache.camel.Exchange;
import org.springframework.stereotype.Service;

@Service("unknownTransactionService")
public class UnknownTransactionService {
    public void handle(@Body String body, Exchange exchange) {
        System.out.println("Unknown transaction type. Message: " + body);
    }
}