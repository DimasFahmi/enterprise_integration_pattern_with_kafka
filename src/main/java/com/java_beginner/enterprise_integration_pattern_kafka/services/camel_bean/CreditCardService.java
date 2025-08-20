package com.java_beginner.enterprise_integration_pattern_kafka.services.camel_bean;

import org.apache.camel.Body;
import org.springframework.stereotype.Service;

@Service("creditCardService")
public class CreditCardService {
    public void processTransaction(@Body String body) {
        System.out.println("Processing Credit Card transaction: " + body);
    }
}
