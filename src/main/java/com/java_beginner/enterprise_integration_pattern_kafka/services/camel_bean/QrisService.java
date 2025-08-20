package com.java_beginner.enterprise_integration_pattern_kafka.services.camel_bean;

import org.apache.camel.Body;
import org.springframework.stereotype.Service;

@Service("qrisService")
public class QrisService {
    public void processTransaction(@Body String body) {
        System.out.println("Processing QRIS transaction: " + body);
    }
}