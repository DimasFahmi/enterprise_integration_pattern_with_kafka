package com.java_beginner.enterprise_integration_pattern_kafka.services.camel_bean;

import org.apache.camel.Body;
import org.springframework.stereotype.Service;

@Service("vaService")
public class VaService {
    public void processTransaction(@Body String body) {
        System.out.println("Processing Virtual Account transaction: " + body);
    }
}
