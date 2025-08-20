package com.java_beginner.enterprise_integration_pattern_kafka.services.camel_bean;

import org.apache.camel.Body;
import org.apache.camel.Header;
import org.springframework.stereotype.Service;

@Service("loyaltyPointService")
public class LoyaltyPointService {
    public void addPoints(@Body String body, @Header("TransactionType") String txType) {
        System.out.println("Adding loyalty points for " + txType + " transaction: " + body);
    }
}