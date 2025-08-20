package com.java_beginner.enterprise_integration_pattern_kafka.services.implementation;

import org.springframework.stereotype.Service;

import com.java_beginner.enterprise_integration_pattern_kafka.services.interfacing.DatabaseInterface;

@Service
public class DatabaseInterfaceImplementation implements DatabaseInterface {

    @Override
    public boolean checkTransactionExists(String transactionId) {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'checkTransactionExists'");
    }
    
}
