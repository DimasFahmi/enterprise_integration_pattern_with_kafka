package com.java_beginner.enterprise_integration_pattern_kafka.services.interfacing;

public interface DatabaseInterface {
    boolean checkTransactionExists(String transactionId);
}
