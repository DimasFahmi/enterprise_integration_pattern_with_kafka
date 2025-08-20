package com.java_beginner.enterprise_integration_pattern_kafka.controller.route_controller;

import java.util.Base64;
import java.util.Map;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.java_beginner.enterprise_integration_pattern_kafka.services.interfacing.DatabaseInterface;

@Component
public class MessagingSystemRoute extends RouteBuilder {

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private DatabaseInterface databaseInterface;

    @Override
    public void configure() {
        from("kafka:messaging-system-topic?groupId=messaging-system-group")
                .log("Received from Kafka: ${body}");

        from("kafka:messaging-system-pipe-and-filter-topic?groupId=messaging-system-pipe-and-filter-group")
                // Filter 1: Decrypt (Base64 Decode)
                .filter(exchange -> {
                    try {
                        String encoded = exchange.getIn().getBody(String.class);
                        byte[] decodedBytes = Base64.getDecoder().decode(encoded);
                        String json = new String(decodedBytes);
                        exchange.getIn().setBody(json);
                        return true;
                    } catch (Exception e) {
                        return false;
                    }
                })

                // Filter 2: Auth Signature
                .filter(exchange -> {
                    try {
                        String json = exchange.getIn().getBody(String.class);
                        Map<String, Object> map = objectMapper.readValue(
                                json,
                                new TypeReference<Map<String, Object>>() {
                                });

                        String transactionId = String.valueOf(map.get("transactionId"));
                        String amount = String.valueOf(map.get("amount"));
                        String currency = String.valueOf(map.get("currency"));
                        String providedSignature = String.valueOf(map.get("signature"));

                        String dataToSign = transactionId + amount + currency;

                        // Misal kita punya kunci rahasia
                        String secretKey = "SECRET123";
                        String expectedSignature = org.apache.commons.codec.digest.DigestUtils
                                .md5Hex(dataToSign + secretKey);

                        return expectedSignature.equals(providedSignature);
                    } catch (Exception e) {
                        return false;
                    }
                })

                // Filter 3: Deduplication (Check DB)
                .filter(exchange -> {
                    String json = exchange.getIn().getBody(String.class);
                    try {
                        Map<?, ?> map = objectMapper.readValue(json, Map.class);
                        String transactionId = (String) map.get("transactionId");

                        // Cek DB (contoh dummy)
                        boolean exists = databaseInterface.checkTransactionExists(transactionId);
                        return !exists;
                    } catch (Exception e) {
                        return false;
                    }
                })

                .to("log:approvedTransaction?level=INFO");

        from("kafka:messaging-system-message-route-topic?groupId=messaging-system-message-route-group")
                .choice()
                    .when(header("TransactionType").isEqualTo("QRIS"))
                        .choice()
                            .when().jsonpath("$.transactionAmount[?(@ > 100000)]")
                                .to("bean:loyaltyPointService?method=addPoints")
                            .otherwise()
                                .to("bean:qrisService?method=processTransaction")
                        .end().endChoice()

                    .when(header("TransactionType").isEqualTo("CREDIT_CARD"))
                        .to("bean:creditCardService?method=processTransaction")

                    .when(header("TransactionType").isEqualTo("VIRTUAL_ACCOUNT"))
                        .to("bean:vaService?method=processTransaction")

                    .otherwise()
                        .to("bean:unknownTransactionService?method=handle")
                .end();

    }

}
