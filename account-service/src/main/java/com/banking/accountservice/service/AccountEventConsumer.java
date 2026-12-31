package com.banking.accountservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Objects;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountEventConsumer {

    private final AccountService accountService;

    /**
     * Consume transaction.completed event from Kafka
     *
     * No fraud detected -> We are crediting to receiver's account
     * @param payload
     */

    @KafkaListener(topics = "transaction.completed", groupId = "account-service-group")
    public void consumeTransactionCompleted(@Payload Map<String, Object> payload){

        try{
            String receiverAccount =(String) payload.get("receiverAccountNumber");
            BigDecimal amount = new BigDecimal(payload.get("amount").toString());
            log.info("Received transaction.completed event for receiver account: {} with amount: {}", receiverAccount, amount);

            accountService.creditBalance(receiverAccount, amount);
        }
        catch (Exception e){
            log.error("Error while consuming transaction.completed event: {}", e.getMessage());
        }
    }

    /**
     * Consume fraud.detected event from Kafka
     * Blocks the flagged account.
     * @param payload
     */
    @KafkaListener(topics = "fraud.detected", groupId = "account-service-group")
    public void consumeFraudDetected(@Payload Map<String,Object> payload){

        try{

            String flaggedAccount = (String) payload.get("flaggedAccountNumber");
            log.info("Received fraud.detected event with payload: {}", payload);

            accountService.blockAccount(flaggedAccount);
        } catch (Exception e) {
            log.error("Error while consuming fraud.detected event: {}", e.getMessage());
        }
    }
}
