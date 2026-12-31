package com.banking.fraud_detection_service.service;

import com.banking.fraud_detection_service.client.AccountServiceClient;
import com.banking.fraud_detection_service.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;


@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;

    private final KafkaTemplate<String,Object> kafkaTemplate;

    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";

    public void checkTransaction(Map<String, Object> payload){
        String transacionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());

        //fetch real balance from Account Service
        BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);

        log.info("Transaction ID : {} , Sender Account Number : {} , Transaction Amount : {} , Sender Balance : {}",
                transacionId, accountNumber, amount, senderBalance);


        FraudCheckResult result = performFraudChecks(accountNumber,amount,senderBalance);

        if(result.isFraud()) {
            log.info("Potential fraud detected for transaction ID: {} in account : {} the reason is: {}",
                    transacionId,
                    accountNumber,
                    result.getReason()
            );

            Map<String,Object> verificationEvent = new HashMap<>();

            verificationEvent.put("transactionId", transacionId);
            verificationEvent.put("accountNumber", accountNumber);
            verificationEvent.put("amount", amount);
            verificationEvent.put("reason", result.getReason());

            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transacionId,verificationEvent);

        }
        else {
            log.info("Transaction ID : {} in account : {} passed fraud checks successfully", transacionId, accountNumber);

            Map<String,Object> transactionCleanEvent = new HashMap<>();

            transactionCleanEvent.put("transactionId", transacionId);
            transactionCleanEvent.put("isFraud", false);
            transactionCleanEvent.put("reason", "Transaction passed fraud checks successfully");

            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transacionId, transactionCleanEvent);
        }

    }

    private FraudCheckResult performFraudChecks(String accountNumber, BigDecimal amount, BigDecimal senderBalance) {
        // Pattern 1 : If user is making too many transactions in a short period of time, flag it as potential fraud

        if (isVelocityExceeded(accountNumber)) {
            return new FraudCheckResult(true, "High transaction velocity detected");
        }
        return new FraudCheckResult(false, "No fraud detected");
    }
}

