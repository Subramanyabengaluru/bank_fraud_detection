package com.banking.fraud_detection_service.service;

import com.banking.fraud_detection_service.client.AccountServiceClient;
import com.banking.fraud_detection_service.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;


@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;

    private final KafkaTemplate<String,Object> kafkaTemplate;

    private final RedisTemplate<String, Object> redisTemplate;

    @Value("${fraud.max-transactions-per-minute}")
    private int maxTransactionsPerMinute;

    @Value("${fraud.suspicious-amount-multiplier}")
    private double suspiciousAmountMultiplier;

    @Value("${fraud.max-balance-percentage}")
    private double maxBalancePercentage;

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

    private FraudCheckResult performFraudChecks(String accountNumber,
                                                BigDecimal amount,
                                                BigDecimal senderBalance) {

        // Pattern 1 : If user is making too many transactions in a short period of time, flag it as potential fraud
        if (isVelocityExceeded(accountNumber)) {
            return new FraudCheckResult(true, "Too many transactions within a short period of time"+"- Velocity limit exceeded");
        }

        //Pattern 2 : If user is trying to transfer 90% of his balance is suspicious
        if(isAmountSuspicious(accountNumber,amount)){
            return new FraudCheckResult(true, "Transaction amount is suspicious"+"- Amount exceeds 3 times your average");
        }

        //Pattern 3 : Balance check

        if (senderBalance.compareTo(BigDecimal.ZERO)>0
                && isBalanceCheckFailed(senderBalance,amount)){
            return new FraudCheckResult(true, "Transaction amount exceeds available balance"+"- Balance check failed");
        }
        return new FraudCheckResult(false, "No fraud detected");
    }

    //----------------------------------HELPER METHODS-----------------------------------------------//

    /**
     *
     * @param accountNumber
     * @return
     */
    private boolean isVelocityExceeded(String accountNumber) {

        String key = "fraud:velocity"+accountNumber;
        Long count = (Long) redisTemplate.opsForValue().get(key);

        if (count!=null && count==1){
            redisTemplate.expire(key,60, TimeUnit.SECONDS);
        }

        log.info("Velocity check for account : {} , transaction count in last 60 seconds : {}",accountNumber,count);

        return count!=null && count>maxTransactionsPerMinute;
    }

    /**
     *
     * @param accountNumber
     * @param amount
     * @return
     */
    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        String avgKey = "fraud:av_amount"+accountNumber;
        String avgStr = (String) redisTemplate.opsForValue().get(avgKey);

        if (avgStr == null) {
            redisTemplate.opsForValue().set(avgKey,amount.toString());
            return false;
        }
        BigDecimal avgAmount = new BigDecimal(avgStr);
        BigDecimal threshold = avgAmount.multiply(new BigDecimal(String.valueOf(suspiciousAmountMultiplier)));

        BigDecimal newAvg = avgAmount.add(amount).divide(BigDecimal.valueOf(2),2, RoundingMode.HALF_UP);


        redisTemplate.opsForValue().set(avgKey,newAvg.toString());

        log.info("Amount check - amount:{} threshold:{} suspicious:{}",
                amount,threshold,amount.compareTo(threshold) > 0);

        return amount.compareTo(threshold) > 0;
    }


    /**
     *
     * @param senderBalance
     * @param amount
     * @return
     */
    private boolean isBalanceCheckFailed(BigDecimal senderBalance, BigDecimal amount) {

        BigDecimal maxAllowed = senderBalance.multiply(BigDecimal.valueOf(maxBalancePercentage));

        log.info("Balance check - amount:{} maxAllowed:{} suspicious:{}",
                amount,maxAllowed,amount.compareTo(maxAllowed) > 0);

        return amount.compareTo(maxAllowed) > 0;
    }

}

