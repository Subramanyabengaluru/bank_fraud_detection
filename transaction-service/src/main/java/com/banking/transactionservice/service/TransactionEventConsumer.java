package com.banking.transactionservice.service;

import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private final TransactionService transactionService;

    private final TransactionRepository transactionRepository;

    private final RedisTemplate<String, String> redisTemplate;

    private final KafkaTemplate<String,Object> kafkaTemplate;

    private static final long OTP_EXPIRY_MINUTES=5;

    private static final String TRANSACTION_OTP_GENERATED_TOPIC = "transaction.otp.generated";

    /**
     * Consumed verification.required
     * generate otp and ask user to confirm
     * @param payload
     */
    @KafkaListener(topics = "verification.required", groupId = "transaction-service")
    public void consumerVerificationRequired(@Payload Map<String,Object> payload){

        try{
            String transactionId = payload.get("transactionId").toString();
            String accountNumber = payload.get("accountNumber").toString();
            String reason = payload.get("reason").toString();

            log.info("Received Verification Required Event with transaction ID : {} , accountNumber : {} , reason : {}",
                    transactionId,
                    accountNumber,
                    reason
            );

            Transaction transaction = transactionRepository.findById(transactionId)
                    .orElseThrow(() -> new RuntimeException("Transaction not found with ID: " + transactionId)
                    );

            if (transaction.getStatus()!= TransactionStatus.PROCESSING){
                log.warn("Transaction with ID: {} is not in PROCESSING state. Current state: {}. Skipping verification.",
                        transactionId,
                        transaction.getStatus()
                );
                return;
            }

            //Generate 6 digit OTP and send to user for verification
            String  otp = String.format("%06d",(int)(Math.random()*900000)+100000);

            //store otp in redis - which expires in 4 minutes
            String otpKey = "verification:otp"+transactionId;
            redisTemplate.opsForValue().set(otpKey,otp,OTP_EXPIRY_MINUTES, TimeUnit.MINUTES);

            //Update status
            transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
            transactionRepository.save(transaction);

            log.info("OTP generated for transaction ID: {} , OTP : {} , expires in {} minutes",
                    transactionId,
                    otp,
                    OTP_EXPIRY_MINUTES
            );

            //Notify User
            Map<String,Object> otpEvent = new HashMap<>();

            otpEvent.put("transactionId",transactionId);
            otpEvent.put("accountNumber",accountNumber);
            otpEvent.put("otp",otp);
            otpEvent.put("reason",reason);
            otpEvent.put("amount",payload.get("amount"));

            kafkaTemplate.send(TRANSACTION_OTP_GENERATED_TOPIC,transactionId,otpEvent);
            log.info("Published OTP generated event for transaction ID: {}",transactionId);



        } catch (Exception e) {
            log.error("Error processing verification required event: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "fraud.check.clean", groupId = "transaction-service")
    public void consumeFraudCheckCleanResult(
            @Payload Map<String,Object> payload){

        try{
            String transactionId = payload.get("transactionId").toString();
            transactionService.processCleanResult(transactionId);

        } catch (Exception e) {
            log.error("Error processing fraud check clean result event: {}", e.getMessage());
        }
    }
}
