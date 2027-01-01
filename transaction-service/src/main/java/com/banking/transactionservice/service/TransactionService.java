package com.banking.transactionservice.service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.entity.TransactionType;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.repository.TransactionRepository;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionRepository transactionRepository;

    private final AccountServiceClient accountServiceClient;

    private final KafkaTemplate<String,Object> kafkaTemplate;

    private final RedisTemplate<String, String> redisTemplate;

    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";

    private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";

    private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refund";

    private static final String FRAUD_DETECTED_TOPIC = "transaction.detected";

    /**
     *  SAGA step 1 : Initiate the transaction
     *  Deducts from sender's account via Kafka
     *  Saves transaction as PROCESSING
     *  Publishes to transaction. Initiated topic FOR fraud check
     *  Returns
     *
     * @param request
     * @return
     */
    public TransactionResponse transfer(@Valid TransferRequest request) {
        log.info("Initiating transfer from {} to {} for amount {}",
                request.getSenderAccountNumber(),
                request.getReceiverAccountNumber(),
                request.getAmount());


        // SAGA STEP 1 : Deduct from sender
        accountServiceClient.deductBalance(
                request.getSenderAccountNumber(),
                request.getAmount()
        );

        Transaction transaction = new Transaction();
        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setAmount(request.getAmount());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setDescription(request.getDescription());
        transaction.setReferenceNumber(UUID.randomUUID().toString());

        Transaction savedTransaction = transactionRepository.save(transaction);

        log.info("Transaction {} saved with status PROCESSING", savedTransaction.getId());

        //Publish initiated event to Kafka
        TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                savedTransaction.getId(),
                savedTransaction.getSenderAccountNumber(),
                savedTransaction.getReceiverAccountNumber(),
                savedTransaction.getAmount(),
                savedTransaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId(),event);
        log.info("Published TransactionInitiatedEvent for transaction {}", savedTransaction.getId());

        return mapToResponse(savedTransaction);

    }

    public TransactionResponse getTransaction(String transactionId) {

        return mapToResponse(transactionRepository.findById(transactionId).orElseThrow(
                ()-> new RuntimeException("Transaction not found"))
        );
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber) {

        return transactionRepository.findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    public TransactionResponse verifyOTP(String transactionId, String otp) {
        log.info("Verifying OTP for transaction ID: {} ", transactionId);

        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found with ID: " + transactionId)
                );

        String otpKey = "verification:otp"+transactionId;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        if (storedOtp == null) {
            log.warn("OTP has expired or is invalid for transaction ID: {}", transactionId);
            compensateTransaction(transaction,"OTP expired - transaction cancelled and amoount refunded");

            return mapToResponse(transaction);
        }

        if (!storedOtp.equals(otp)) {
            log.warn("Invalid OTP provided for transaction ID: {}", transactionId);
            redisTemplate.delete(otpKey); // Invalidate the OTP after a failed attempt
            blockAccountAndCompensate(transaction,
                    "Wrong OTP entered - transaction Cancelled ,"+
                    "account blocked for security purpose");

            return mapToResponse(transaction);
        }

        //Correct OTP -> Complete the transaction
        log.info("OTP verified successfully for transaction ID: {}. Completing transaction.", transactionId);
        redisTemplate.delete(otpKey); // Invalidate the OTP after successful verification

        // Complete the transaction logic here
        completeTransaction(transaction);

        return mapToResponse(transaction);

    }



    //----------------------------HELPER Methods-----------------------------------------------------//



    private void compensateTransaction(Transaction transaction, String reason) {
        log.warn("Compensating transaction ID: {} due to reason: {}", transaction.getId(), reason);

        // Refund the amount to sender's account
        // credit money back to sender synchronously
        accountServiceClient.creditBalance(
                transaction.getSenderAccountNumber(),
                transaction.getAmount()
        );

        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason + " SAGA Compensating executed, amount refund at "+ LocalDateTime.now());

        transactionRepository.save(transaction);

        //PUBLISH refund event - Notification service will alert user
        Map<String, Object> refundEvent = new HashMap<>();

        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        refundEvent.put("reason", reason);

        kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), refundEvent);
        log.info("SAGA COMPENSATION complete -{} refunded to {}",transaction.getAmount(),transaction.getSenderAccountNumber());
    }

    private void blockAccountAndCompensate(Transaction transaction, String reason) {

        //Publish fraud detected -> Account service will block account
        Map<String,Object> fraudEvent = new HashMap<>();
        fraudEvent.put("accountNumber",transaction.getSenderAccountNumber());
        fraudEvent.put("transactionId",transaction.getId());

        kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), fraudEvent);
        log.warn("Fraud detected for transaction ID: {}. Blocking account: {} and compensating transaction.",
                transaction.getId(),
                transaction.getSenderAccountNumber()
        );

        //SAGA COMPENSATION - refund sender
        compensateTransaction(transaction,reason);
    }

    private void completeTransaction(Transaction transaction) {
        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(transaction);

        //Publish transaction completed event to Kafka
        TransactionCompletedEvent completedEvent = new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), completedEvent);

        log.info("Transaction ID: {} completed successfully. Published TransactionCompletedEvent.",
                transaction.getId());

    }

    public void processCleanResult(String transactionId) {
        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found with ID: " + transactionId)
                );

        if (transaction.getStatus()!= TransactionStatus.PROCESSING){
            log.warn("Transaction with ID: {} is not in PROCESSING state. Current state: {}. Skipping clean result processing.",
                    transactionId,
                    transaction.getStatus()
            );
            return;
        }

        completeTransaction(transaction);
    }


    private TransactionResponse mapToResponse(Transaction transaction) {
        // Implementation for mapping transaction to response
        TransactionResponse response = new TransactionResponse();

        response.setId(transaction.getId());
        response.setSenderAccountNumber(transaction.getSenderAccountNumber());
        response.setReceiverAccountNumber(transaction.getReceiverAccountNumber());
        response.setAmount(transaction.getAmount());
        response.setStatus(transaction.getStatus());
        response.setDescription(transaction.getDescription());
        response.setReferenceNumber(transaction.getReferenceNumber());
        response.setCreatedAt(transaction.getCreatedAt());
        response.setCompletedAt(transaction.getCompletedAt());

        return response;
    }
}
