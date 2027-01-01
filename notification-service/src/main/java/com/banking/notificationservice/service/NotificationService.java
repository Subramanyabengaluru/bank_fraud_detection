package com.banking.notificationservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.PathVariable;

import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated", groupId = "notification-service")
    public void consumeOtpGenerated(
            @Payload Map<String,Object> payload){

        try{
            String accountNumber = payload.get("accountNumber").toString();
            String otp = payload.get("otp").toString();
            String transactionId = payload.get("transactionId").toString();
            String amount = payload.get("amount").toString();
            String reason = payload.get("reason").toString();

            //Send Alert to USER
            sendAlert(accountNumber,
                    "TRANSACTION VERIFICATION REQUIRED",
                    String.format(
                            "Suspicious Activity detected on your account "+
                            "Reason: %s"+
                            "A transaction of %s is pending verification"+
                            "Your OTP is %s . Valid for 5 minutes"+
                            "If this wasn't you, then ignore this message"
                    )
            );

        } catch (Exception e) {
            log.error("Error while processing OTP generated event: {}", e.getMessage(), e);
        }

    }

    @KafkaListener(topics = "transaction.completed", groupId = "notification-service")
    public void consumeTransactionCompleted(
            @Payload Map<String,Object> payload){

        try {
            String senderAccount = payload.get("senderAccountNumber").toString();
            String receiverAccount = payload.get("receiverAccountNumber").toString();
            String amount = payload.get("amount").toString();

            //DEBIT ALERT
            sendAlert(senderAccount,
                    "DEBIT ALERT",
                    String.format(
                            "%s debit from account %s",
                            amount,senderAccount
                    ));

            //CREDIT ALERT
            sendAlert(receiverAccount,
                    "CREDIT ALERT",
                    String.format(
                            "%s debit from account %s",
                            amount,receiverAccount
                    ));

        }catch (Exception e){
            log.error("Error while processing transaction completed event: {}", e.getMessage(), e);
        }

    }

    @KafkaListener(topics = "fraud.detected", groupId = "notification-service")
    public void consumeFraudDetected(
            @Payload Map<String,Object> payload){

        try{

            String accountNumber = payload.get("flaggedAccountNumber").toString();
            String reason = payload.get("reason").toString();

            sendAlert(accountNumber,
                    "SUSPICIOUS ACTIVITY DETECTED",
                    String.format(
                            "Your account %s has been blocked "+
                            "Reason: %s "+
                            "Please contact bank immediately. ",
                            accountNumber,reason
                    ));

        } catch (Exception e) {
            log.error("Error while processing fraud detected event: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "transaction.refund", groupId = "notification-service")
    public void consumeTransactionRefundEvent(
            @Payload Map<String,Object> payload){

        try{
            String senderAccount = payload.get("senderAccountNumber").toString();
            String amount = payload.get("amount").toString();
            String reason = payload.get("reason").toString();

            sendAlert(senderAccount,
                    "TRANSACTION REFUNDED",
                    String.format(
                            "Your account %s has been credited with %s due to a refunded transaction. Reason: {}.",
                            senderAccount, amount, reason
                    ));

        } catch (Exception e) {
            log.error("Error while processing transaction refund event: {}", e.getMessage(), e);
        }
    }


    @KafkaListener(topics = "payment.completed", groupId = "notification-service")
    public void consumePaymentCompleted(
            @Payload Map<String,Object> payload){

        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = payload.get("amount").toString();

            sendAlert(accountNumber,
                    "PAYMENT COMPLETED",
                    String.format(
                            "Your payment of %s has been successfully completed from account %s. Razorpay ID is %s.",
                            amount, accountNumber,payload.get("razorpayPaymentId")
                    ));


        } catch (Exception e) {
            log.error("Error while processing payment completed event: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "payment.failed", groupId = "notification-service")
    public void consumePaymentFailed( @Payload Map<String,Object> payload){
        try {
            String accountNumber = payload.get("accountNumber").toString();
            String amount = payload.get("amount").toString();

            sendAlert(accountNumber,
                    "PAYMENT FAILED",
                    String.format(
                            "Your payment of %s has failed from account %s. Reason: %s.",
                            amount, accountNumber,payload.get("reason")
                    ));

        } catch (Exception e) {
            log.error("Error while processing payment failed event: {}", e.getMessage(), e);
        }

    }

    private void sendAlert(String accountNumber, String subject, String message) {

        log.info("-----------------------------------------------------");
        log.info("Account: {}", accountNumber);
        log.info("Subject: {}", subject);
        log.info("Message: {}", message);
        log.info("-----------------------------------------------------");
    }
}
