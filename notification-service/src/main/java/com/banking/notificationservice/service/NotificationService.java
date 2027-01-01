package com.banking.notificationservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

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

    private void sendAlert(String accountNumber, String transactionVerificationRequired, String format) {

    }
}
