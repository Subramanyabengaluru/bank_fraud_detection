package com.banking.paymentservice.service;

import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentOrderResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.PaymentStatus;
import com.banking.paymentservice.repository.PaymentRepository;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {

    private final PaymentRepository paymentRepository;

    private final KafkaTemplate<String,Object> kafkaTemplate;

    @Value("${razorpay.keyId}")
    private String keyId;

    @Value("${razorpay.keySecret}")
    private String keySecret;

    private static final String PAYMENT_COMPLETED_TOPIC = "payment.completed";

    private static final String PAYMENT_FAILED_TOPIC = "payment.failed";

    /**
     * Create RazorPay Order
     *
     * Flow
     * 1. Create order in razorpay
     * 2. Save payment record in DB
     * 3. Return order details to frontend
     * 4. Frontend show RazorPay checkout
     * 5. User pay's
     * 6. Then RazorPay call's webhook
     *
     * @param request
     * @return
     */
    public PaymentOrderResponse createPaymentOrder(@Valid CreatePaymentRequest request) throws RazorpayException {

        log.info("Creating payment order for account:{} amount:{}",
                request.getAccountNumber(), request.getAmount()
        );

        RazorpayClient razorPayClient = new RazorpayClient(keyId,keySecret);

        //Converted Amount
        int convertedAmount = request.getAmount()
                .multiply(BigDecimal.valueOf(100))
                .intValue();

        JSONObject orderRequest = new JSONObject();

        orderRequest.put("amount", convertedAmount);
        orderRequest.put("currency", "INR/USD");
        orderRequest.put("receipt", "rcpt_"+ System.currentTimeMillis()+UUID.randomUUID()
                                .toString()
                                .replace("-","")
                                .substring(0,10)
                        );

        Order razorpayOrder = razorPayClient.orders.create(orderRequest);

        log.info("Razorpay order created:{}",razorpayOrder.get("id").toString());


        //Save payment record
        Payment payment = new Payment();
        payment.setRazorpayOrderId(razorpayOrder.get("id").toString());
        payment.setAccountNumber(request.getAccountNumber());
        payment.setCurrency("USD/INR");
        payment.setStatus(PaymentStatus.CREATED);
        payment.setDescription(request.getDescription());

        Payment savedPayment = paymentRepository.save(payment);

        return new PaymentOrderResponse(
                savedPayment.getId(),
                razorpayOrder.get("id").toString(),
                request.getAmount(),
                "USD/INR",
                "CREATED",
                keyId
        );



    }

    public void handleWebhook(Map<String, Object> payload) {
        log.info("Received RazorPay webhook:{}",payload.get("event"));

        String event = payload.get("event").toString();

        if ("payment.captured".equals(event)){
            handlePaymentSuccess(payload);

        } else if ("payment.failed".equals(event)) {
            handlePaymentFailure(payload);

        } else {
            log.warn("Unhandled RazorPay webhook event:{}",event);

        }
    }


    private void handlePaymentSuccess(Map<String, Object> payload) {

        try{
            Map<String,Object> paymentData = extractPaymentData(payload);

            String orderId = paymentData.get("order_id").toString();
            String paymentId = paymentData.get("id").toString();

            Payment payment = paymentRepository.findByRazorpayOrderId(orderId).orElseThrow(
                    () -> new RuntimeException("Payment not found for RazorPay order ID: " + orderId)
            );

            payment.setRazorpayPaymentId(paymentId);
            payment.setStatus(PaymentStatus.COMPLETED);
            paymentRepository.save(payment);

            //publish payment completed event to kafka

            Map<String,Object> eventPayload = new HashMap<>();

            eventPayload.put("paymentId",payment.getId());
            eventPayload.put("accountNumber",payment.getAccountNumber());
            eventPayload.put("amount",paymentData.get("amount"));
            eventPayload.put("razorpayPaymentId",paymentId);

            kafkaTemplate.send(PAYMENT_COMPLETED_TOPIC,payment.getId(),eventPayload);
            log.info("Published payment.completed event for payment ID:{}",payment.getId());

        } catch (Exception e) {
            log.error("Error occurred while handling payment success", e);
        }
    }

    private void handlePaymentFailure(Map<String, Object> payload) {

        try{

            Map<String,Object> paymentData = extractPaymentData(payload);

            String orderId = paymentData.get("order_id").toString();

            Payment payment = paymentRepository.findByRazorpayOrderId(orderId).orElseThrow(
                    () -> new RuntimeException("Payment not found for RazorPay order ID: " + orderId)
            );

            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment Failed via RazorPay");
            paymentRepository.save(payment);

            //publish payment failed event to kafka

            Map<String,Object> eventPayload = new HashMap<>();

            eventPayload.put("paymentId",payment.getId());
            eventPayload.put("accountNumber",payment.getAccountNumber());
            eventPayload.put("amount",payment.getAmount());
            eventPayload.put("reason","Payment Failed via RazorPay");


            kafkaTemplate.send(PAYMENT_FAILED_TOPIC,payment.getId(),eventPayload);

            log.warn("Published payment.failed event for payment ID:{} with reason: {}",
                    payment.getId(),
                    "Payment Failed via RazorPay"
            );

        } catch (Exception e) {
            log.error("Error occurred while handling payment failure", e);
        }
    }

    private Map<String, Object> extractPaymentData(Map<String, Object> payload) {
        Map<String,Object> entity =(Map<String, Object>) payload.get("payload");

        Map<String,Object> paymentWrapper = (Map<String, Object>) entity.get("payment");

        return (Map<String, Object>) paymentWrapper.get("entity");
    }

}
