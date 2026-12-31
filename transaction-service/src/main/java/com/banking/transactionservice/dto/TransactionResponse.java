package com.banking.transactionservice.dto;

import com.banking.transactionservice.entity.TransactionStatus;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
public class TransactionResponse {

    private String id;

    private String senderAccountNumber;

    private String receiverAccountNumber;

    private BigDecimal amount;

    private TransactionStatus status;

    private String description;

    private String referenceNumber;

    private LocalDateTime createdAt;

    private LocalDateTime completedAt;
}
