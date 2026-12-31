package com.banking.transactionservice.controller;

import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.service.TransactionService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1/transactions")
@Slf4j
@RequiredArgsConstructor
public class TransactionController {

    private final TransactionService transactionService;

    /**
     *
     * @param transactionRequest
     * @return
     */
    @PostMapping("/transfer")
    public ResponseEntity<TransactionResponse> transfer(@Valid
                                                        @RequestBody TransferRequest transactionRequest) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(transactionService.transfer(transactionRequest));
    }


    /**
     * Retrieves a transaction by its ID.
     * @param transactionId
     * @return
     */
    @GetMapping("/{transactionId}")
    public ResponseEntity<TransactionResponse> getTransaction(String transactionId) {
        return ResponseEntity.ok(transactionService.getTransaction(transactionId));
    }

    /**
     *
     * @param accountNumber
     * @return
     */
    @GetMapping("/account/{accountNumber}")
    public ResponseEntity<List<TransactionResponse>> getTransactionHistory(String accountNumber) {
        return ResponseEntity.ok(transactionService.getTransactionHistory(accountNumber));
    }


    @PostMapping("/{transactionId}/verify")
    public ResponseEntity<TransactionResponse> verifyOTP(@PathVariable String transactionId,
                                      @RequestParam String otp) {
        return ResponseEntity.ok(transactionService.verifyOTP(transactionId, otp));
    }

}
