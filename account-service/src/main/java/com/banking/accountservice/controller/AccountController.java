package com.banking.accountservice.controller;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.service.AccountService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/v1/accounts")
@Slf4j
@RequiredArgsConstructor
public class AccountController {

    private final AccountService accountService;

    /**
     * what are the basic end points required
     *
     * 1. create account
     * 2. get Account
     * 3. get Balance
     * 4. Block Account
     * 5. deduct balance
     * 6. credit balance (SAGA step)
     *   /                 \
     *  /                   \
     * credit receiver        credit sender (Refund)
     */


    /**
     * Create a new account based on the provided request data.
     * @param request
     * @return
     */
    @PostMapping
    public ResponseEntity<AccountResponse> createAccount(@RequestBody
                                                         @Valid
                                                         CreateAccountRequest request){
        AccountResponse response = accountService.createAccount(request);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(response);
    }

    /**
     * Get Account details by account number.
     * @param accountNumber
     * @return
     */
    @GetMapping("/{accountNumber}")
    public ResponseEntity<AccountResponse> getAccount(@PathVariable String accountNumber){
        AccountResponse response = accountService.getAccount(accountNumber);
        return ResponseEntity.status(HttpStatus.OK)
                .body(response);
    }


    /**
     * Get Account balance
     * @param accountNumber
     * @return
     */
    @GetMapping("/{accountNumber}/balance")
    public ResponseEntity<BigDecimal> getBalance(@PathVariable String accountNumber){
        BigDecimal response = accountService.getBalance(accountNumber);
        return ResponseEntity.status(HttpStatus.OK)
                .body(response);
    }

    /**
     * Block Account by account number
     * @param accountNumber
     * @return
     */
    @PutMapping("/{accountNumber}/block")
    public ResponseEntity<String> blockAccount(@PathVariable
                                               String accountNumber){
     accountService.blockAccount(accountNumber);
     return ResponseEntity.ok("Account Blocked Successfully");
    }

    /**
     *
     * SAGA step 1 - DEDUCT balance from sender account
     * Called by transaction service when transfer is initiated.
     *
     * @param accountNumber
     * @param amount
     * @return
     */
    @PutMapping("/{accountNumber}/deduct")
    public ResponseEntity<String> deductBalance(@PathVariable String accountNumber,
                                          @RequestParam BigDecimal amount) {
        accountService.deductBalance(accountNumber, amount);
        return ResponseEntity.ok("Balance Deducted Successfully");
    }

    /**
     *
     * SAGA step 4 - Compensating transaction endpoint
     * Called by transaction service in two scenarios
     *  1. Fraud detected -> refund sender(undo step 1)
     *  2. Transaction completed -> Credit receiver
     */

    @PutMapping("/{accountNumber}/credit")
    public ResponseEntity<String> creditBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount) {
        accountService.creditBalance(accountNumber, amount);
        return ResponseEntity.ok("Balance Credited Successfully");
    }

}
