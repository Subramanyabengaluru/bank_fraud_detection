package com.banking.accountservice.service;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AccountType;
import com.banking.accountservice.repository.AccountRepository;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.security.SecureRandom;
import org.springframework.transaction.annotation.Transactional;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {

    private final AccountRepository accountRepository;
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();


    public AccountResponse createAccount(@Valid CreateAccountRequest request) {
        log.info("Creating account for request: {}", request);

        // Implement the logic to create an account and return the response
        if (accountRepository.existsByEmail(request.getEmail())){
            throw new RuntimeException("Account already exists for this email : "+request.getEmail());
        }

        Account account = Account.builder().
                accountHolderName(request.getAccountHolderName()).
                email(request.getEmail()).
                phone(request.getPhone()).
                accountType(request.getAccountType()).
                status(AccountStatus.ACTIVE).
                balance(request.getInitialDeposit()).
                accountNumber(generatedAccountNumber()).
                dailyTransactionLimit(request.getAccountType() == AccountType.SAVINGS ? new BigDecimal("10000") : new BigDecimal("50000")).
                monthlyTransactionLimit(request.getAccountType() == AccountType.SAVINGS ? new BigDecimal("100000") : new BigDecimal("500000")).
                build();

        Account savedAccount = accountRepository.save(account);

        log.info("Account created successfully with account number: {}", savedAccount.getAccountNumber());

        return mapToResponse(savedAccount);
    }

    /**
     * Generate 12 digit unique number
     * @return
     */
    private String generatedAccountNumber() {
        String accountNumber;

        do{
            long number = SECURE_RANDOM.nextLong(1_000_000_000L);
            accountNumber = String.format("%012d",number);
        }while(accountRepository.existsByAccountNumber(accountNumber));

        return accountNumber;
    }

    /**
     * Get Account details by account number
     * @param accountNumber
     * @return
     */
    public AccountResponse getAccount(String accountNumber) {
        return mapToResponse(findAccount(accountNumber));
    }

    /**
     * Get balance by account number
     * @param accountNumber
     * @return
     */
    public BigDecimal getBalance(String accountNumber) {
        return findAccount(accountNumber).getBalance();
    }

    /**
     * BLOCK account - called by Fraud detection service via kafka
     * @param accountNumber
     */
    @Transactional
    public void blockAccount(String accountNumber) {
        log.info("Blocking account with account number: {}", accountNumber);
        Account account = findAccount(accountNumber);
        account.setStatus(AccountStatus.BLOCKED);
        accountRepository.save(account);
        log.info("Account with account number: {} has been blocked successfully", accountNumber);
    }

    /**
     * Deduct balance from sender account -> Called by transaction service
     * @param accountNumber
     * @param amount
     */
    @Transactional
    public void deductBalance(String accountNumber, BigDecimal amount) {
        log.info("Deducting amount: {} from account number: {}", amount, accountNumber);
        validateAmount(amount);
        Account account = findAccount(accountNumber);
        ensureActive(account);

        if (account.getBalance().compareTo(amount) < 0) {
            throw new RuntimeException("Insufficient balance in account: " + accountNumber);
        }

        account.setBalance(account.getBalance().subtract(amount));
        accountRepository.save(account);
        log.info("Amount: {} has been deducted from account number: {} successfully", amount, accountNumber);
    }

    /**
     * Credit balance
     * Called by transaction service via Kafka when transfer is successful.
     * @param accountNumber
     * @param amount
     */
    @Transactional
    public void creditBalance(String accountNumber, BigDecimal amount) {
        log.info("Crediting amount: {} to account number: {}", amount, accountNumber);
        validateAmount(amount);
        Account account = findAccount(accountNumber);
        ensureActive(account);
        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);
        log.info("Amount: {} has been credited to account number: {} successfully", amount, accountNumber);
    }


    //----------------------------------------------------Helper methods-------------------------------//

    private Account findAccount(String accountNumber) {
        return accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found: " + accountNumber));
    }

    private static void validateAmount(BigDecimal amount) {
        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Amount must be greater than zero");
        }
    }

    private static void ensureActive(Account account) {
        if (account.getStatus() != AccountStatus.ACTIVE) {
            throw new RuntimeException("Account is not active: " + account.getAccountNumber());
        }
    }

    private static AccountResponse mapToResponse(Account account) {
        return AccountResponse.builder()
                .id(account.getId())
                .accountNumber(account.getAccountNumber())
                .accountHolderName(account.getAccountHolderName())
                .email(account.getEmail())
                .phone(account.getPhone())
                .accountType(account.getAccountType())
                .status(account.getStatus())
                .balance(account.getBalance())
                .dailyTransactionLimit(account.getDailyTransactionLimit())
                .createdAt(account.getCreatedAt())
                .build();
    }
}
