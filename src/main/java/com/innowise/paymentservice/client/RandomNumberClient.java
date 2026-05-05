package com.innowise.paymentservice.client;

import com.innowise.paymentservice.config.RandomApiProperties;
import com.innowise.paymentservice.exception.FailedToGetRandomNumber;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;

@Slf4j
@Service
@RequiredArgsConstructor
public class RandomNumberClient {

    private final WebClient webClient;
    private final RandomApiProperties properties;

    @Retryable(
            value = FailedToGetRandomNumber.class,
            maxAttempts = 3,
            backoff = @Backoff(delay = 1000, multiplier = 2)
    )
    public int getRandomNumber() {
        try {
            log.info("Calling random.org API: {}", properties.getUrl());

            String response = webClient.get()
                    .uri(properties.getUrl())
                    .retrieve()
                    .bodyToMono(String.class)
                    .block();

            int number = Integer.parseInt(response.trim());
            log.info("Random number received: {}", number);
            return number;

        } catch (Exception e) {
            log.error("Failed to get random number from API, attempt will be retried", e);
            throw new FailedToGetRandomNumber("Failed to get random number: " + e.getMessage());
        }
    }

    @Recover
    public int recover(FailedToGetRandomNumber ex) {
        log.warn("All retries exhausted for random.org API. Using fallback value: 50 (even -> SUCCESS)");
        return 50;
    }
}