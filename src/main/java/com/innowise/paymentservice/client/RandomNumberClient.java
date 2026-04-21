package com.innowise.paymentservice.client;


import com.innowise.paymentservice.config.RandomApiProperties;
import com.innowise.paymentservice.exception.FailedToGetRandomNumber;
import com.innowise.paymentservice.exception.PaymentException;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;

@Service
@RequiredArgsConstructor
public class RandomNumberClient {

    private final WebClient webClient;

    private final RandomApiProperties properties;


    @Retryable (
            value = FailedToGetRandomNumber.class,
            maxAttempts = 3,
            backoff = @Backoff(delay = 1000)
    )
    public int getRandomNumber() {
        try {
            String response = webClient.get()
                    .uri(properties.getUrl())
                    .retrieve()
                    .bodyToMono(String.class)
                    .block();

            return Integer.parseInt(response.trim());

        } catch (Exception e) {
            throw new FailedToGetRandomNumber("Failed to get random number");
        }
    }

    @Recover
    public int recover(FailedToGetRandomNumber ex) {
        return 1;
    }

}
