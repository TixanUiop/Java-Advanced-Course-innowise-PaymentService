package com.innowise.paymentservice.unit;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.innowise.paymentservice.client.RandomNumberClient;
import com.innowise.paymentservice.config.RandomApiProperties;
import com.innowise.paymentservice.exception.FailedToGetRandomNumber;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RandomNumberClientTest {

    private WireMockServer wireMockServer;
    private RandomNumberClient randomNumberClient;

    @BeforeEach
    void setUp() {
        wireMockServer = new WireMockServer(9561);
        wireMockServer.start();

        RandomApiProperties properties = new RandomApiProperties();
        properties.setUrl("http://localhost:9561/random");

        WebClient webClient = WebClient.builder().build();
        randomNumberClient = new RandomNumberClient(webClient, properties);
    }

    @AfterEach
    void tearDown() {
        if (wireMockServer != null) {
            wireMockServer.stop();
        }
    }

    @Test
    void getRandomNumberShouldReturnNumberWhenApiReturnsValidNumber() {
        wireMockServer.stubFor(get(urlEqualTo("/random"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withBody("42")));

        int result = randomNumberClient.getRandomNumber();

        assertThat(result).isEqualTo(42);
        wireMockServer.verify(1, getRequestedFor(urlEqualTo("/random")));
    }


    @Test
    void getRandomNumberShouldThrowExceptionWhenApiReturnsInvalidNumber() {
        wireMockServer.stubFor(get(urlEqualTo("/random"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withBody("not a number")));

        assertThatThrownBy(() -> randomNumberClient.getRandomNumber())
                .isInstanceOf(FailedToGetRandomNumber.class)
                .hasMessageContaining("Failed to get random number");  // ← исправлено

        wireMockServer.verify(1, getRequestedFor(urlEqualTo("/random")));
    }

    @Test
    void getRandomNumberShouldReturnNumberWhenApiReturnsNumberWithWhitespace() {
        wireMockServer.stubFor(get(urlEqualTo("/random"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withBody("  42  ")));

        int result = randomNumberClient.getRandomNumber();

        assertThat(result).isEqualTo(42);
    }
}