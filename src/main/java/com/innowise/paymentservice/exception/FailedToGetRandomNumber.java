package com.innowise.paymentservice.exception;

public class FailedToGetRandomNumber extends RuntimeException {
    public FailedToGetRandomNumber(String message) {
        super(message);
    }
}
