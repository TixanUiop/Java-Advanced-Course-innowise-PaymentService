package com.innowise.paymentservice.exception;

public class KafkaEventSendException extends RuntimeException {
  public KafkaEventSendException(String message) {
    super(message);
  }

  public KafkaEventSendException(String message, Throwable cause) {
    super(message, cause);
  }
}
