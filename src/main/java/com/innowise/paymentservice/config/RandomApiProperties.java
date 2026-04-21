package com.innowise.paymentservice.config;


import jakarta.annotation.PostConstruct;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@ConfigurationProperties(prefix = "randoms.api")
public class RandomApiProperties {

    private String url;

    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }
}
