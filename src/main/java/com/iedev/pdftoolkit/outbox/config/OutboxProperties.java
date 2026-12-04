package com.iedev.pdftoolkit.outbox.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
@Getter
@Setter
@ConfigurationProperties(prefix = "pdf-toolkit.outbox")
public class OutboxProperties {

    private int batchSize = 50;

    private Duration pollInterval = Duration.ofSeconds(1);
    private Duration reservationDuration = Duration.ofMinutes(6);
    private Duration sendTimeout = Duration.ofSeconds(5);
}