package com.iedev.pdftoolkit.outbox.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxScheduler {

    private final OutboxPublisher outboxPublisher;

    @Scheduled(fixedDelayString = "${pdf-toolkit.outbox.poll-interval}")
    public void publishOutboxEvents() {
        log.debug("Starting scheduled outbox publishing");
        outboxPublisher.publishBatch();
    }
}