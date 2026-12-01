package com.iedev.pdftoolkit.job.worker;

import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class ConversionWorkerScheduler {

    private final ConversionWorker conversionWorker;

    @Scheduled(fixedDelayString = "${pdf-toolkit.worker.poll-interval}")
    public void processNextJob() {
        conversionWorker.processNextJob();
    }
}