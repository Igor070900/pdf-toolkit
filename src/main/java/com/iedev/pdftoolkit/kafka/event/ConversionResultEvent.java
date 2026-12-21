package com.iedev.pdftoolkit.kafka.event;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Событие с результатом конвертации файла.
 *
 * @param eventId уникальный идентификатор события
 * @param correlationId идентификатор исходного запроса конвертации
 * @param status итоговый статус конвертации
 * @param result итоговый объект в S3, если конвертация успешна
 * @param skippedFiles список пропущенных файлов при обработке ZIP
 * @param error информация об ошибке, если конвертация завершилась неудачно
 * @param completedAt время завершения конвертации
 */
public record ConversionResultEvent(
        UUID eventId,
        UUID correlationId,
        ConversionStatus status,
        ConvertedFile result,
        List<SkippedFile> skippedFiles,
        ErrorDetails error,
        OffsetDateTime completedAt
) {

    public ConversionResultEvent {
        skippedFiles = List.copyOf(skippedFiles);
    }

    /**
     * Информация об ошибке конвертации.
     *
     * @param code стабильный код ошибки
     * @param message техническое описание ошибки
     */
    public record ErrorDetails(String code, String message) {}
}