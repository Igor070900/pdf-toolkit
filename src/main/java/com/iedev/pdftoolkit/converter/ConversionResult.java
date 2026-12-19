package com.iedev.pdftoolkit.converter;

import com.iedev.pdftoolkit.kafka.event.SkippedFile;

import java.util.List;

/**
 * Результат конвертации входного файла.
 *
 * @param result итоговый объект, подготовленный для загрузки в S3
 * @param skippedFiles список файлов, пропущенных при обработке ZIP
 */
public record ConversionResult(
        ConvertedFileResult result,
        List<SkippedFile> skippedFiles
) {

    public ConversionResult {
        skippedFiles = List.copyOf(skippedFiles);
    }
}