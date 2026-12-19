package com.iedev.pdftoolkit.converter;

import com.iedev.pdftoolkit.converter.exception.InvalidFileException;
import com.iedev.pdftoolkit.converter.exception.InvalidImageException;
import com.iedev.pdftoolkit.converter.zip.ZipExtractionResult;
import com.iedev.pdftoolkit.converter.zip.ZipExtractor;
import com.iedev.pdftoolkit.job.worker.exception.PermanentProcessingException;
import com.iedev.pdftoolkit.kafka.event.SkippedFile;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.MalformedInputException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

@Service
@RequiredArgsConstructor
public class FileConversionService {

    private final FileTypeResolver fileTypeResolver;
    private final ConverterRegistry converterRegistry;
    private final ZipExtractor zipExtractor;

    public ConversionResult convert(
            String fileName,
            Path source,
            Path destination,
            String bucket,
            String outputObjectKey
    ) throws IOException {

        FileType fileType;

        try {
            fileType = fileTypeResolver.resolve(fileName);
        } catch (InvalidFileException exception) {
            throw new PermanentProcessingException(exception.getMessage(), exception);
        }

        if (fileType == FileType.ZIP) {
            return convertZip(source, destination, bucket, outputObjectKey);
        }

        FileConverter converter = converterRegistry.getConverter(fileType);
        try {
            converter.convert(source, destination);
        } catch (InvalidImageException exception) {
            throw new PermanentProcessingException(exception.getMessage(), exception);
        } catch (MalformedInputException exception) {
            throw new PermanentProcessingException("Проблемная кодирока файла", exception);
        }

        return new ConversionResult(
                new ConvertedFileResult(
                        destination,
                        bucket,
                        outputObjectKey,
                        destination.getFileName().toString()
                ),
                List.of()
        );
    }

    private ConversionResult convertZip(
            Path source,
            Path destination,
            String bucket,
            String outputObjectKey
    ) throws IOException {
        Path workingDirectory = destination.toAbsolutePath().getParent();
        Path extractionDirectory = workingDirectory.resolve("zip-extracted");
        Path convertedDirectory = workingDirectory.resolve("zip-converted");

        Files.createDirectories(extractionDirectory);
        Files.createDirectories(convertedDirectory);

        ZipExtractionResult extractionResult = zipExtractor.extract(source, extractionDirectory);

        List<ConvertedFileResult> convertedFiles = new ArrayList<>();
        List<SkippedFile> skippedFiles = new ArrayList<>(extractionResult.skippedFiles());
        Set<String> usedOutputPaths = new HashSet<>();

        String outputPrefix = outputObjectKey.substring(0, outputObjectKey.lastIndexOf('/') + 1);

        for (Path extractedFile : extractionResult.extractedFiles()) {

            Path relativePath = extractionDirectory.relativize(extractedFile);

            String relativeFileName = relativePath.toString().replace('\\', '/');

            try {
                FileType fileType = fileTypeResolver.resolve(relativeFileName);

                if (fileType == FileType.ZIP) {
                    throw new InvalidFileException("Nested ZIP was not fully extracted");
                }

                FileConverter converter = converterRegistry.getConverter(fileType);

                Path relativePdfPath = resolveUniquePdfPath(
                        relativePath,
                        convertedDirectory,
                        usedOutputPaths
                );

                String pdfFileName = relativePdfPath.getFileName().toString();

                Path pdfPath = convertedDirectory.resolve(relativePdfPath);

                Files.createDirectories(pdfPath.getParent());

                try {
                    converter.convert(extractedFile, pdfPath);
                    usedOutputPaths.add(relativePdfPath.toString()
                            .replace('\\', '/')
                            .toLowerCase(Locale.ROOT));
                } catch (InvalidImageException | MalformedInputException exception) {
                    Files.deleteIfExists(pdfPath);

                    skippedFiles.add(new SkippedFile(
                            relativeFileName,
                            exception.getMessage()
                    ));
                    continue;
                }

                String pdfObjectKey = outputPrefix
                                      + relativePdfPath.toString().replace('\\', '/');

                convertedFiles.add(new ConvertedFileResult(
                        pdfPath,
                        bucket,
                        pdfObjectKey,
                        pdfFileName
                ));

            } catch (InvalidFileException exception) {
                skippedFiles.add(new SkippedFile(
                        relativeFileName,
                        exception.getMessage()
                ));
            }
        }

        if (convertedFiles.isEmpty()) {
            throw new PermanentProcessingException(
                    "ZIP archive does not contain any successfully converted files"
            );
        }

        Path resultZip = destination.resolveSibling(
                destination.getFileName().toString()
                        .replaceFirst("(?i)\\.pdf$", ".zip")
        );

        createResultZip(
                resultZip,
                convertedDirectory,
                convertedFiles,
                skippedFiles
        );

        return new ConversionResult(
                new ConvertedFileResult(
                        resultZip,
                        bucket,
                        outputObjectKey.replaceFirst("(?i)\\.pdf$", ".zip"),
                        resultZip.getFileName().toString()
                ),
                skippedFiles
        );
    }

    private Path resolveUniquePdfPath(
            Path relativePath,
            Path convertedDirectory,
            Set<String> usedOutputPaths
    ) {
        String originalFileName = relativePath.getFileName().toString();
        String baseName = originalFileName.replaceFirst("(?i)\\.[^.]+$", "");

        int suffix = 1;

        while (true) {
            String pdfFileName = suffix == 1
                    ? baseName + ".pdf"
                    : baseName + "-" + suffix + ".pdf";

            Path candidate = relativePath.resolveSibling(pdfFileName);

            String normalizedPath = candidate.toString()
                    .replace('\\', '/')
                    .toLowerCase(Locale.ROOT);

            if (!usedOutputPaths.contains(normalizedPath)
                && !Files.exists(convertedDirectory.resolve(candidate))) {
                return candidate;
            }

            suffix++;
        }
    }

    /**
     * Собирает успешно сконвертированные PDF-файлы и информацию о пропущенных
     * файлах в единый ZIP-архив.
     *
     * <p>Относительная структура каталогов исходного архива сохраняется.
     * Если при обработке были пропущенные файлы, в архив добавляется
     * {@code skipped-files.txt} с их именами и причинами пропуска.</p>
     *
     * @param destination путь к создаваемому ZIP-архиву
     * @param convertedDirectory каталог с успешно сконвертированными PDF-файлами
     * @param convertedFiles список успешно сконвертированных файлов
     * @param skippedFiles список пропущенных файлов
     * @throws IOException если произошла ошибка при создании ZIP-архива
     */
    private void createResultZip(
            Path destination,
            Path convertedDirectory,
            List<ConvertedFileResult> convertedFiles,
            List<SkippedFile> skippedFiles
    ) throws IOException {

        try (ZipOutputStream zipOutputStream = new ZipOutputStream(
                Files.newOutputStream(destination),
                StandardCharsets.UTF_8
        )) {
            byte[] buffer = new byte[8192];

            for (ConvertedFileResult convertedFile : convertedFiles) {
                Path relativePath = convertedDirectory.relativize(
                        convertedFile.path()
                );

                String entryName = relativePath.toString().replace('\\', '/');

                zipOutputStream.putNextEntry(new ZipEntry(entryName));

                try (var inputStream = Files.newInputStream(convertedFile.path())) {
                    int bytesRead;

                    while ((bytesRead = inputStream.read(buffer)) != -1) {
                        zipOutputStream.write(buffer, 0, bytesRead);
                    }
                }

                zipOutputStream.closeEntry();
            }

            if (!skippedFiles.isEmpty()) {
                zipOutputStream.putNextEntry(new ZipEntry("skipped-files.txt"));

                BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(
                                zipOutputStream,
                                StandardCharsets.UTF_8
                        )
                );

                for (SkippedFile skippedFile : skippedFiles) {
                    writer.write(skippedFile.fileName());
                    writer.write(" — ");
                    writer.write(skippedFile.reason());
                    writer.newLine();
                }

                writer.flush();
                zipOutputStream.closeEntry();
            }
        }
    }
}