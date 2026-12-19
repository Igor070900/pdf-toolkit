package com.iedev.pdftoolkit.converter;

import com.iedev.pdftoolkit.converter.exception.InvalidFileException;
import com.iedev.pdftoolkit.converter.zip.ZipExtractionResult;
import com.iedev.pdftoolkit.converter.zip.ZipExtractor;
import com.iedev.pdftoolkit.job.worker.exception.PermanentProcessingException;
import com.iedev.pdftoolkit.kafka.event.SkippedFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.nio.charset.MalformedInputException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.zip.ZipFile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FileConversionServiceTest {

    @Mock
    private FileTypeResolver fileTypeResolver;

    @Mock
    private ConverterRegistry converterRegistry;

    @Mock
    private ZipExtractor zipExtractor;

    @Mock
    private FileConverter fileConverter;

    @TempDir
    Path tempDir;

    private FileConversionService fileConversionService;

    @BeforeEach
    void setUp() {
        fileConversionService = new FileConversionService(
                fileTypeResolver,
                converterRegistry,
                zipExtractor
        );
    }

    @Test
    void shouldConvertAllSupportedFilesFromZip() throws IOException {
        Path source = tempDir.resolve("archive.zip");
        Path destination = tempDir.resolve("archive.pdf");

        Path extractionDirectory = tempDir.resolve("zip-extracted");
        Path textFile = extractionDirectory.resolve("documents/report.txt");
        Path imageFile = extractionDirectory.resolve("images/photo.png");

        Files.createDirectories(textFile.getParent());
        Files.createDirectories(imageFile.getParent());

        Files.writeString(textFile, "Report");
        Files.write(imageFile, new byte[]{1, 2, 3});

        when(fileTypeResolver.resolve("archive.zip")).thenReturn(FileType.ZIP);
        when(zipExtractor.extract(eq(source), any(Path.class)))
                .thenReturn(new ZipExtractionResult(
                        List.of(textFile, imageFile),
                        List.of()
                ));

        when(fileTypeResolver.resolve("documents/report.txt")).thenReturn(FileType.TXT);
        when(fileTypeResolver.resolve("images/photo.png")).thenReturn(FileType.PNG);

        when(converterRegistry.getConverter(FileType.TXT)).thenReturn(fileConverter);
        when(converterRegistry.getConverter(FileType.PNG)).thenReturn(fileConverter);

        mockSuccessfulConversion(fileConverter);

        ConversionResult result = convertZip(source, destination);

        assertEquals("pdf-bucket", result.result().bucket());
        assertEquals(
                "converted/job-123/archive.zip",
                result.result().objectKey()
        );
        assertEquals("archive.zip", result.result().fileName());
        assertTrue(result.skippedFiles().isEmpty());

        try (ZipFile zipFile = new ZipFile(result.result().path().toFile())) {
            assertTrue(zipFile.getEntry("documents/report.pdf") != null);
            assertTrue(zipFile.getEntry("images/photo.pdf") != null);
            assertEquals(2, zipFile.size());
        }

        verify(fileConverter, times(2))
                .convert(any(Path.class), any(Path.class));
    }

    @Test
    void shouldSkipFileWhenConversionFailsAndContinueProcessing() throws IOException {
        Path source = tempDir.resolve("archive.zip");
        Path destination = tempDir.resolve("archive.pdf");

        Path extractionDirectory = tempDir.resolve("zip-extracted");
        Path firstFile = extractionDirectory.resolve("documents/broken.txt");
        Path secondFile = extractionDirectory.resolve("documents/report.txt");

        Files.createDirectories(firstFile.getParent());
        Files.writeString(firstFile, "Broken");
        Files.writeString(secondFile, "Report");

        when(fileTypeResolver.resolve("archive.zip")).thenReturn(FileType.ZIP);
        when(zipExtractor.extract(eq(source), any(Path.class)))
                .thenReturn(new ZipExtractionResult(
                        List.of(firstFile, secondFile),
                        List.of()
                ));

        when(fileTypeResolver.resolve("documents/broken.txt")).thenReturn(FileType.TXT);
        when(fileTypeResolver.resolve("documents/report.txt")).thenReturn(FileType.TXT);
        when(converterRegistry.getConverter(FileType.TXT)).thenReturn(fileConverter);

        doAnswer(invocation -> {
            Path input = invocation.getArgument(0);

            if (input.equals(firstFile)) {
                throw new MalformedInputException(1);
            }

            createOutput(invocation.getArgument(1));
            return null;
        }).when(fileConverter).convert(any(Path.class), any(Path.class));

        ConversionResult result = convertZip(source, destination);

        assertEquals(1, result.skippedFiles().size());
        assertEquals(
                "documents/broken.txt",
                result.skippedFiles().getFirst().fileName()
        );

        try (ZipFile zipFile = new ZipFile(result.result().path().toFile())) {
            assertTrue(zipFile.getEntry("documents/report.pdf") != null);

            String skippedContent = readZipEntry(zipFile, "skipped-files.txt");
            assertEquals(
                    "documents/broken.txt — Проблемная кодирока файла"
                    + System.lineSeparator(),
                    skippedContent
            );
        }

        verify(fileConverter, times(2))
                .convert(any(Path.class), any(Path.class));
    }

    @Test
    void shouldSkipUnsupportedFileAndContinueProcessing() throws IOException {
        Path source = tempDir.resolve("archive.zip");
        Path destination = tempDir.resolve("archive.pdf");

        Path extractionDirectory = tempDir.resolve("zip-extracted");
        Path unsupportedFile = extractionDirectory.resolve("documents/data.xyz");
        Path supportedFile = extractionDirectory.resolve("documents/report.txt");

        Files.createDirectories(unsupportedFile.getParent());
        Files.writeString(unsupportedFile, "Unsupported");
        Files.writeString(supportedFile, "Report");

        when(fileTypeResolver.resolve("archive.zip")).thenReturn(FileType.ZIP);
        when(zipExtractor.extract(eq(source), any(Path.class)))
                .thenReturn(new ZipExtractionResult(
                        List.of(unsupportedFile, supportedFile),
                        List.of()
                ));

        when(fileTypeResolver.resolve("documents/data.xyz"))
                .thenThrow(new InvalidFileException("Неподдерживаемый формат"));

        when(fileTypeResolver.resolve("documents/report.txt"))
                .thenReturn(FileType.TXT);

        when(converterRegistry.getConverter(FileType.TXT))
                .thenReturn(fileConverter);

        mockSuccessfulConversion(fileConverter);

        ConversionResult result = convertZip(source, destination);

        assertEquals(1, result.skippedFiles().size());
        assertEquals(
                "documents/data.xyz",
                result.skippedFiles().getFirst().fileName()
        );
        assertEquals(
                "Неподдерживаемый формат",
                result.skippedFiles().getFirst().reason()
        );

        try (ZipFile zipFile = new ZipFile(result.result().path().toFile())) {
            assertTrue(zipFile.getEntry("documents/report.pdf") != null);

            assertEquals(
                    "documents/data.xyz — Неподдерживаемый формат"
                    + System.lineSeparator(),
                    readZipEntry(zipFile, "skipped-files.txt")
            );
        }

        verify(fileConverter).convert(any(Path.class), any(Path.class));
    }

    @Test
    void shouldFailWhenAllZipEntriesAreUnsupported() throws IOException {
        Path source = tempDir.resolve("archive.zip");
        Path destination = tempDir.resolve("archive.pdf");

        Path extractionDirectory = tempDir.resolve("zip-extracted");
        Path firstFile = extractionDirectory.resolve("data.xyz");
        Path secondFile = extractionDirectory.resolve("readme.unknown");

        Files.createDirectories(extractionDirectory);
        Files.writeString(firstFile, "Data");
        Files.writeString(secondFile, "Readme");

        when(fileTypeResolver.resolve("archive.zip")).thenReturn(FileType.ZIP);
        when(zipExtractor.extract(eq(source), any(Path.class)))
                .thenReturn(new ZipExtractionResult(
                        List.of(firstFile, secondFile),
                        List.of()
                ));

        when(fileTypeResolver.resolve("data.xyz"))
                .thenThrow(new InvalidFileException("Неподдерживаемый формат"));

        when(fileTypeResolver.resolve("readme.unknown"))
                .thenThrow(new InvalidFileException("Неподдерживаемый формат"));

        assertThrows(
                PermanentProcessingException.class,
                () -> convertZip(source, destination)
        );

        verifyNoInteractions(converterRegistry);
        verifyNoInteractions(fileConverter);
    }

    @Test
    void shouldPreserveFilesSkippedDuringExtraction() throws IOException {
        Path source = tempDir.resolve("archive.zip");
        Path destination = tempDir.resolve("archive.pdf");

        Path extractedFile = tempDir.resolve("zip-extracted/report.txt");
        Files.createDirectories(extractedFile.getParent());
        Files.writeString(extractedFile, "Report");

        SkippedFile skippedFile = new SkippedFile(
                "documents/data.xyz",
                "Неподдерживаемый формат"
        );

        when(fileTypeResolver.resolve("archive.zip")).thenReturn(FileType.ZIP);
        when(zipExtractor.extract(eq(source), any(Path.class)))
                .thenReturn(new ZipExtractionResult(
                        List.of(extractedFile),
                        List.of(skippedFile)
                ));

        when(fileTypeResolver.resolve("report.txt")).thenReturn(FileType.TXT);
        when(converterRegistry.getConverter(FileType.TXT)).thenReturn(fileConverter);

        mockSuccessfulConversion(fileConverter);

        ConversionResult result = convertZip(source, destination);

        assertEquals(1, result.skippedFiles().size());
        assertEquals(skippedFile, result.skippedFiles().getFirst());

        try (ZipFile zipFile = new ZipFile(result.result().path().toFile())) {
            assertTrue(zipFile.getEntry("report.pdf") != null);
            assertEquals(
                    "documents/data.xyz — Неподдерживаемый формат"
                    + System.lineSeparator(),
                    readZipEntry(zipFile, "skipped-files.txt")
            );
        }

        verify(fileConverter).convert(eq(extractedFile), any(Path.class));
    }

    @Test
    void shouldPropagateExtractionFailure() throws IOException {
        Path source = tempDir.resolve("archive.zip");
        Path destination = tempDir.resolve("archive.pdf");

        when(fileTypeResolver.resolve("archive.zip")).thenReturn(FileType.ZIP);

        IOException extractionException = new IOException("Corrupted ZIP archive");

        when(zipExtractor.extract(eq(source), any(Path.class)))
                .thenThrow(extractionException);

        IOException exception = assertThrows(
                IOException.class,
                () -> convertZip(source, destination)
        );

        assertSame(extractionException, exception);
        verifyNoInteractions(converterRegistry);
        verifyNoInteractions(fileConverter);
    }

    @Test
    void shouldGenerateUniquePdfNamesForFilesWithSameBaseName() throws IOException {
        Path source = tempDir.resolve("archive.zip");
        Path extractionDirectory = tempDir.resolve("zip-extracted");

        Path txtFile = extractionDirectory.resolve("report.txt");
        Path pngFile = extractionDirectory.resolve("report.png");

        Files.createDirectories(extractionDirectory);
        Files.createFile(txtFile);
        Files.createFile(pngFile);
        Files.createFile(source);

        FileConverter txtConverter = mock(FileConverter.class);
        FileConverter pngConverter = mock(FileConverter.class);

        when(zipExtractor.extract(any(), any())).thenReturn(
                new ZipExtractionResult(List.of(txtFile, pngFile), List.of())
        );

        when(fileTypeResolver.resolve("archive.zip")).thenReturn(FileType.ZIP);
        when(fileTypeResolver.resolve("report.txt")).thenReturn(FileType.TXT);
        when(fileTypeResolver.resolve("report.png")).thenReturn(FileType.PNG);

        when(converterRegistry.getConverter(FileType.TXT)).thenReturn(txtConverter);
        when(converterRegistry.getConverter(FileType.PNG)).thenReturn(pngConverter);

        mockSuccessfulConversion(txtConverter);
        mockSuccessfulConversion(pngConverter);

        ConversionResult result = fileConversionService.convert(
                "archive.zip",
                source,
                tempDir.resolve("result.pdf"),
                "input-bucket",
                "converted/job-id/result.pdf"
        );

        try (ZipFile zipFile = new ZipFile(result.result().path().toFile())) {
            assertTrue(zipFile.getEntry("report.pdf") != null);
            assertTrue(zipFile.getEntry("report-2.pdf") != null);
            assertEquals(2, zipFile.size());
        }
    }

    @Test
    void shouldPreserveSameFileNamesInDifferentDirectories() throws IOException {
        Path source = tempDir.resolve("archive.zip");
        Files.createFile(source);

        Path extractionDirectory = tempDir.resolve("zip-extracted");
        Path documentsDirectory = extractionDirectory.resolve("documents");
        Path imagesDirectory = extractionDirectory.resolve("images");

        Path txtFile = documentsDirectory.resolve("report.txt");
        Path pngFile = imagesDirectory.resolve("report.png");

        FileConverter txtConverter = mock(FileConverter.class);
        FileConverter pngConverter = mock(FileConverter.class);

        Files.createDirectories(documentsDirectory);
        Files.createDirectories(imagesDirectory);
        Files.createFile(txtFile);
        Files.createFile(pngFile);

        when(fileTypeResolver.resolve("archive.zip")).thenReturn(FileType.ZIP);
        when(fileTypeResolver.resolve("documents/report.txt")).thenReturn(FileType.TXT);
        when(fileTypeResolver.resolve("images/report.png")).thenReturn(FileType.PNG);

        when(zipExtractor.extract(source, extractionDirectory))
                .thenReturn(new ZipExtractionResult(
                        List.of(txtFile, pngFile),
                        List.of()
                ));

        when(converterRegistry.getConverter(FileType.TXT)).thenReturn(txtConverter);
        when(converterRegistry.getConverter(FileType.PNG)).thenReturn(pngConverter);

        mockSuccessfulConversion(txtConverter);
        mockSuccessfulConversion(pngConverter);

        ConversionResult result = fileConversionService.convert(
                "archive.zip",
                source,
                tempDir.resolve("result.pdf"),
                "test-bucket",
                "converted/job-id/result.pdf"
        );

        try (ZipFile zipFile = new ZipFile(result.result().path().toFile())) {
            assertTrue(zipFile.getEntry("documents/report.pdf") != null);
            assertTrue(zipFile.getEntry("images/report.pdf") != null);
            assertEquals(2, zipFile.size());
        }
    }

    private ConversionResult convertZip(Path source, Path destination) throws IOException {
        return fileConversionService.convert(
                "archive.zip",
                source,
                destination,
                "pdf-bucket",
                "converted/job-123/archive.pdf"
        );
    }

    private void mockSuccessfulConversion(FileConverter converter) throws IOException {
        doAnswer(invocation -> {
            createOutput(invocation.getArgument(1));
            return null;
        }).when(converter).convert(any(Path.class), any(Path.class));
    }

    private void createOutput(Path output) throws IOException {
        Files.createDirectories(output.getParent());
        Files.writeString(output, "Converted PDF content");
    }

    private String readZipEntry(ZipFile zipFile, String entryName) throws IOException {
        try (var inputStream = zipFile.getInputStream(zipFile.getEntry(entryName))) {
            return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}