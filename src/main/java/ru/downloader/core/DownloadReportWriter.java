package ru.downloader.core;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;

public final class DownloadReportWriter {
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
            .withZone(ZoneId.systemDefault());

    private DownloadReportWriter() {
    }

    public static void write(Path path, List<DownloadResult> results) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            writer.write("URL;Файл;Результат;Байт;Попытки;Начало;Окончание;Ошибка");
            writer.newLine();
            for (DownloadResult result : results) {
                writer.write(csv(result.getUrl()));
                writer.write(';');
                writer.write(csv(result.getDestination().toString()));
                writer.write(';');
                writer.write(csv(result.getStatus().getLabel()));
                writer.write(';');
                writer.write(Long.toString(result.getBytesDownloaded()));
                writer.write(';');
                writer.write(Integer.toString(result.getAttempts()));
                writer.write(';');
                writer.write(csv(DATE_FORMAT.format(result.getStartedAt())));
                writer.write(';');
                writer.write(csv(DATE_FORMAT.format(result.getFinishedAt())));
                writer.write(';');
                writer.write(csv(result.getError()));
                writer.newLine();
            }
        }
    }

    private static String csv(String value) {
        String safeValue = value == null ? "" : value;
        return "\"" + safeValue.replace("\"", "\"\"") + "\"";
    }
}
