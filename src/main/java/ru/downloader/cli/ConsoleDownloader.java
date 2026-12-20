package ru.downloader.cli;

import ru.downloader.core.DownloadHandle;
import ru.downloader.core.DownloadListener;
import ru.downloader.core.DownloadManager;
import ru.downloader.core.DownloadReportWriter;
import ru.downloader.core.DownloadResult;
import ru.downloader.core.DownloadStatus;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;

public final class ConsoleDownloader {
    private static final String COMMAND_HELP =
            "Команды: status - прогресс, cancel <номер> - отмена, wait - ждать завершения, help - помощь";
    private final BufferedReader input;
    private final PrintStream out;

    public ConsoleDownloader() {
        this(new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)), System.out);
    }

    ConsoleDownloader(BufferedReader input, PrintStream out) {
        this.input = input;
        this.out = out;
    }

    public void run() throws IOException {
        Path urlsFile = Paths.get(readValue("Файл со списком URL", "urls.txt"));
        Path outputDirectory = Paths.get(readValue("Папка для скачанных файлов", "downloads"));
        int concurrency = readNumber("Одновременных загрузок", 3, 1, 32);
        int retries = readNumber("Повторов при временной ошибке", 2, 0, 10);

        List<String> addresses = readAddresses(urlsFile);
        if (addresses.isEmpty()) {
            out.println("В файле нет URL для загрузки.");
            return;
        }
        Files.createDirectories(outputDirectory);
        download(addresses, outputDirectory, concurrency, retries);
    }

    private String readValue(String prompt, String defaultValue) throws IOException {
        out.print(prompt + " [" + defaultValue + "]: ");
        String value = input.readLine();
        return value == null || value.trim().isEmpty() ? defaultValue : value.trim();
    }

    private int readNumber(String prompt, int defaultValue, int minimum, int maximum) throws IOException {
        while (true) {
            out.print(prompt + " [" + defaultValue + "]: ");
            String value = input.readLine();
            if (value == null || value.trim().isEmpty()) {
                return defaultValue;
            }
            try {
                int number = Integer.parseInt(value.trim());
                if (number >= minimum && number <= maximum) {
                    return number;
                }
            } catch (NumberFormatException ignored) {
                out.println("Введите целое число от " + minimum + " до " + maximum + ".");
                continue;
            }
            out.println("Введите число от " + minimum + " до " + maximum + ".");
        }
    }

    private List<String> readAddresses(Path urlsFile) throws IOException {
        List<String> addresses = new ArrayList<>();
        for (String line : Files.readAllLines(urlsFile, StandardCharsets.UTF_8)) {
            String address = line.trim();
            if (!address.isEmpty() && !address.startsWith("#")) {
                addresses.add(address);
            }
        }
        return addresses;
    }

    private void download(List<String> addresses, Path outputDirectory, int concurrency, int retries)
            throws IOException {
        List<TaskState> tasks = new ArrayList<>();
        DownloadResult[] results = new DownloadResult[addresses.size()];
        CountDownLatch completed = new CountDownLatch(addresses.size());

        for (int i = 0; i < addresses.size(); i++) {
            tasks.add(new TaskState(i + 1, addresses.get(i)));
        }
        printTaskList(tasks);
        out.println(COMMAND_HELP);

        try (DownloadManager manager = new DownloadManager(concurrency)) {
            for (TaskState task : tasks) {
                Path destination = outputDirectory.resolve(DownloadManager.fileNameFor(task.address, task.number));
                task.handle = manager.submit(task.address, destination, retries, new DownloadListener() {
                    @Override
                    public void onStatusChanged(DownloadStatus status) {
                        task.updateStatus(status);
                    }

                    @Override
                    public void onProgress(long downloadedBytes, long totalBytes) {
                        task.updateProgress(downloadedBytes, totalBytes);
                    }

                    @Override
                    public void onComplete(DownloadResult result) {
                        task.finish(result);
                        results[task.number - 1] = result;
                        completed.countDown();
                    }
                });
            }

            monitorDownloads(tasks, completed);
        }

        printSummary(results);
        writeReport(outputDirectory, results);
    }

    void monitorDownloads(List<TaskState> tasks, CountDownLatch completed) throws IOException {
        while (completed.getCount() > 0) {
            out.print("> ");
            out.flush();
            String command = input.readLine();
            if (command == null || "wait".equalsIgnoreCase(command.trim())) {
                if (completed.getCount() > 0) {
                    out.println("Ожидаю завершения загрузок...");
                    awaitDownloads(completed);
                }
                break;
            }
            handleCommand(command, tasks);
        }
        printProgress(tasks, "Итоговый статус");
    }

    private void awaitDownloads(CountDownLatch completed) throws IOException {
        try {
            completed.await();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IOException("Ожидание загрузок прервано", exception);
        }
    }

    void handleCommand(String command, List<TaskState> tasks) {
        String value = command.trim();
        if (value.isEmpty()) {
            return;
        }
        String[] parts = value.split("\\s+");
        String action = parts[0].toLowerCase(Locale.ROOT);
        if ("help".equals(action) && parts.length == 1) {
            out.println(COMMAND_HELP);
        } else if ("status".equals(action) && parts.length == 1) {
            printProgress(tasks, "Текущий статус");
        } else if ("cancel".equals(action)) {
            if (parts.length != 2) {
                out.println("Формат команды: cancel <номер>");
                return;
            }
            try {
                int number = Integer.parseInt(parts[1]);
                if (number < 1 || number > tasks.size()) {
                    out.println("Нет задания с таким номером.");
                    return;
                } else {
                    TaskState task = tasks.get(number - 1);
                    if (task.handle != null && !isTerminal(task.getStatus())) {
                        task.handle.cancel();
                        if (task.getStatus() == DownloadStatus.CANCELLED) {
                            out.println("Задание " + number + " отменено.");
                        } else if (isTerminal(task.getStatus())) {
                            out.println("Задание " + number + " уже завершено.");
                        } else {
                            out.println("Отмена задания " + number + " запрошена.");
                        }
                    } else {
                        out.println("Задание " + number + " уже завершено.");
                    }
                }
            } catch (NumberFormatException exception) {
                out.println("Формат команды: cancel <номер>");
            }
        } else {
            out.println("Неизвестная команда. Введите help.");
        }
    }

    void printTaskList(List<TaskState> tasks) {
        StringBuilder text = new StringBuilder("Задания:");
        for (TaskState task : tasks) {
            text.append(System.lineSeparator()).append('[').append(task.number)
                    .append("] ").append(task.address);
        }
        out.println(text);
    }

    void printProgress(List<TaskState> tasks, String heading) {
        StringBuilder text = new StringBuilder(heading).append(':');
        for (TaskState task : tasks) {
            text.append(System.lineSeparator()).append(task.progressLine());
        }
        out.println(text);
    }

    private static boolean isTerminal(DownloadStatus status) {
        return status == DownloadStatus.COMPLETED || status == DownloadStatus.FAILED
                || status == DownloadStatus.CANCELLED;
    }

    static String progressText(long downloadedBytes, long totalBytes, DownloadStatus status) {
        String downloaded = formatSize(downloadedBytes);
        if (totalBytes >= 0) {
            double percentage = totalBytes == 0
                    ? (status == DownloadStatus.COMPLETED ? 100.0 : 0.0)
                    : Math.min(100.0, downloadedBytes * 100.0 / totalBytes);
            return String.format(Locale.ROOT, "%.1f%% (%s / %s)",
                    percentage, downloaded, formatSize(totalBytes));
        }
        if (status == DownloadStatus.COMPLETED) {
            return "100% (готово; размер неизвестен, скачано " + downloaded + ")";
        }
        if (status == DownloadStatus.QUEUED) {
            return "Ожидает запуска";
        }
        if (status == DownloadStatus.FAILED || status == DownloadStatus.CANCELLED) {
            return "Скачано " + downloaded + " (размер неизвестен)";
        }
        return "Скачано " + downloaded + " (размер неизвестен)";
    }

    private static String formatSize(long bytes) {
        if (bytes < 1024) {
            return bytes + " Б";
        }
        if (bytes < 1024L * 1024) {
            return String.format(Locale.ROOT, "%.1f КБ", bytes / 1024.0);
        }
        return String.format(Locale.ROOT, "%.1f МБ", bytes / (1024.0 * 1024.0));
    }

    private void printSummary(DownloadResult[] results) {
        int successful = 0;
        int failed = 0;
        int cancelled = 0;
        long totalBytes = 0;
        for (DownloadResult result : results) {
            totalBytes += result.getBytesDownloaded();
            if (result.getStatus() == DownloadStatus.COMPLETED) {
                successful++;
            } else if (result.getStatus() == DownloadStatus.CANCELLED) {
                cancelled++;
            } else {
                failed++;
                out.println("Ошибка: " + result.getUrl() + " - " + result.getError());
            }
        }
        out.println();
        out.println("Завершено. Успешно: " + successful + ", ошибок: " + failed
                + ", отменено: " + cancelled + ", скачано: "
                + String.format(Locale.ROOT, "%.2f МБ", totalBytes / (1024.0 * 1024.0)));
    }

    private void writeReport(Path outputDirectory, DownloadResult[] results) {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        Path report = outputDirectory.resolve("download-report-" + timestamp + ".csv");
        try {
            DownloadReportWriter.write(report, java.util.Arrays.asList(results));
            out.println("Отчёт: " + report.toAbsolutePath());
        } catch (IOException exception) {
            System.err.println("Не удалось сохранить отчёт: " + exception.getMessage());
        }
    }

    static final class TaskState {
        private final int number;
        private final String address;
        private DownloadStatus status = DownloadStatus.QUEUED;
        private long downloadedBytes;
        private long totalBytes = -1;
        DownloadHandle handle;

        TaskState(int number, String address) {
            this.number = number;
            this.address = address;
        }

        synchronized DownloadStatus getStatus() {
            return status;
        }

        synchronized void updateStatus(DownloadStatus newStatus) {
            if (!isTerminal(status)) {
                status = newStatus;
            }
        }

        synchronized void updateProgress(long downloaded, long total) {
            if (!isTerminal(status)) {
                downloadedBytes = downloaded;
                totalBytes = total;
            }
        }

        synchronized void finish(DownloadResult result) {
            status = result.getStatus();
            downloadedBytes = result.getBytesDownloaded();
        }

        synchronized String progressLine() {
            return String.format(Locale.ROOT, "[%d] %s: %s", number, status.getLabel(),
                    progressText(downloadedBytes, totalBytes, status));
        }
    }
}
