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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public final class ConsoleDownloader {
    private final BufferedReader input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));

    public void run() throws IOException {
        Path urlsFile = Paths.get(readValue("Файл со списком URL", "urls.txt"));
        Path outputDirectory = Paths.get(readValue("Папка для скачанных файлов", "downloads"));
        int concurrency = readNumber("Одновременных загрузок", 3, 1, 32);
        int retries = readNumber("Повторов при временной ошибке", 2, 0, 10);

        List<String> addresses = readAddresses(urlsFile);
        if (addresses.isEmpty()) {
            System.out.println("В файле нет URL для загрузки.");
            return;
        }
        Files.createDirectories(outputDirectory);
        download(addresses, outputDirectory, concurrency, retries);
    }

    private String readValue(String prompt, String defaultValue) throws IOException {
        System.out.print(prompt + " [" + defaultValue + "]: ");
        String value = input.readLine();
        return value == null || value.trim().isEmpty() ? defaultValue : value.trim();
    }

    private int readNumber(String prompt, int defaultValue, int minimum, int maximum) throws IOException {
        while (true) {
            System.out.print(prompt + " [" + defaultValue + "]: ");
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
                System.out.println("Введите целое число от " + minimum + " до " + maximum + ".");
                continue;
            }
            System.out.println("Введите число от " + minimum + " до " + maximum + ".");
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
        AtomicInteger completed = new AtomicInteger();

        try (DownloadManager manager = new DownloadManager(concurrency)) {
            for (int i = 0; i < addresses.size(); i++) {
                TaskState task = new TaskState(i + 1, addresses.get(i));
                tasks.add(task);
                Path destination = outputDirectory.resolve(DownloadManager.fileNameFor(task.address, task.number));
                task.handle = manager.submit(task.address, destination, retries, new DownloadListener() {
                    @Override
                    public void onStatusChanged(DownloadStatus status) {
                        task.status = status;
                    }

                    @Override
                    public void onProgress(long downloadedBytes, long totalBytes) {
                        task.downloadedBytes = downloadedBytes;
                        task.totalBytes = totalBytes;
                    }

                    @Override
                    public void onComplete(DownloadResult result) {
                        task.status = result.getStatus();
                        results[task.number - 1] = result;
                        completed.incrementAndGet();
                    }
                });
            }

            monitorDownloads(tasks, completed);
        }

        printSummary(results);
        writeReport(outputDirectory, results);
    }

    private void monitorDownloads(List<TaskState> tasks, AtomicInteger completed) throws IOException {
        LinkedBlockingQueue<String> commands = new LinkedBlockingQueue<>();
        Thread commandReader = new Thread(() -> {
            try {
                String command;
                while ((command = input.readLine()) != null) {
                    commands.put(command);
                }
            } catch (IOException exception) {
                commands.offer("input-error:" + exception.getMessage());
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }, "console-command-reader");
        commandReader.setDaemon(true);
        commandReader.start();

        System.out.println("Команды во время загрузки: cancel <номер>, help");
        long lastUpdate = 0;
        int progressFrame = 0;
        while (completed.get() < tasks.size()) {
            try {
                String command = commands.poll(200, TimeUnit.MILLISECONDS);
                if (command != null) {
                    handleCommand(command, tasks);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IOException("Ожидание команд прервано", exception);
            }

            long now = System.currentTimeMillis();
            if (now - lastUpdate >= 1000) {
                printProgress(tasks, progressFrame++);
                lastUpdate = now;
            }
        }
        printProgress(tasks, progressFrame);
    }

    private void handleCommand(String command, List<TaskState> tasks) {
        String value = command.trim();
        if ("help".equalsIgnoreCase(value)) {
            System.out.println("Для отмены задания введите: cancel <номер>");
            return;
        }
        if (value.toLowerCase(Locale.ROOT).startsWith("cancel ")) {
            try {
                int number = Integer.parseInt(value.substring(7).trim());
                if (number < 1 || number > tasks.size()) {
                    System.out.println("Нет задания с таким номером.");
                    return;
                }
                TaskState task = tasks.get(number - 1);
                if (task.handle != null && task.status != DownloadStatus.COMPLETED
                        && task.status != DownloadStatus.FAILED && task.status != DownloadStatus.CANCELLED) {
                    task.handle.cancel();
                    System.out.println("Отмена задания " + number + " запрошена.");
                } else {
                    System.out.println("Задание " + number + " уже завершено.");
                }
            } catch (NumberFormatException exception) {
                System.out.println("Формат команды: cancel <номер>");
            }
            return;
        }
        if (value.startsWith("input-error:")) {
            System.err.println("Не удалось прочитать команду: " + value.substring("input-error:".length()));
            return;
        }
        if (!value.isEmpty()) {
            System.out.println("Неизвестная команда. Введите help.");
        }
    }

    private void printProgress(List<TaskState> tasks, int frame) {
        System.out.println();
        for (TaskState task : tasks) {
            String progress = progressText(task.downloadedBytes, task.totalBytes, task.status, frame);
            System.out.printf("[%d] %-20s %s  %s%n", task.number, task.status.getLabel(), progress, task.address);
        }
    }

    static String progressText(long downloadedBytes, long totalBytes, DownloadStatus status, int frame) {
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
        char[] spinner = {'|', '/', '-', '\\'};
        return String.format(Locale.ROOT, "%c Скачано %s (размер неизвестен)",
                spinner[Math.floorMod(frame, spinner.length)], downloaded);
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
                System.out.println("Ошибка: " + result.getUrl() + " — " + result.getError());
            }
        }
        System.out.println();
        System.out.println("Завершено. Успешно: " + successful + ", ошибок: " + failed
                + ", отменено: " + cancelled + ", скачано: "
                + String.format(Locale.ROOT, "%.2f МБ", totalBytes / (1024.0 * 1024.0)));
    }

    private void writeReport(Path outputDirectory, DownloadResult[] results) {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS"));
        Path report = outputDirectory.resolve("download-report-" + timestamp + ".csv");
        try {
            DownloadReportWriter.write(report, java.util.Arrays.asList(results));
            System.out.println("Отчёт: " + report.toAbsolutePath());
        } catch (IOException exception) {
            System.err.println("Не удалось сохранить отчёт: " + exception.getMessage());
        }
    }

    private static final class TaskState {
        private final int number;
        private final String address;
        private volatile DownloadStatus status = DownloadStatus.QUEUED;
        private volatile long downloadedBytes;
        private volatile long totalBytes = -1;
        private volatile DownloadHandle handle;

        private TaskState(int number, String address) {
            this.number = number;
            this.address = address;
        }
    }
}
