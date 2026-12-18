package ru.downloader.core;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public final class DownloadManager implements AutoCloseable {
    private final ExecutorService executor;

    public DownloadManager(int concurrency) {
        if (concurrency < 1) {
            throw new IllegalArgumentException("Число одновременных загрузок должно быть больше нуля");
        }

        this.executor = Executors.newFixedThreadPool(concurrency);
    }

    public DownloadHandle submit(String address, Path destination, int maxRetries, DownloadListener listener) {
        if (maxRetries < 0) {
            throw new IllegalArgumentException("Число повторов не может быть отрицательным");
        }
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(destination, "destination");
        Objects.requireNonNull(listener, "listener");
        if (destination.getFileName() == null || destination.getFileName().toString().isEmpty()) {
            throw new IllegalArgumentException("Путь назначения должен содержать имя файла");
        }
        DownloadJob job = new DownloadJob(address, destination, maxRetries, listener);
        job.setFuture(executor.submit(job));
        return job;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    public static String fileNameFor(String address, int index) {
        String name = "download";
        try {
            String path = URI.create(address).getPath();
            if (path != null) {
                String candidate = path.substring(path.lastIndexOf('/') + 1);
                if (!candidate.trim().isEmpty()) {
                    name = candidate;
                }
            }
        } catch (IllegalArgumentException ignored) {
            name = "download";
        }
        name = name.replaceAll("[<>:\"/\\\\|?*\\p{Cntrl}]", "_").trim();
        if (name.isEmpty() || name.equals(".") || name.equals("..")) {
            name = "download";
        }
        return String.format("%03d_%s", index, name);
    }

    private static final class DownloadJob implements Runnable, DownloadHandle {
        private final String address;
        private final Path destination;
        private final int maxRetries;
        private final DownloadListener listener;
        private boolean finished;
        private volatile boolean cancelled;
        private volatile HttpURLConnection connection;
        private volatile Future<?> future;
        private volatile long downloadedBytes;
        private volatile int attempts;
        private volatile Instant startedAt;

        private DownloadJob(String address, Path destination, int maxRetries, DownloadListener listener) {
            this.address = address;
            this.destination = destination;
            this.maxRetries = maxRetries;
            this.listener = listener;
        }

        private void setFuture(Future<?> future) {
            this.future = future;
        }

        @Override
        public void run() {
            startedAt = Instant.now();
            Path temporaryFile = destination.resolveSibling(destination.getFileName().toString() + ".part");
            String lastError = "";
            try {
                if (isCancelled()) {
                    finish(DownloadStatus.CANCELLED, lastError);
                    return;
                }
                Files.createDirectories(destination.toAbsolutePath().getParent());
                for (attempts = 1; attempts <= maxRetries + 1; attempts++) {
                    if (isCancelled()) {
                        finish(DownloadStatus.CANCELLED, lastError);
                        return;
                    }
                    if (attempts > 1) {
                        listener.onStatusChanged(DownloadStatus.RETRYING);
                    }
                    listener.onStatusChanged(DownloadStatus.DOWNLOADING);
                    try {
                        downloadOnce(temporaryFile);
                        if (!commit(temporaryFile)) {
                            return;
                        }
                        return;
                    } catch (IOException exception) {
                        lastError = messageFor(exception);
                        if (isCancelled()) {
                            finish(DownloadStatus.CANCELLED, lastError);
                            return;
                        }
                        if (!isRetryable(exception) || attempts > maxRetries) {
                            finish(DownloadStatus.FAILED, lastError);
                            return;
                        }
                        if (!waitBeforeRetry()) {
                            finish(DownloadStatus.CANCELLED, lastError);
                            return;
                        }
                    }
                }
            } catch (IOException exception) {
                lastError = messageFor(exception);
                finish(cancelled ? DownloadStatus.CANCELLED : DownloadStatus.FAILED, lastError);
            } finally {
                HttpURLConnection activeConnection = connection;
                if (activeConnection != null) {
                    activeConnection.disconnect();
                }
                deleteTemporaryFile(temporaryFile);
            }
        }

        private void downloadOnce(Path temporaryFile) throws IOException {
            URL url = parseUrl();
            HttpURLConnection activeConnection = (HttpURLConnection) url.openConnection();
            connection = activeConnection;
            try {
                if (isCancelled()) {
                    throw new IOException("Загрузка отменена");
                }
                activeConnection.setConnectTimeout(10000);
                activeConnection.setReadTimeout(15000);
                activeConnection.setInstanceFollowRedirects(true);
                activeConnection.setRequestProperty("User-Agent", "ParallelFileDownloader/1.0");
                int responseCode = activeConnection.getResponseCode();
                if (responseCode < 200 || responseCode >= 300) {
                    throw new DownloadException("HTTP " + responseCode,
                            responseCode == 408 || responseCode == 429 || responseCode >= 500);
                }
                long totalBytes = activeConnection.getContentLengthLong();
                downloadedBytes = 0;
                listener.onProgress(0, totalBytes);
                try (InputStream input = activeConnection.getInputStream();
                     OutputStream output = openOutput(temporaryFile)) {
                    byte[] buffer = new byte[8192];
                    int count;
                    while ((count = input.read(buffer)) != -1) {
                        if (isCancelled()) {
                            throw new IOException("Загрузка отменена");
                        }
                        writeOutput(output, buffer, count, temporaryFile);
                        downloadedBytes += count;
                        listener.onProgress(downloadedBytes, totalBytes);
                    }
                    if (totalBytes >= 0 && downloadedBytes != totalBytes) {
                        throw new IOException("Неполный HTTP-ответ: получено " + downloadedBytes
                                + " из " + totalBytes + " байт");
                    }
                }
            } finally {
                activeConnection.disconnect();
                connection = null;
            }
        }

        private URL parseUrl() throws IOException {
            try {
                URL url = URI.create(address).toURL();
                String protocol = url.getProtocol();
                if (!"http".equalsIgnoreCase(protocol) && !"https".equalsIgnoreCase(protocol)) {
                    throw new IllegalArgumentException("Поддерживаются только HTTP и HTTPS");
                }
                return url;
            } catch (IOException | IllegalArgumentException exception) {
                throw new DownloadException("Некорректный URL: " + address + ": " + exception.getMessage(),
                        false, exception);
            }
        }

        private boolean isRetryable(IOException exception) {
            return !(exception instanceof DownloadException)
                    || ((DownloadException) exception).isRetryable();
        }

        private void moveIntoPlace(Path source, Path target) throws IOException {
            try {
                try {
                    Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                } catch (java.nio.file.AtomicMoveNotSupportedException exception) {
                    Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
                }
            } catch (IOException exception) {
                throw fileError(target, exception);
            }
        }

        private String messageFor(Exception exception) {
            String message = exception.getMessage();
            return message == null || message.trim().isEmpty() ? exception.getClass().getSimpleName() : message;
        }

        private OutputStream openOutput(Path temporaryFile) throws IOException {
            try {
                return new FilterOutputStream(Files.newOutputStream(temporaryFile, StandardOpenOption.CREATE,
                        StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                    @Override
                    public void close() throws IOException {
                        try {
                            super.close();
                        } catch (IOException exception) {
                            throw fileError(temporaryFile, exception);
                        }
                    }
                };
            } catch (IOException exception) {
                throw fileError(temporaryFile, exception);
            }
        }

        private void writeOutput(OutputStream output, byte[] buffer, int length, Path temporaryFile)
                throws IOException {
            try {
                output.write(buffer, 0, length);
            } catch (IOException exception) {
                throw fileError(temporaryFile, exception);
            }
        }

        private DownloadException fileError(Path path, IOException cause) {
            return new DownloadException("Ошибка записи файла " + path + ": " + cause.getMessage(), false, cause);
        }

        private synchronized boolean commit(Path temporaryFile) throws IOException {
            if (cancelled) {
                finish(DownloadStatus.CANCELLED, "Загрузка отменена пользователем");
                return false;
            }
            moveIntoPlace(temporaryFile, destination);
            finish(DownloadStatus.COMPLETED, "");
            return true;
        }

        private boolean isCancelled() {
            return cancelled || Thread.currentThread().isInterrupted();
        }

        private boolean waitBeforeRetry() {
            try {
                Thread.sleep(Math.min(500L * (1L << Math.min(attempts - 1, 4)), 5000L));
                return true;
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        private void deleteTemporaryFile(Path temporaryFile) {
            try {
                Files.deleteIfExists(temporaryFile);
            } catch (IOException exception) {
                System.err.println("Не удалось удалить временный файл " + temporaryFile + ": " + exception.getMessage());
            }
        }

        private synchronized void finish(DownloadStatus status, String error) {
            if (finished) {
                return;
            }
            finished = true;
            if (cancelled && status != DownloadStatus.CANCELLED) {
                status = DownloadStatus.CANCELLED;
            }
            listener.onStatusChanged(status);
            listener.onComplete(new DownloadResult(address, destination, status, downloadedBytes, attempts,
                    error, startedAt == null ? Instant.now() : startedAt, Instant.now()));
        }

        @Override
        public synchronized void cancel() {
            if (finished) {
                return;
            }
            cancelled = true;
            HttpURLConnection activeConnection = connection;
            if (activeConnection != null) {
                activeConnection.disconnect();
            }
            Future<?> activeFuture = future;
            if (activeFuture != null) {
                activeFuture.cancel(true);
            }
            finish(DownloadStatus.CANCELLED, "Загрузка отменена пользователем");
        }
    }

    private static final class DownloadException extends IOException {
        private final boolean retryable;

        private DownloadException(String message, boolean retryable) {
            super(message);
            this.retryable = retryable;
        }

        private DownloadException(String message, boolean retryable, Throwable cause) {
            super(message, cause);
            this.retryable = retryable;
        }

        private boolean isRetryable() {
            return retryable;
        }
    }
}
