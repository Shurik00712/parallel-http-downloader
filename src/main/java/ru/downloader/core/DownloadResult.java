package ru.downloader.core;

import java.nio.file.Path;
import java.time.Instant;

public final class DownloadResult {
    private final String url;
    private final Path destination;
    private final DownloadStatus status;
    private final long bytesDownloaded;
    private final int attempts;
    private final String error;
    private final Instant startedAt;
    private final Instant finishedAt;

    public DownloadResult(String url, Path destination, DownloadStatus status, long bytesDownloaded,
                          int attempts, String error, Instant startedAt, Instant finishedAt) {
        this.url = url;
        this.destination = destination;
        this.status = status;
        this.bytesDownloaded = bytesDownloaded;
        this.attempts = attempts;
        this.error = error;
        this.startedAt = startedAt;
        this.finishedAt = finishedAt;
    }

    public String getUrl() {
        return url;
    }

    public Path getDestination() {
        return destination;
    }

    public DownloadStatus getStatus() {
        return status;
    }

    public long getBytesDownloaded() {
        return bytesDownloaded;
    }

    public int getAttempts() {
        return attempts;
    }

    public String getError() {
        return error;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }
}
