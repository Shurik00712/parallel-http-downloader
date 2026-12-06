package ru.downloader.core;

public interface DownloadListener {
    void onStatusChanged(DownloadStatus status);

    void onProgress(long downloadedBytes, long totalBytes);

    void onComplete(DownloadResult result);
}
