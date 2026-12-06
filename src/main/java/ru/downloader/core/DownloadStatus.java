package ru.downloader.core;

public enum DownloadStatus {
    QUEUED("В очереди"),
    DOWNLOADING("Загрузка"),
    RETRYING("Повторная попытка"),
    COMPLETED("Завершено"),
    FAILED("Ошибка"),
    CANCELLED("Отменено");

    private final String label;

    DownloadStatus(String label) {
        this.label = label;
    }

    public String getLabel() {
        return label;
    }
}
