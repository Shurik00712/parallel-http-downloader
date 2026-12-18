package ru.downloader.cli;

import org.junit.Test;
import ru.downloader.core.DownloadStatus;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ConsoleDownloaderTest {
    @Test
    public void showsActivityAndDownloadedBytesWhenTotalSizeIsUnknown() {
        String firstFrame = ConsoleDownloader.progressText(1536, -1, DownloadStatus.DOWNLOADING, 0);
        String nextFrame = ConsoleDownloader.progressText(2048, -1, DownloadStatus.DOWNLOADING, 1);

        assertTrue(firstFrame.contains("Скачано 1.5 КБ"));
        assertTrue(firstFrame.contains("размер неизвестен"));
        assertTrue(nextFrame.contains("Скачано 2.0 КБ"));
        assertTrue(firstFrame.charAt(0) != nextFrame.charAt(0));
    }

    @Test
    public void marksCompletedEmptyFileAsOneHundredPercent() {
        assertEquals("100.0% (0 Б / 0 Б)",
                ConsoleDownloader.progressText(0, 0, DownloadStatus.COMPLETED, 0));
    }

    @Test
    public void showsCompletedStateForUnknownSize() {
        assertEquals("100% (готово; размер неизвестен, скачано 1.0 КБ)",
                ConsoleDownloader.progressText(1024, -1, DownloadStatus.COMPLETED, 0));
    }
}
