package ru.downloader.cli;

import org.junit.Test;
import ru.downloader.core.DownloadStatus;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.PipedReader;
import java.io.PipedWriter;
import java.io.StringReader;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ConsoleDownloaderTest {
    @Test
    public void showsActivityAndDownloadedBytesWhenTotalSizeIsUnknown() {
        String firstStatus = ConsoleDownloader.progressText(1536, -1, DownloadStatus.DOWNLOADING);
        String nextStatus = ConsoleDownloader.progressText(2048, -1, DownloadStatus.DOWNLOADING);

        assertEquals("Скачано 1.5 КБ (размер неизвестен)", firstStatus);
        assertEquals("Скачано 2.0 КБ (размер неизвестен)", nextStatus);
    }

    @Test
    public void marksCompletedEmptyFileAsOneHundredPercent() {
        assertEquals("100.0% (0 Б / 0 Б)",
                ConsoleDownloader.progressText(0, 0, DownloadStatus.COMPLETED));
    }

    @Test
    public void showsCompletedStateForUnknownSize() {
        assertEquals("100% (готово; размер неизвестен, скачано 1.0 КБ)",
                ConsoleDownloader.progressText(1024, -1, DownloadStatus.COMPLETED));
    }

    @Test
    public void formatsKnownSizeAndWaitingState() {
        assertEquals("50.0% (1.0 КБ / 2.0 КБ)",
                ConsoleDownloader.progressText(1024, 2048, DownloadStatus.DOWNLOADING));
        assertEquals("Ожидает запуска",
                ConsoleDownloader.progressText(0, -1, DownloadStatus.QUEUED));
        assertEquals("Скачано 10 Б (размер неизвестен)",
                ConsoleDownloader.progressText(10, -1, DownloadStatus.CANCELLED));
    }

    @Test
    public void statusShowsAllTasksAndLatestProgressWithoutRepeatingUrls() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        ConsoleDownloader console = console("", bytes);
        ConsoleDownloader.TaskState active = new ConsoleDownloader.TaskState(1, "https://example.test/active");
        ConsoleDownloader.TaskState queued = new ConsoleDownloader.TaskState(2, "https://example.test/queued");
        List<ConsoleDownloader.TaskState> tasks = Arrays.asList(active, queued);
        active.updateStatus(DownloadStatus.DOWNLOADING);
        active.updateProgress(1024, 4096);

        console.printTaskList(tasks);
        console.handleCommand("  StAtUs  ", tasks);
        active.updateProgress(2048, 4096);
        console.handleCommand("STATUS", tasks);

        String output = bytes.toString("UTF-8");
        assertTrue(output.contains("[1] https://example.test/active"));
        assertTrue(output.contains("[2] https://example.test/queued"));
        assertEquals(2, output.split("https://", -1).length - 1);
        assertTrue(output.contains("[1] Загрузка: 25.0%"));
        assertTrue(output.contains("[1] Загрузка: 50.0%"));
        assertTrue(output.contains("[2] В очереди: Ожидает запуска"));
        assertFalse(output.contains("\u001b"));
    }

    @Test(timeout = 3000)
    public void monitorProcessesStatusAndCancellationCommandsWithoutBackgroundOutput()
            throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        ConsoleDownloader console = console("STATUS\nCaNcEl\t2\nCANCEL 1\n", bytes);
        ConsoleDownloader.TaskState active = new ConsoleDownloader.TaskState(1, "active");
        ConsoleDownloader.TaskState queued = new ConsoleDownloader.TaskState(2, "queued");
        active.updateStatus(DownloadStatus.DOWNLOADING);
        active.updateProgress(1, 2);
        CountDownLatch completed = new CountDownLatch(2);
        queued.handle = () -> {
            assertEquals(DownloadStatus.QUEUED, queued.getStatus());
            assertEquals(DownloadStatus.DOWNLOADING, active.getStatus());
            queued.updateStatus(DownloadStatus.CANCELLED);
            completed.countDown();
        };
        active.handle = () -> {
            assertEquals(DownloadStatus.DOWNLOADING, active.getStatus());
            active.updateStatus(DownloadStatus.CANCELLED);
            completed.countDown();
        };

        console.monitorDownloads(Arrays.asList(active, queued), completed);

        String output = bytes.toString("UTF-8");
        assertTrue(output.contains("Текущий статус:"));
        assertTrue(output.contains("[1] Загрузка: 50.0%"));
        assertTrue(output.contains("[2] В очереди: Ожидает запуска"));
        assertTrue(output.contains("Задание 2 отменено."));
        assertTrue(output.contains("Задание 1 отменено."));
        assertTrue(output.contains("Итоговый статус:"));
        assertFalse(output.contains("Прогресс:"));
        assertEquals(0, completed.getCount());
    }

    @Test
    public void handlesInvalidCommandsAndRejectsCancellationOfTerminalTasks() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        ConsoleDownloader console = console("", bytes);
        List<ConsoleDownloader.TaskState> tasks = Arrays.asList(
                new ConsoleDownloader.TaskState(1, "completed"),
                new ConsoleDownloader.TaskState(2, "failed"),
                new ConsoleDownloader.TaskState(3, "cancelled"));
        tasks.get(0).updateStatus(DownloadStatus.COMPLETED);
        tasks.get(1).updateStatus(DownloadStatus.FAILED);
        tasks.get(2).updateStatus(DownloadStatus.CANCELLED);
        for (ConsoleDownloader.TaskState task : tasks) {
            task.handle = () -> { throw new AssertionError("Terminal task must not be cancelled"); };
            task.updateStatus(DownloadStatus.DOWNLOADING);
        }
        for (String command : Arrays.asList("HELP", "something", "cancel", "cancel xx",
                "cancel 0", "cancel 4", "cancel 1", "cancel 2", "cancel 3")) {
            console.handleCommand(command, tasks);
        }

        String output = bytes.toString("UTF-8");
        assertTrue(output.contains("status"));
        assertTrue(output.contains("cancel <номер>"));
        assertTrue(output.contains("wait"));
        assertTrue(output.contains("Неизвестная команда"));
        assertTrue(output.contains("Формат команды: cancel <номер>"));
        assertTrue(output.contains("Нет задания с таким номером."));
        for (int i = 1; i <= 3; i++) {
            assertTrue(output.contains("Задание " + i + " уже завершено."));
        }
        assertEquals(DownloadStatus.COMPLETED, tasks.get(0).getStatus());
        assertEquals(DownloadStatus.FAILED, tasks.get(1).getStatus());
        assertEquals(DownloadStatus.CANCELLED, tasks.get(2).getStatus());
    }

    @Test(timeout = 5000)
    public void doesNotPrintOverPartiallyTypedCommandAndWaitsForCompletion() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        CountDownLatch waiting = new CountDownLatch(1);
        PrintStream output = new PrintStream(bytes, true, "UTF-8") {
            @Override
            public void println(String value) {
                super.println(value);
                if (value.toString().startsWith("Ожидаю завершения")) {
                    waiting.countDown();
                }
            }
        };
        PipedWriter writer = new PipedWriter();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (PipedReader reader = new PipedReader(writer)) {
            ConsoleDownloader console = new ConsoleDownloader(new BufferedReader(reader), output);
            ConsoleDownloader.TaskState active = new ConsoleDownloader.TaskState(1, "active");
            active.updateStatus(DownloadStatus.DOWNLOADING);
            CountDownLatch completed = new CountDownLatch(1);
            Future<?> monitor = executor.submit(() -> {
                console.monitorDownloads(Arrays.asList(active), completed);
                return null;
            });
            writer.write("sta");
            writer.flush();
            Thread.sleep(200);
            assertEquals("> ", bytes.toString("UTF-8"));

            writer.write("tus\nwait\n");
            writer.flush();
            assertTrue("wait command did not block for the downloads", waiting.await(1, TimeUnit.SECONDS));
            assertFalse(monitor.isDone());
            completed.countDown();
            monitor.get(1, TimeUnit.SECONDS);
            String transcript = bytes.toString("UTF-8");
            assertTrue(transcript.contains("Текущий статус:"));
            assertTrue(transcript.contains("Ожидаю завершения загрузок..."));
            assertTrue(transcript.contains("Итоговый статус:"));
        } finally {
            writer.close();
            executor.shutdownNow();
        }
    }

    private ConsoleDownloader console(String input, ByteArrayOutputStream output) throws Exception {
        return new ConsoleDownloader(new BufferedReader(new StringReader(input)),
                new PrintStream(output, true, "UTF-8"));
    }
}
