package ru.downloader.core;

import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class DownloadManagerTest {
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private HttpServer server;
    private DownloadManager manager;
    private ExecutorService serverExecutor;

    @Before
    public void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        serverExecutor = Executors.newCachedThreadPool();
        server.setExecutor(serverExecutor);
        server.start();
        manager = new DownloadManager(2);
    }

    @After
    public void stopServer() {
        manager.close();
        server.stop(0);
        serverExecutor.shutdownNow();
    }

    @Test
    public void downloadsFileAndReportsProgress() throws Exception {
        byte[] body = "download body".getBytes(StandardCharsets.UTF_8);
        server.createContext("/file", exchange -> {
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });

        Path target = temporaryFolder.getRoot().toPath().resolve("download.bin");
        AtomicReference<DownloadResult> result = new AtomicReference<>();
        AtomicInteger lastProgress = new AtomicInteger();
        CountDownLatch completed = new CountDownLatch(1);
        manager.submit(url("/file"), target, 0, listener(result, completed, lastProgress));

        assertTrue("download did not finish", completed.await(5, TimeUnit.SECONDS));
        assertEquals(DownloadStatus.COMPLETED, result.get().getStatus());
        assertEquals(body.length, result.get().getBytesDownloaded());
        assertEquals(body.length, lastProgress.get());
        assertArrayEquals(body, Files.readAllBytes(target));
    }

    @Test
    public void retriesTemporaryHttpFailureButDoesNotRetryNotFound() throws Exception {
        AtomicInteger retryRequests = new AtomicInteger();
        AtomicInteger missingRequests = new AtomicInteger();
        byte[] body = "recovered".getBytes(StandardCharsets.UTF_8);
        server.createContext("/retry", exchange -> {
            if (retryRequests.incrementAndGet() == 1) {
                exchange.sendResponseHeaders(503, -1);
            } else {
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        server.createContext("/missing", exchange -> {
            missingRequests.incrementAndGet();
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });

        AtomicReference<DownloadResult> retryResult = new AtomicReference<>();
        AtomicReference<DownloadResult> missingResult = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(2);
        Path directory = temporaryFolder.getRoot().toPath();
        manager.submit(url("/retry"), directory.resolve("retry.bin"), 1,
                listener(retryResult, completed, new AtomicInteger()));
        manager.submit(url("/missing"), directory.resolve("missing.bin"), 3,
                listener(missingResult, completed, new AtomicInteger()));

        assertTrue("HTTP requests did not finish", completed.await(8, TimeUnit.SECONDS));
        assertEquals(DownloadStatus.COMPLETED, retryResult.get().getStatus());
        assertEquals(2, retryResult.get().getAttempts());
        assertEquals(2, retryRequests.get());
        assertEquals(DownloadStatus.FAILED, missingResult.get().getStatus());
        assertEquals(1, missingResult.get().getAttempts());
        assertEquals(1, missingRequests.get());
        assertFalse(Files.exists(directory.resolve("missing.bin.part")));
    }

    @Test
    public void rejectsTruncatedResponseAndRemovesPartialFile() throws Exception {
        server.createContext("/truncated", exchange -> {
            exchange.sendResponseHeaders(200, 100);
            exchange.getResponseBody().write(new byte[]{1, 2, 3});
            exchange.close();
        });
        Path target = temporaryFolder.getRoot().toPath().resolve("truncated.bin");
        AtomicReference<DownloadResult> result = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(1);
        manager.submit(url("/truncated"), target, 0, listener(result, completed, new AtomicInteger()));

        assertTrue("truncated response did not finish", completed.await(5, TimeUnit.SECONDS));
        assertEquals(DownloadStatus.FAILED, result.get().getStatus());
        assertEquals(1, result.get().getAttempts());
        assertNotNull(result.get().getError());
        assertFalse(result.get().getError().isEmpty());
        assertFalse(Files.exists(target));
        assertFalse(Files.exists(target.resolveSibling("truncated.bin.part")));
    }

    @Test
    public void cancellationOfQueuedAndActiveTasksCompletesExactlyOnce() throws Exception {
        CountDownLatch bodyStarted = new CountDownLatch(1);
        CountDownLatch releaseResponse = new CountDownLatch(1);
        server.createContext("/blocked", exchange -> {
            try {
                exchange.sendResponseHeaders(200, 2);
                exchange.getResponseBody().write(1);
                exchange.getResponseBody().flush();
                bodyStarted.countDown();
                releaseResponse.await(5, TimeUnit.SECONDS);
                exchange.getResponseBody().write(2);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        manager.close();
        manager = new DownloadManager(1);

        CountDownLatch firstCompleted = new CountDownLatch(1);
        AtomicReference<DownloadResult> firstResult = new AtomicReference<>();
        AtomicInteger firstCompletionCalls = new AtomicInteger();
        DownloadHandle first = manager.submit(url("/blocked"),
                temporaryFolder.getRoot().toPath().resolve("first.bin"), 0,
                new DownloadListener() {
                    @Override
                    public void onStatusChanged(DownloadStatus status) {
                    }

                    @Override
                    public void onProgress(long downloadedBytes, long totalBytes) {
                    }

                    @Override
                    public void onComplete(DownloadResult result) {
                        firstResult.set(result);
                        firstCompletionCalls.incrementAndGet();
                        firstCompleted.countDown();
                    }
                });
        assertTrue("first request did not start", bodyStarted.await(5, TimeUnit.SECONDS));

        AtomicReference<DownloadResult> queuedResult = new AtomicReference<>();
        AtomicInteger completionCalls = new AtomicInteger();
        CountDownLatch queuedCompleted = new CountDownLatch(1);
        DownloadHandle queued = manager.submit(url("/blocked"),
                temporaryFolder.getRoot().toPath().resolve("queued.bin"), 0,
                new DownloadListener() {
                    @Override
                    public void onStatusChanged(DownloadStatus status) {
                    }

                    @Override
                    public void onProgress(long downloadedBytes, long totalBytes) {
                    }

                    @Override
                    public void onComplete(DownloadResult result) {
                        queuedResult.set(result);
                        completionCalls.incrementAndGet();
                        queuedCompleted.countDown();
                    }
                });
        first.cancel();
        queued.cancel();

        assertTrue("active cancellation was not reported", firstCompleted.await(2, TimeUnit.SECONDS));
        assertTrue("queued cancellation was not reported", queuedCompleted.await(2, TimeUnit.SECONDS));
        releaseResponse.countDown();
        assertEquals(DownloadStatus.CANCELLED, firstResult.get().getStatus());
        assertEquals(DownloadStatus.CANCELLED, queuedResult.get().getStatus());
        assertEquals(1, firstCompletionCalls.get());
        assertEquals(1, completionCalls.get());
        assertFalse(Files.exists(temporaryFolder.getRoot().toPath().resolve("first.bin")));
        assertFalse(Files.exists(temporaryFolder.getRoot().toPath().resolve("queued.bin")));
    }

    @Test
    public void doesNotRetryLocalFilesystemFailure() throws Exception {
        byte[] body = new byte[]{1, 2, 3};
        server.createContext("/file", exchange -> {
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        Path parentFile = temporaryFolder.getRoot().toPath().resolve("not-a-directory");
        Files.write(parentFile, new byte[]{1});
        AtomicReference<DownloadResult> result = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(1);

        manager.submit(url("/file"), parentFile.resolve("target.bin"), 5,
                listener(result, completed, new AtomicInteger()));

        assertTrue("filesystem failure was not reported", completed.await(5, TimeUnit.SECONDS));
        assertEquals(DownloadStatus.FAILED, result.get().getStatus());
        assertEquals(0, result.get().getAttempts());
        assertTrue(result.get().getError().contains("not-a-directory"));
    }

    @Test
    public void neverRunsMoreTasksThanConfiguredConcurrency() throws Exception {
        AtomicInteger activeRequests = new AtomicInteger();
        AtomicInteger maximumRequests = new AtomicInteger();
        CountDownLatch firstPairStarted = new CountDownLatch(2);
        CountDownLatch releaseRequests = new CountDownLatch(1);
        byte[] body = new byte[]{1};
        server.createContext("/parallel", exchange -> {
            int current = activeRequests.incrementAndGet();
            maximumRequests.accumulateAndGet(current, Math::max);
            firstPairStarted.countDown();
            try {
                releaseRequests.await(5, TimeUnit.SECONDS);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
                activeRequests.decrementAndGet();
            }
        });
        CountDownLatch allCompleted = new CountDownLatch(3);
        for (int i = 0; i < 3; i++) {
            manager.submit(url("/parallel"), temporaryFolder.getRoot().toPath().resolve("parallel-" + i), 0,
                    listener(new AtomicReference<>(), allCompleted, new AtomicInteger()));
        }

        assertTrue("two workers did not start", firstPairStarted.await(5, TimeUnit.SECONDS));
        assertEquals(2, maximumRequests.get());
        releaseRequests.countDown();
        assertTrue("downloads did not finish", allCompleted.await(5, TimeUnit.SECONDS));
        assertEquals(2, maximumRequests.get());
    }

    @Test
    public void rejectsDestinationWithoutFileName() {
        try {
            manager.submit(url("/file"), temporaryFolder.getRoot().toPath().getRoot(), 0,
                    new DownloadListener() {
                        @Override
                        public void onStatusChanged(DownloadStatus status) {
                        }

                        @Override
                        public void onProgress(long downloadedBytes, long totalBytes) {
                        }

                        @Override
                        public void onComplete(DownloadResult result) {
                        }
                    });
            fail("root path must be rejected before scheduling");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("имя файла"));
        }
    }

    @Test
    public void rejectsInvalidUrlWithoutRetry() throws Exception {
        AtomicReference<DownloadResult> result = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(1);
        manager.submit("not a URL", temporaryFolder.getRoot().toPath().resolve("invalid.bin"), 4,
                listener(result, completed, new AtomicInteger()));

        assertTrue("invalid URL was not reported", completed.await(5, TimeUnit.SECONDS));
        assertEquals(DownloadStatus.FAILED, result.get().getStatus());
        assertEquals(1, result.get().getAttempts());
        assertTrue(result.get().getError().contains("Некорректный URL"));
    }

    @Test
    public void sanitizesOutputNameFromUrl() {
        assertEquals("001_bad_name.txt", DownloadManager.fileNameFor("https://example.test/bad%3Fname.txt", 1));
        assertEquals("002_download", DownloadManager.fileNameFor("not a URL", 2));
    }

    @Test
    public void reportEscapesCsvFields() throws Exception {
        DownloadResult result = new DownloadResult("https://example.test/a;\"b", temporaryFolder.getRoot().toPath(),
                DownloadStatus.FAILED, 0, 1, "ошибка; \"тест\"", java.time.Instant.now(), java.time.Instant.now());
        Path report = temporaryFolder.getRoot().toPath().resolve("report.csv");
        DownloadReportWriter.write(report, Arrays.asList(result));

        List<String> lines = Files.readAllLines(report, StandardCharsets.UTF_8);
        assertEquals(2, lines.size());
        assertTrue(lines.get(1).contains("\"https://example.test/a;\"\"b\""));
        assertTrue(lines.get(1).contains("\"ошибка; \"\"тест\"\"\""));
    }

    private DownloadListener listener(AtomicReference<DownloadResult> result, CountDownLatch completed,
                                     AtomicInteger lastProgress) {
        return new DownloadListener() {
            @Override
            public void onStatusChanged(DownloadStatus status) {
            }

            @Override
            public void onProgress(long downloadedBytes, long totalBytes) {
                lastProgress.set((int) downloadedBytes);
            }

            @Override
            public void onComplete(DownloadResult downloadResult) {
                result.set(downloadResult);
                completed.countDown();
            }
        };
    }

    private String url(String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }
}
