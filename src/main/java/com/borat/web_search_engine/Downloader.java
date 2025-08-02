package com.borat.web_search_engine;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.*;

public class Downloader implements Runnable {
    private final BlockingQueue<URI> urlQueue;
    private final BlockingQueue<Page> htmlQueue;
    private final HttpClient client;

    /**
     * The constructor now accepts the shared ExecutorService.
     */
    public Downloader(BlockingQueue<URI> urlQueue, BlockingQueue<Page> htmlQueue, ExecutorService httpExecutor) {
        this.urlQueue = urlQueue;
        this.htmlQueue = htmlQueue;

        // It no longer creates its own pool. It uses the one provided.
        this.client = HttpClient.newBuilder()
                .executor(httpExecutor)
                .version(HttpClient.Version.HTTP_2)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }

    @Override
    public void run() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                URI url = urlQueue.poll(1, TimeUnit.SECONDS);

                if (url != null) {
                    Thread.sleep(1000);
                    String threadName = Thread.currentThread().getName();
                    System.out.printf("[%s] Downloading: %s\n", threadName, url);

                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(url)
                            .timeout(Duration.ofSeconds(10))
                            .header("User-Agent", "SimpleJavaCrawler/1.0 (Contact: your-email@example.com)")
                            .build();

                    CompletableFuture<HttpResponse<String>> future = client.sendAsync(request, HttpResponse.BodyHandlers.ofString());

                    future.whenComplete((response, error) -> {
//                        System.out.println("Downloadeddddddd");
                        if (error != null) {
                            // This is expected during shutdown, so we check for the specific exception
                            // to avoid cluttering the log with scary-looking but normal errors.
                            if (!(error.getCause() instanceof RejectedExecutionException)) {
                                System.err.printf("[%s] Error downloading %s: %s\n", threadName, url, error.getMessage());
                            }
                            return;
                        }
                        if (response.statusCode() == 200 && response.body() != null) {
                            try {
                                htmlQueue.put(new Page(url, response.body()));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    });
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Downloader interrupted.");
        }
    }
}
