package com.borat.web_search_engine;

import org.springframework.stereotype.Service;
import java.net.URI;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * CrawlerService orchestrates the multi-stage concurrent pipeline for web crawling.
 * It manages all thread pools, queues, and the startup/shutdown logic.
 */
@Service
public class CrawlerService {

    // Set of URLs that have already been visited (thread-safe).
    private final Set<URI> visitedUrls = ConcurrentHashMap.newKeySet();

    // Queue of URLs to be downloaded.
    private final BlockingQueue<URI> urlQueue = new ArrayBlockingQueue<>(1000);

    // Queue of downloaded HTML pages to be parsed.
    private final BlockingQueue<Page> htmlQueue = new ArrayBlockingQueue<>(1000);

    // Queue of parsed data to be stored.
    private final BlockingQueue<ParsedData> storageQueue = new ArrayBlockingQueue<>(1000);

    // Executor for HTTP requests (rate-limited to 2 threads).
    private final ExecutorService httpExecutor = Executors.newFixedThreadPool(2);

    // Executor for the downloader (uses virtual threads for async IO).
    private final ExecutorService downloaderExecutor = Executors.newVirtualThreadPerTaskExecutor();

    // Custom thread factory for parser threads (named, non-daemon).
    private final ThreadFactory parserThreadFactory = new ThreadFactory() {
        private final AtomicInteger threadNumber = new AtomicInteger(1);
        @Override
        public Thread newThread(Runnable r) {
            // Name threads for easier debugging.
            return new Thread(r, "parser-" + threadNumber.getAndIncrement());
        }
    };

    // Executor for parser workers (one per CPU core).
    private final ExecutorService parserExecutor = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors(),
            parserThreadFactory
    );

    // Executor for storage worker (single thread for sequential writes).
    private final ExecutorService storageExecutor = Executors.newSingleThreadExecutor();

    // Reference to the storage worker.
    private Storage storage;

    // Start time for statistics.
    private long startTime;

    /**
     * Starts the crawler pipeline with the given seed URL.
     * Initializes all workers and queues.
     */
    public void start(String seedUrl) throws Exception {
        System.out.println("Crawler Service: Starting all workers...");
        startTime = System.currentTimeMillis();

        // Parse the seed URL and extract the domain.
        URI initialUri = new URI(seedUrl);
        String domain = initialUri.getHost();
        if (domain == null) {
            throw new IllegalArgumentException("Invalid seed URL: could not determine host.");
        }
        System.out.println("Crawling will be restricted to domain: " + domain);

        // Create and start the storage worker.
        this.storage = new Storage(storageQueue, "crawled_data.txt");
        storageExecutor.submit(storage);

        // Start parser workers (one per CPU core).
        for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
            parserExecutor.submit(new Parser(htmlQueue, storageQueue, urlQueue, visitedUrls, domain));
        }

        // Start the downloader worker (uses shared HTTP executor).
        downloaderExecutor.submit(new Downloader(urlQueue, htmlQueue, httpExecutor));

        // Add the initial seed URL to the queue and mark as visited.
        urlQueue.put(initialUri);
        visitedUrls.add(initialUri);

        System.out.println("Crawler Service: All workers are running.");
    }

    /**
     * Initiates a graceful shutdown of all pipeline stages.
     * Ensures all queues are drained and all tasks are completed.
     */
    public void stop() throws InterruptedException {
        System.out.println("\nCrawler Service: Initiating graceful shutdown...");

        // 1. Stop all producers from creating new work.
        // downloaderExecutor.shutdownNow() interrupts the downloader immediately.
        downloaderExecutor.shutdownNow();
        // httpExecutor.shutdown() allows in-flight HTTP requests to finish.
        httpExecutor.shutdown();
        System.out.println("Producers have been told to stop.");

        // 2. Tell the consumer pools to shut down gracefully.
        // parserExecutor and storageExecutor finish all queued tasks.
        parserExecutor.shutdown();
        storageExecutor.shutdown();
        System.out.println("Consumers have been told to finish their work and stop.");

        // 3. Wait for all pools to terminate (up to 5 minutes).
        System.out.println("Waiting for all tasks to complete...");
        boolean httpTerminated = httpExecutor.awaitTermination(5, TimeUnit.MINUTES);
        boolean parserTerminated = parserExecutor.awaitTermination(5, TimeUnit.MINUTES);
        boolean storageTerminated = storageExecutor.awaitTermination(5, TimeUnit.MINUTES);

        // If any pool did not terminate, force shutdown.
        if (!httpTerminated || !parserTerminated || !storageTerminated) {
            System.err.println("Warning: Some tasks did not terminate within the 5-minute timeout.");
            httpExecutor.shutdownNow();
            parserExecutor.shutdownNow();
            storageExecutor.shutdownNow();
        }

        System.out.println("Crawler Service: Graceful shutdown complete.");
    }

    /**
     * Prints statistics about the crawl: run time, pages crawled, URLs found, and speed.
     */
    public void printStats() {
        long endTime = System.currentTimeMillis();
        long durationSeconds = (endTime - startTime) / 1000;
        int pagesCrawled = (storage != null) ? storage.getPagesStoredCount() : 0;
        int urlsFound = visitedUrls.size();

        System.out.println("\n------------------ CRAWLER STATS ------------------");
        System.out.println("Total Run Time: " + durationSeconds + " seconds");
        System.out.println("Total Pages Crawled (Stored): " + pagesCrawled);
        System.out.println("Total Unique URLs Found: " + urlsFound);
        if (durationSeconds > 0) {
            double pagesPerSecond = (double) pagesCrawled / durationSeconds;
            System.out.printf("Crawl Speed: %.2f pages/second\n", pagesPerSecond);
        }
        System.out.println("---------------------------------------------------\n");
    }

    // Public getter methods for diagnostic logging

    /**
     * Returns the current size of the HTML queue.
     */
    public int getHtmlQueueSize() {
        return htmlQueue.size();
    }

    /**
     * Returns the current size of the storage queue.
     */
    public int getStorageQueueSize() {
        return storageQueue.size();
    }
}
