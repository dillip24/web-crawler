package com.borat.web_search_engine;

import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import java.util.concurrent.TimeUnit;

@Component
public class CrawlerRunner implements CommandLineRunner {

    private final CrawlerService crawlerService;

    public CrawlerRunner(CrawlerService crawlerService) {
        this.crawlerService = crawlerService;
    }

    @Override
    public void run(String... args) throws Exception {
        // Start the crawler service. This call returns immediately.
        crawlerService.start("https://en.wikipedia.org/wiki/Lamium_purpureum");

        System.out.println("CrawlerRunner: Crawler is running. Monitoring queue sizes for 1 minute.");

        // --- NEW: Diagnostic logging loop ---
        // This loop will run for 60 seconds (12 iterations * 5 seconds).
        for (int i = 0; i < 12; i++) {
            Thread.sleep(TimeUnit.SECONDS.toMillis(5));
            // Print the current size of the queues to visualize the workflow.
            System.out.printf("--> STATUS | HTML Queue: %d, Storage Queue: %d\n",
                    crawlerService.getHtmlQueueSize(),
                    crawlerService.getStorageQueueSize());
        }
        // --- END of Diagnostic logging loop ---

        // After waiting, tell the service to stop.
        crawlerService.stop();

        // Print the final stats.
        crawlerService.printStats();
    }
}
