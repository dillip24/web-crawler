package com.borat.web_search_engine;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.select.Elements;

import java.net.URI;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

public class Parser implements Runnable {
    private final BlockingQueue<Page> htmlQueue;
    private final BlockingQueue<ParsedData> storageQueue;
    private final BlockingQueue<URI> urlQueue;
    private final Set<URI> visitedUrls;
    private final String domainToCrawl;

    public Parser(BlockingQueue<Page> htmlQueue, BlockingQueue<ParsedData> storageQueue, BlockingQueue<URI> urlQueue, Set<URI> visitedUrls, String domainToCrawl) {
        this.htmlQueue = htmlQueue;
        this.storageQueue = storageQueue;
        this.urlQueue = urlQueue;
        this.visitedUrls = visitedUrls;
        this.domainToCrawl = domainToCrawl;
    }

    @Override
    public void run() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Page page = htmlQueue.poll(1, TimeUnit.SECONDS);

                if (page != null) {
                    // --- SOLUTION: Add a robust try-catch block here ---
                    // This prevents a single bad page from killing the entire thread.
                    try {
                        String threadName = Thread.currentThread().getName();
                        System.out.printf("[%s] Parsing: %s\n", threadName, page.url());

                        Document doc = Jsoup.parse(page.content(), page.url().toString());

                        // Add null checks for safety
                        String title = (doc.title() != null) ? doc.title() : "No Title Found";
                        String bodyText = (doc.body() != null) ? doc.body().text() : "";
                        String contentSample = bodyText.length() > 200 ? bodyText.substring(0, 200) + "..." : bodyText;
                        storageQueue.put(new ParsedData(page.url(), title, contentSample));

                        Elements links = doc.select("a[href]");
                        links.stream()
                                .map(link -> link.absUrl("href"))
                                .filter(url -> !url.isEmpty())
                                .map(this::toURI)
                                .filter(uri -> uri != null && !visitedUrls.contains(uri) && uri.getHost() != null && uri.getHost().endsWith(domainToCrawl))
                                .forEach(uri -> {
                                    if (visitedUrls.add(uri)) {
                                        try {
                                            urlQueue.put(uri);
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                        }
                                    }
                                });
//                        System.out.printf("parsedddddddddddddd: %s\n", page.url());
                    } catch (Exception e) {
                        // Log the error, but allow the thread to continue running.
                        System.err.println("!!! PARSER ERROR on page " + page.url() + ": " + e.getMessage());
                        // e.printStackTrace(); // Uncomment for more detailed debugging
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Parser thread interrupted: " + Thread.currentThread().getName());
        }
    }

    private URI toURI(String url) {
        try {
            return new URI(url);
        } catch (Exception e) {
            return null;
        }
    }
}
