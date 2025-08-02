package com.borat.web_search_engine;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Storage implements Runnable {

    private final BlockingQueue<ParsedData> storageQueue;
    private final String outputFilePath;
    private final AtomicInteger pagesStoredCounter = new AtomicInteger(0);

    public Storage(BlockingQueue<ParsedData> storageQueue, String outputFilePath) {
        this.storageQueue = storageQueue;
        this.outputFilePath = outputFilePath;
    }

    @Override
    public void run() {
        try (PrintWriter writer = new PrintWriter(new BufferedWriter(new FileWriter(outputFilePath, true)))) {
            String threadName = Thread.currentThread().getName();
            System.out.printf("[%s] Storage worker started. Writing to %s\n", threadName, outputFilePath);

            while (!Thread.currentThread().isInterrupted()) {
                ParsedData data = storageQueue.poll(1, TimeUnit.SECONDS);

                if (data != null) {
                    pagesStoredCounter.incrementAndGet();
                    System.out.printf("[%s] Storing: %s\n", threadName, data.title());

                    String line = String.format("%s | %s", data.url(), data.title());
                    writer.println(line);

                    // --- SOLUTION 2: Flush the buffer after each write ---
                    writer.flush();
//                    System.out.println("writtennnnnnnnnn");
                }
            }
        } catch (IOException e) {
            System.err.println("Error writing to file: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Storage interrupted. File has been saved.");
        }
    }

    public int getPagesStoredCount() {
        return pagesStoredCounter.get();
    }
}
