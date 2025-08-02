package com.borat.web_search_engine;

import java.net.URI;

/**
 * ParsedData represents the parsed information from a web page, including its URL, title, and a content sample.
 */
public record ParsedData(URI url, String title, String contentSample) {}