package com.logistics.util;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * A tiny thread-safe "append one line to a file" helper. Several worker threads may log at the
 * same time, so {@code writeLine} is synchronized to keep lines from being interleaved.
 * Each line is flushed immediately so you can watch a log live with {@code tail -f}.
 */
public final class LineWriter implements AutoCloseable {

    private final BufferedWriter out;

    public LineWriter(Path file) throws IOException {
        Path parent = file.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.out = Files.newBufferedWriter(file, StandardCharsets.UTF_8);   // truncates old runs
    }

    public synchronized void writeLine(String line) {
        try {
            out.write(line);
            out.newLine();
            out.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void close() {
        try {
            out.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
