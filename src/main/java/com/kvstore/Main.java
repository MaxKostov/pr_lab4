package com.kvstore;

import io.vertx.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Main entry point for the distributed key-value store.
 * Configures and starts the server based on environment variables.
 */
public class Main {
    
    private static final Logger logger = LoggerFactory.getLogger(Main.class);
    
    public static void main(String[] args) {
        // Read configuration from environment variables
        boolean isLeader = Boolean.parseBoolean(getEnv("IS_LEADER", "false"));
        int port = Integer.parseInt(getEnv("PORT", "8080"));
        
        List<String> followerUrls = Collections.emptyList();
        int writeQuorum = 0;
        double minDelay = 0.0;
        double maxDelay = 0.0;
        
        if (isLeader) {
            String followersEnv = getEnv("FOLLOWER_URLS", "");
            if (!followersEnv.isEmpty()) {
                followerUrls = Arrays.stream(followersEnv.split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .toList();
            }
            
            writeQuorum = Integer.parseInt(getEnv("WRITE_QUORUM", "0"));
            
            // Delays are in milliseconds, convert to seconds
            minDelay = Double.parseDouble(getEnv("MIN_DELAY", "0")) / 1000.0;
            maxDelay = Double.parseDouble(getEnv("MAX_DELAY", "0")) / 1000.0;
        }
        
        // Log configuration
        logger.info("Configuration: is_leader={}, port={}", isLeader, port);
        if (!followerUrls.isEmpty()) {
            logger.info("Follower URLs: {}", followerUrls);
            logger.info("Write quorum: {}", writeQuorum);
            logger.info("Network delay simulation: [{}ms, {}ms]", minDelay * 1000, maxDelay * 1000);
        }
        
        // Create Vert.x instance
        Vertx vertx = Vertx.vertx();
        
        // Create and start server
        KVServer server = new KVServer(vertx, isLeader, port, followerUrls, writeQuorum, minDelay, maxDelay);
        
        server.start()
                .onSuccess(v -> {
                    logger.info("Server started successfully");
                })
                .onFailure(err -> {
                    logger.error("Failed to start server: {}", err.getMessage());
                    System.exit(1);
                });
        
        // Keep the main thread alive
        CountDownLatch latch = new CountDownLatch(1);
        
        // Handle shutdown gracefully
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down...");
            server.stop()
                    .onComplete(result -> {
                        vertx.close();
                        latch.countDown();
                    });
        }));
        
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
    
    /**
     * Get environment variable with default value.
     */
    private static String getEnv(String name, String defaultValue) {
        String value = System.getenv(name);
        return value != null ? value : defaultValue;
    }
}
