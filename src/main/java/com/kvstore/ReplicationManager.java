package com.kvstore;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.client.WebClientOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Manages replication from leader to followers.
 * Handles concurrent replication with network delay simulation.
 */
public class ReplicationManager {
    
    private static final Logger logger = LoggerFactory.getLogger(ReplicationManager.class);
    
    private final List<String> followerUrls;
    private final WebClient webClient;
    private final double minDelay;
    private final double maxDelay;
    private final Random random;
    private final Vertx vertx;
    
    /**
     * Create a new ReplicationManager.
     * @param vertx the Vert.x instance
     * @param followerUrls list of follower URLs
     * @param minDelay minimum network delay in seconds
     * @param maxDelay maximum network delay in seconds
     */
    public ReplicationManager(Vertx vertx, List<String> followerUrls, double minDelay, double maxDelay) {
        this.vertx = vertx;
        this.followerUrls = followerUrls;
        this.minDelay = minDelay;
        this.maxDelay = maxDelay;
        this.random = new Random();
        
        WebClientOptions options = new WebClientOptions()
                .setConnectTimeout(5000)
                .setIdleTimeout(5);
        this.webClient = WebClient.create(vertx, options);
    }
    
    /**
     * Parse host and port from a URL.
     */
    private record HostPort(String host, int port) {}
    
    private HostPort parseUrl(String url) {
        // Remove protocol prefix
        String hostPort = url.replace("http://", "").replace("https://", "");
        
        // Split host and port
        String[] parts = hostPort.split(":");
        String host = parts[0];
        int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 80;
        
        return new HostPort(host, port);
    }
    
    /**
     * Replicate an operation to a single follower.
     * @param followerUrl the follower URL
     * @param operation the operation to replicate
     * @return a Future that completes with true on success, false on failure
     */
    public Future<Boolean> replicateToFollower(String followerUrl, JsonObject operation) {
        Promise<Boolean> promise = Promise.promise();
        
        // Simulate network delay
        long delayMs = 0;
        if (maxDelay > 0) {
            double delay = minDelay + random.nextDouble() * (maxDelay - minDelay);
            delayMs = (long) (delay * 1000);
            logger.info("Simulating network delay of {}ms for {}", delayMs, followerUrl);
        }
        
        // Schedule the replication after the delay
        vertx.setTimer(delayMs > 0 ? delayMs : 1, timerId -> {
            HostPort hp = parseUrl(followerUrl);
            
            webClient.post(hp.port(), hp.host(), "/replicate")
                    .putHeader("Content-Type", "application/json")
                    .sendJsonObject(operation)
                    .onSuccess(response -> {
                        if (response.statusCode() == 200) {
                            logger.info("Successfully replicated to {}", followerUrl);
                            promise.complete(true);
                        } else {
                            logger.error("Failed to replicate to {}: status {}", followerUrl, response.statusCode());
                            promise.complete(false);
                        }
                    })
                    .onFailure(err -> {
                        logger.error("Error replicating to {}: {}", followerUrl, err.getMessage());
                        promise.complete(false);
                    });
        });
        
        return promise.future();
    }
    
    /**
     * Replicate an operation to all followers concurrently.
     * @param operation the operation to replicate
     * @return a Future with the count of successful replications
     */
    public Future<Integer> replicate(JsonObject operation) {
        if (followerUrls == null || followerUrls.isEmpty()) {
            return Future.succeededFuture(0);
        }
        
        // Create replication tasks for all followers
        List<Future<Boolean>> futures = new ArrayList<>();
        for (String url : followerUrls) {
            futures.add(replicateToFollower(url, operation));
        }
        
        // Wait for all replications to complete
        Promise<Integer> promise = Promise.promise();
        
        Future.all(futures.stream().map(f -> (Future<?>)f).toList())
                .onComplete(result -> {
                    int successCount = 0;
                    
                    for (Future<Boolean> future : futures) {
                        if (future.succeeded() && Boolean.TRUE.equals(future.result())) {
                            successCount++;
                        }
                    }
                    
                    logger.info("Replication completed: {}/{} followers updated", 
                            successCount, followerUrls.size());
                    promise.complete(successCount);
                });
        
        return promise.future();
    }
    
    /**
     * Get the number of followers.
     * @return follower count
     */
    public int getFollowerCount() {
        return followerUrls != null ? followerUrls.size() : 0;
    }
    
    /**
     * Close the web client.
     */
    public void close() {
        if (webClient != null) {
            webClient.close();
        }
    }
}
