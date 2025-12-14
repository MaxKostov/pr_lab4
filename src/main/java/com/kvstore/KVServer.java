package com.kvstore;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * HTTP server for the distributed key-value store.
 * Can run as leader or follower based on configuration.
 */
public class KVServer {
    
    private static final Logger logger = LoggerFactory.getLogger(KVServer.class);
    
    private final Vertx vertx;
    private final boolean isLeader;
    private final int port;
    private final KeyValueStore store;
    private final ReplicationManager replicationManager;
    private final int writeQuorum;
    private HttpServer server;
    
    /**
     * Create a new KVServer.
     * @param vertx the Vert.x instance
     * @param isLeader whether this node is the leader
     * @param port the port to listen on
     * @param followerUrls list of follower URLs (only for leader)
     * @param writeQuorum number of followers required for successful write
     * @param minDelay minimum network delay in seconds
     * @param maxDelay maximum network delay in seconds
     */
    public KVServer(Vertx vertx, boolean isLeader, int port, List<String> followerUrls,
                    int writeQuorum, double minDelay, double maxDelay) {
        this.vertx = vertx;
        this.isLeader = isLeader;
        this.port = port;
        this.store = new KeyValueStore();
        this.writeQuorum = writeQuorum;
        
        if (isLeader && followerUrls != null && !followerUrls.isEmpty()) {
            this.replicationManager = new ReplicationManager(vertx, followerUrls, minDelay, maxDelay);
        } else {
            this.replicationManager = null;
        }
    }
    
    /**
     * Start the HTTP server.
     * @return a Future that completes when the server is started
     */
    public Future<Void> start() {
        Router router = Router.router(vertx);
        
        // Enable body handling for POST requests
        router.route().handler(BodyHandler.create());
        
        // Setup routes
        router.get("/health").handler(this::healthCheck);
        router.get("/get/:key").handler(this::handleGet);
        router.post("/set").handler(this::handleSet);
        router.delete("/delete/:key").handler(this::handleDelete);
        router.get("/all").handler(this::handleGetAll);
        
        // Replication endpoint (only for followers)
        if (!isLeader) {
            router.post("/replicate").handler(this::handleReplicate);
        }
        
        server = vertx.createHttpServer();
        
        return server.requestHandler(router)
                .listen(port, "0.0.0.0")
                .onSuccess(s -> {
                    logger.info("Starting {} on port {}", isLeader ? "LEADER" : "FOLLOWER", port);
                })
                .onFailure(err -> {
                    logger.error("Failed to start server: {}", err.getMessage());
                })
                .mapEmpty();
    }
    
    /**
     * Stop the server.
     * @return a Future that completes when the server is stopped
     */
    public Future<Void> stop() {
        if (replicationManager != null) {
            replicationManager.close();
        }
        if (server != null) {
            return server.close();
        }
        return Future.succeededFuture();
    }
    
    /**
     * Health check endpoint.
     */
    private void healthCheck(RoutingContext ctx) {
        JsonObject response = new JsonObject()
                .put("status", "healthy")
                .put("role", isLeader ? "leader" : "follower")
                .put("timestamp", Instant.now().toString());
        
        ctx.response()
                .putHeader("Content-Type", "application/json")
                .end(response.encode());
    }
    
    /**
     * Handle GET request for a key.
     */
    private void handleGet(RoutingContext ctx) {
        String key = ctx.pathParam("key");
        String value = store.get(key);
        
        if (value == null) {
            ctx.response()
                    .setStatusCode(404)
                    .putHeader("Content-Type", "application/json")
                    .end(new JsonObject().put("error", "Key not found").encode());
            return;
        }
        
        JsonObject response = new JsonObject()
                .put("key", key)
                .put("value", value);
        
        ctx.response()
                .putHeader("Content-Type", "application/json")
                .end(response.encode());
    }
    
    /**
     * Handle SET request (only leader accepts writes).
     */
    private void handleSet(RoutingContext ctx) {
        if (!isLeader) {
            ctx.response()
                    .setStatusCode(403)
                    .putHeader("Content-Type", "application/json")
                    .end(new JsonObject().put("error", "Only leader accepts writes").encode());
            return;
        }
        
        try {
            JsonObject body = ctx.body().asJsonObject();
            String key = body.getString("key");
            String value = body.getString("value");
            
            if (key == null || value == null) {
                ctx.response()
                        .setStatusCode(400)
                        .putHeader("Content-Type", "application/json")
                        .end(new JsonObject().put("error", "Missing key or value").encode());
                return;
            }
            
            // Write to leader's local store
            store.set(key, value);
            
            // Replicate to followers
            if (replicationManager != null) {
                JsonObject operation = new JsonObject()
                        .put("operation", "set")
                        .put("key", key)
                        .put("value", value);
                
                replicationManager.replicate(operation)
                        .onComplete(result -> {
                            int replicatedCount = result.succeeded() ? result.result() : 0;
                            
                            if (replicatedCount < writeQuorum) {
                                logger.warn("Write quorum not met: {}/{}", replicatedCount, writeQuorum);
                                ctx.response()
                                        .setStatusCode(500)
                                        .putHeader("Content-Type", "application/json")
                                        .end(new JsonObject()
                                                .put("error", "Write quorum not met")
                                                .put("replicated", replicatedCount)
                                                .put("required", writeQuorum)
                                                .encode());
                                return;
                            }
                            
                            ctx.response()
                                    .putHeader("Content-Type", "application/json")
                                    .end(new JsonObject()
                                            .put("success", true)
                                            .put("key", key)
                                            .put("value", value)
                                            .put("replicated", replicatedCount)
                                            .encode());
                        });
            } else {
                ctx.response()
                        .putHeader("Content-Type", "application/json")
                        .end(new JsonObject()
                                .put("success", true)
                                .put("key", key)
                                .put("value", value)
                                .put("replicated", 0)
                                .encode());
            }
        } catch (Exception e) {
            logger.error("Error handling SET request: {}", e.getMessage());
            ctx.response()
                    .setStatusCode(400)
                    .putHeader("Content-Type", "application/json")
                    .end(new JsonObject().put("error", "Invalid JSON").encode());
        }
    }
    
    /**
     * Handle DELETE request (only leader accepts writes).
     */
    private void handleDelete(RoutingContext ctx) {
        if (!isLeader) {
            ctx.response()
                    .setStatusCode(403)
                    .putHeader("Content-Type", "application/json")
                    .end(new JsonObject().put("error", "Only leader accepts writes").encode());
            return;
        }
        
        String key = ctx.pathParam("key");
        boolean existed = store.delete(key);
        
        // Replicate to followers
        if (replicationManager != null) {
            JsonObject operation = new JsonObject()
                    .put("operation", "delete")
                    .put("key", key);
            
            replicationManager.replicate(operation)
                    .onComplete(result -> {
                        int replicatedCount = result.succeeded() ? result.result() : 0;
                        
                        if (replicatedCount < writeQuorum) {
                            logger.warn("Write quorum not met: {}/{}", replicatedCount, writeQuorum);
                            ctx.response()
                                    .setStatusCode(500)
                                    .putHeader("Content-Type", "application/json")
                                    .end(new JsonObject()
                                            .put("error", "Write quorum not met")
                                            .put("replicated", replicatedCount)
                                            .put("required", writeQuorum)
                                            .encode());
                            return;
                        }
                        
                        ctx.response()
                                .putHeader("Content-Type", "application/json")
                                .end(new JsonObject()
                                        .put("success", true)
                                        .put("key", key)
                                        .put("existed", existed)
                                        .put("replicated", replicatedCount)
                                        .encode());
                    });
        } else {
            ctx.response()
                    .putHeader("Content-Type", "application/json")
                    .end(new JsonObject()
                            .put("success", true)
                            .put("key", key)
                            .put("existed", existed)
                            .put("replicated", 0)
                            .encode());
        }
    }
    
    /**
     * Handle GET ALL request.
     */
    private void handleGetAll(RoutingContext ctx) {
        Map<String, String> data = store.getAll();
        
        JsonObject dataJson = new JsonObject();
        data.forEach(dataJson::put);
        
        JsonObject response = new JsonObject()
                .put("data", dataJson)
                .put("count", data.size());
        
        ctx.response()
                .putHeader("Content-Type", "application/json")
                .end(response.encode());
    }
    
    /**
     * Handle replication request from leader (only for followers).
     */
    private void handleReplicate(RoutingContext ctx) {
        if (isLeader) {
            ctx.response()
                    .setStatusCode(403)
                    .putHeader("Content-Type", "application/json")
                    .end(new JsonObject().put("error", "Leader does not accept replication").encode());
            return;
        }
        
        try {
            JsonObject operation = ctx.body().asJsonObject();
            String opType = operation.getString("operation");
            String key = operation.getString("key");
            
            if ("set".equals(opType)) {
                String value = operation.getString("value");
                store.set(key, value);
                logger.info("Replicated SET: {}={}", key, value);
            } else if ("delete".equals(opType)) {
                store.delete(key);
                logger.info("Replicated DELETE: {}", key);
            } else {
                ctx.response()
                        .setStatusCode(400)
                        .putHeader("Content-Type", "application/json")
                        .end(new JsonObject().put("error", "Unknown operation").encode());
                return;
            }
            
            ctx.response()
                    .putHeader("Content-Type", "application/json")
                    .end(new JsonObject().put("success", true).encode());
            
        } catch (Exception e) {
            logger.error("Replication error: {}", e.getMessage());
            ctx.response()
                    .setStatusCode(500)
                    .putHeader("Content-Type", "application/json")
                    .end(new JsonObject().put("error", e.getMessage()).encode());
        }
    }
}
