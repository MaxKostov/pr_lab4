# Distributed Key-Value Store with Single-Leader Replication (Java)

A distributed key-value store implementation in Java with single-leader replication, semi-synchronous writes, and configurable write quorum. The system demonstrates the trade-offs between consistency and availability in distributed systems.

## Overview

This project implements a distributed key-value store with the following characteristics:

- **Single-Leader Replication**: Only the leader accepts write operations
- **1 Leader + 5 Followers**: Run in separate Docker containers
- **Semi-Synchronous Replication**: Configurable write quorum for durability guarantees
- **Concurrent Request Processing**: Both leader and followers handle requests concurrently using Vert.x
- **Network Simulation**: Configurable network delay simulation [MIN_DELAY, MAX_DELAY]
- **REST API**: JSON-based HTTP communication

## Architecture

```
                                    Client
                                       |
                                       | POST /set
                                       v
                            +----------+----------+
                            |      Leader         |
                            |   (Port 8080)       |
                            +----------+----------+
                                       |
                    +------------------+------------------+
                    |         |         |         |        |
              (replicate)  (replicate) ...              (replicate)
                    |         |         |         |        |
                    v         v         v         v        v
            +--------+  +--------+  +--------+  +--------+  +--------+
            |Follower|  |Follower|  |Follower|  |Follower|  |Follower|
            |  8081  |  |  8082  |  |  8083  |  |  8084  |  |  8085  |
            +--------+  +--------+  +--------+  +--------+  +--------+
```

### Key Design Decisions

1. **Single-Leader Pattern**: Simplifies consistency by having a single source of truth for writes
2. **Semi-Synchronous Replication**: Leader waits for N followers to confirm before responding to client
3. **Concurrent Replication**: Requests sent to followers in parallel using Vert.x async I/O
4. **Network Delay Simulation**: Each follower receives requests with random delays to simulate real-world conditions

## Features

### ✅ Single-Leader Replication
- Only leader accepts writes (POST, DELETE)
- All nodes accept reads (GET)
- Automatic replication to all followers

### ✅ Semi-Synchronous Replication
- Configurable write quorum (WRITE_QUORUM env variable)
- Leader waits for N confirmations before reporting success
- Provides stronger consistency guarantees than async replication

### ✅ Concurrent Processing
- All HTTP requests handled concurrently using Vert.x
- Leader sends replication requests in parallel
- Thread-safe key-value store with ReadWriteLock

### ✅ Network Simulation
- Configurable delay range [MIN_DELAY, MAX_DELAY]
- Each replication request gets random delay
- Simulates real-world network latency

### ✅ Docker Deployment
- 6 containers (1 leader + 5 followers)
- Configuration via environment variables
- Docker Compose for orchestration

## Implementation Details

### Project Structure

```
.
├── src/
│   └── main/
│       ├── java/
│       │   └── com/
│       │       └── kvstore/
│       │           ├── Main.java              # Entry point
│       │           ├── KVServer.java          # HTTP server
│       │           ├── KeyValueStore.java     # Thread-safe storage
│       │           └── ReplicationManager.java # Replication logic
│       └── resources/
│           └── logback.xml                    # Logging config
├── pom.xml                                    # Maven configuration
├── Dockerfile                                 # Container image
├── docker-compose.yml                         # Orchestration
├── test.py                                    # Integration test
├── requirements.txt                           # Python test dependencies
└── README.md                                  # This file
```

### Core Components

#### 1. KeyValueStore Class

Thread-safe in-memory storage with ReadWriteLock:

```java
public class KeyValueStore {
    private final Map<String, String> store;
    private final ReadWriteLock lock;
    
    public String get(String key) {
        lock.readLock().lock();
        try {
            return store.get(key);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public void set(String key, String value) {
        lock.writeLock().lock();
        try {
            store.put(key, value);
        } finally {
            lock.writeLock().unlock();
        }
    }
}
```

#### 2. ReplicationManager Class

Handles concurrent replication with network delay simulation:

```java
public class ReplicationManager {
    public Future<Boolean> replicateToFollower(String followerUrl, JsonObject operation) {
        // Simulate network lag with random delay
        long delayMs = (long) (minDelay + random.nextDouble() * (maxDelay - minDelay)) * 1000;
        
        vertx.setTimer(delayMs, timerId -> {
            webClient.post(port, host, "/replicate")
                .sendJsonObject(operation)
                .onSuccess(response -> promise.complete(response.statusCode() == 200));
        });
        
        return promise.future();
    }
    
    public Future<Integer> replicate(JsonObject operation) {
        // Replicate to all followers concurrently
        List<Future<Boolean>> futures = followerUrls.stream()
            .map(url -> replicateToFollower(url, operation))
            .toList();
        
        return Future.all(futures).map(cf -> /* count successes */);
    }
}
```

#### 3. Semi-Synchronous Write Handler

```java
private void handleSet(RoutingContext ctx) {
    // 1. Write to leader's local store
    store.set(key, value);
    
    // 2. Replicate to followers and wait for confirmations
    replicationManager.replicate(operation)
        .onComplete(result -> {
            int replicatedCount = result.result();
            
            // 3. Check if write quorum is met
            if (replicatedCount < writeQuorum) {
                ctx.response().setStatusCode(500)
                    .end(new JsonObject()
                        .put("error", "Write quorum not met")
                        .put("replicated", replicatedCount)
                        .put("required", writeQuorum).encode());
                return;
            }
            
            // 4. Success - quorum met
            ctx.response().end(new JsonObject()
                .put("success", true)
                .put("replicated", replicatedCount).encode());
        });
}
```

## Setup and Running

### Prerequisites

- Docker and Docker Compose
- Java 17+ (for local development)
- Maven 3.9+ (for local development)
- Python 3.11+ (for running tests)

### 1. Start the Cluster

```bash
# Build and start all containers
docker-compose up --build -d

# Check container status
docker-compose ps

# View logs
docker logs kv-leader
docker logs kv-follower1
```

### 2. Configuration

All configuration is done through environment variables in `docker-compose.yml`:

```yaml
leader:
  environment:
    - IS_LEADER=true
    - PORT=8080
    - FOLLOWER_URLS=http://follower1:8080,http://follower2:8080,...
    - WRITE_QUORUM=3        # Require 3/5 followers to confirm
    - MIN_DELAY=0           # Min network delay in milliseconds
    - MAX_DELAY=1000        # Max network delay in milliseconds
```

| Parameter | Description | Default |
|-----------|-------------|---------|
| IS_LEADER | Whether node is leader | false |
| WRITE_QUORUM | Number of followers required for success | 0 |
| MIN_DELAY | Minimum replication delay (ms) | 0 |
| MAX_DELAY | Maximum replication delay (ms) | 0 |
| FOLLOWER_URLS | Comma-separated list of follower URLs | - |

### 3. Stop the Cluster

```bash
docker-compose down
```

## API Documentation

### Endpoints

| Method | Path | Client | Description |
|--------|------|--------|-------------|
| GET | /health | All clients | Health check and role info |
| GET | /get/{key} | All clients | Read value for a key |
| POST | /set | Clients → Leader | Write key-value pair |
| DELETE | /delete/{key} | Clients → Leader | Delete a key |
| GET | /all | All clients | Get all key-value pairs |
| POST | /replicate | Leader → Followers | Internal replication |

### Example API Calls

#### 1. Health Check

```bash
curl http://localhost:8080/health
```

Response:
```json
{
  "status": "healthy",
  "role": "leader",
  "timestamp": "2025-12-11T12:34:56.789Z"
}
```

#### 2. Write Value (Leader Only)

```bash
curl -X POST http://localhost:8080/set \
  -H "Content-Type: application/json" \
  -d '{"key": "username", "value": "alice"}'
```

Success Response:
```json
{
  "success": true,
  "key": "username",
  "value": "alice",
  "replicated": 5
}
```

Quorum Failure Response (HTTP 500):
```json
{
  "error": "Write quorum not met",
  "replicated": 2,
  "required": 3
}
```

#### 3. Read Value (Any Node)

```bash
# Read from leader
curl http://localhost:8080/get/username

# Read from follower
curl http://localhost:8081/get/username
```

Response:
```json
{
  "key": "username",
  "value": "alice"
}
```

#### 4. Get All Data

```bash
curl http://localhost:8080/all
```

Response:
```json
{
  "data": {
    "username": "alice",
    "email": "alice@example.com",
    "count": "42"
  },
  "count": 3
}
```

#### 5. Delete Value (Leader Only)

```bash
curl -X DELETE http://localhost:8080/delete/username
```

Response:
```json
{
  "success": true,
  "key": "username",
  "existed": true,
  "replicated": 5
}
```

## Testing and Performance Analysis

### Integration Test

The integration test (`test.py`) performs comprehensive testing:

1. **Quorum Configuration**: Tests with WRITE_QUORUM values 1, 2, 3, 4, 5
2. **Concurrent Writes**: Makes ~100 writes (10 keys × 10 writes) concurrently (10 at a time)
3. **Performance Measurement**: Records latency for each write operation
4. **Consistency Verification**: Checks if all replicas match the leader
5. **Visualization**: Generates plot of Write Quorum vs. Average Latency

### Running the Test

```bash
# Create virtual environment (recommended)
python3 -m venv venv
source venv/bin/activate

# Install test dependencies
pip install aiohttp matplotlib

# Run the integration test
python test.py
```

### Expected Results

With network delays configured as [0ms, 1000ms], the following latency pattern emerges:

| Quorum | Avg Latency | Min Latency | Max Latency | Success |
|--------|-------------|-------------|-------------|---------|
| 1 | ~200-300ms | ~50ms | ~500ms | 100% |
| 2 | ~350-450ms | ~150ms | ~650ms | 100% |
| 3 | ~500-600ms | ~300ms | ~800ms | 100% |
| 4 | ~650-750ms | ~450ms | ~950ms | 100% |
| 5 | ~800-900ms | ~600ms | ~1100ms | 100% |

> **Note:** During container restarts in the test, some writes may fail temporarily. This is expected behavior during leader transitions.

### Explanation: Why Latency Increases with Quorum

```
Quorum 1: ████░░░░░░░░░░░ (Wait for fastest)     → Low latency
Quorum 3: ████████░░░░░░░ (Wait for 3rd fastest) → Medium latency
Quorum 5: ██████████████░ (Wait for all)         → High latency
```

**Why This Happens:**

1. **Concurrent Replication**: The leader sends replication requests to ALL 5 followers in parallel
2. **Random Network Delays**: Each follower receives its request after a random delay [0ms, 1000ms]
3. **Waiting for Nth Confirmation**: The leader must wait for the Nth fastest follower (where N = quorum)

## The CAP Theorem Trade-off

```
┌─────────────────────────────────────────────────────────────┐
│                    WRITE QUORUM SPECTRUM                     │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  Quorum = 1     Quorum = 3 (Majority)     Quorum = 5 (All)  │
│      ↓               ↓                         ↓             │
│   ⚡ FAST        🔶 BALANCED              🐌 SLOW            │
│   ⚠️ WEAK       ✅ STRONG                🛡️ STRONGEST        │
│  Consistency    Consistency              Consistency         │
│                                                              │
│  High           Tolerates 2              Cannot tolerate     │
│  Availability   failures                 any failures        │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

**Choosing the Right Quorum:**

- **Quorum = 1**: Use when availability is critical, can tolerate stale reads
- **Quorum = N/2 + 1 (3/5)**: Recommended for most systems - balances consistency and availability
- **Quorum = N (5/5)**: Use when data integrity is critical, can tolerate lower availability

## Technology Stack

- **Java 17**: Modern Java with records and enhanced switch expressions
- **Vert.x 4.5**: Reactive toolkit for building high-performance applications
- **Maven**: Build and dependency management
- **Docker**: Containerization for consistent deployment
- **Python**: Integration testing with async support

## Conclusion

This Java implementation successfully demonstrates:

1. ✅ **Single-Leader Replication**: Clean separation between leader (writes) and followers (replicas)
2. ✅ **Semi-Synchronous Writes**: Configurable quorum provides tunable consistency guarantees
3. ✅ **Concurrent Processing**: Vert.x enables high concurrency on all nodes
4. ✅ **Performance Trade-offs**: Clear relationship between quorum size and latency
5. ✅ **Docker Deployment**: Easy setup and configuration through compose

### Key Learnings

- Higher write quorum → Stronger consistency but higher latency
- Concurrent replication is essential for acceptable performance
- Network delays significantly impact distributed system performance
- Semi-synchronous replication provides middle ground between async and fully synchronous

### Production Considerations

- Implement leader election (Raft consensus)
- Add write-ahead logging for durability
- Implement read quorums for stronger read consistency
- Add monitoring and alerting for quorum failures
- Consider eventual consistency for read replicas
