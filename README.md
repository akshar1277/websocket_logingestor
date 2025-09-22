# Low-Latency Concurrent WebSocket Log Ingestor

A high-performance WebSocket server implementation in Python that handles concurrent log message ingestion with async processing and database persistence.

## Features

- **Concurrent Client Support**: Handles 100+ simultaneous WebSocket connections
- **Low Latency**: Target response time ≤20ms under light load, ≤100ms under stress
- **Message Validation**: Validates JSON structure and required fields
- **Async Queue Buffer**: Non-blocking message queueing with backpressure protection
- **Database Persistence**: Async SQLite storage with consumer workers
- **Graceful Shutdown**: Proper cleanup with queue draining
- **Error Handling**: Robust error responses without blocking the event loop

## Requirements

- Python 3.11+
- Required packages:
  - `websockets` - WebSocket server implementation
  - `aiosqlite` - Async SQLite database client

## Setup

1. **Install Dependencies**
   ```bash
   pip install websockets aiosqlite
   ```

2. **Verify Python Version**
   ```bash
   python3 --version  # Should be 3.11 or higher
   ```

## Running the Server

Start the WebSocket log ingestor server:

```bash
python3 server.py
```

The server will:
- Start on `localhost:8765` by default
- Initialize SQLite database (`logs.db`)
- Spawn 2 consumer worker tasks
- Begin accepting WebSocket connections

You should see output like:
```
2025-09-19 10:30:00,123 - INFO - Starting WebSocket server on localhost:8765
2025-09-19 10:30:00,124 - INFO - Consumer worker 0 started
2025-09-19 10:30:00,125 - INFO - Consumer worker 1 started
2025-09-19 10:30:00,126 - INFO - WebSocket server is running
```

## Demo Client Usage

### Basic Demo
Run the basic demo with 3 clients sending 5 messages each:

```bash
python3 client.py
```

### Stress Test
Run stress test with custom parameters:

```bash
# 50 clients, 10 messages each (default stress test)
python3 client.py stress

# Custom: 100 clients, 20 messages each
python3 client.py stress 100 20
```

## Message Format

### Valid Message
```json
{
  "level": "info",
  "message": "User signed in"
}
```

**Required Fields:**
- `level` (string): Log level (e.g., "info", "warning", "error", "debug")
- `message` (string): Log message content

### Server Response
**Success (after enqueue):**
```json
{
  "status": "enqueued",
  "qsize": 123
}
```

**Error:**
```json
{
  "error": "Missing required field: level"
}
```

## Performance Characteristics

- **Queue Size**: 1000 messages (configurable)
- **Consumer Workers**: 2 parallel database writers
- **Latency Monitoring**: Logs warnings for responses >100ms
- **Backpressure**: Drops messages when queue is full (non-blocking)

## Database Schema

The server creates a SQLite table to store log messages:

```sql
CREATE TABLE logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    level TEXT NOT NULL,
    message TEXT NOT NULL,
    timestamp REAL NOT NULL
);
```

## Graceful Shutdown

The server handles shutdown signals (`SIGTERM`, `SIGINT`) gracefully:

1. Stops accepting new connections
2. Closes existing client connections
3. Drains the message queue (10s timeout)
4. Stops consumer worker tasks
5. Exits cleanly

To stop the server: `Ctrl+C`

## Architecture Overview

```
WebSocket Clients → Server → Validation → Queue → Workers → SQLite DB
     ↓                ↓                      ↓
   Multiple         Async              Non-blocking
 Concurrent      Functions             Acknowledgment
```

### Key Components

1. **handle_ws_client()**: Manages client connections and message processing
2. **check_msg()**: Validates JSON structure and required fields
3. **msg_queue**: Global async queue that buffers messages (size limit: 1000)
4. **db_worker()**: Async functions that persist messages to database
5. **setup_db()**: Initialize SQLite database for message storage

## Error Handling

The server handles various error conditions without blocking:

- **Invalid JSON**: Returns error response, continues processing
- **Missing Fields**: Validates required fields, sends specific error
- **Queue Full**: Returns "Queue full" error when backpressure applied
- **Database Errors**: Logged but don't affect client responses
- **Connection Errors**: Graceful client disconnect handling

## Testing

### Manual Testing
1. Start the server: `python3 server.py`
2. In another terminal, run: `python3 client.py`
3. Observe real-time message processing and acknowledgments

### Stress Testing
```bash
# Test with 100 concurrent clients
python3 client.py stress 100 15
```

Monitor server logs for:
- Client connection/disconnection messages
- Latency warnings (>100ms)
- Queue size information
- Consumer worker activity

### Database Verification
Check persisted messages:
```bash
sqlite3 logs.db "SELECT COUNT(*) FROM logs;"
sqlite3 logs.db "SELECT * FROM logs LIMIT 10;"
```

## Configuration

Key parameters in `server.py`:

- `queue_size`: Message queue buffer size (default: 1000)
- `num_consumers`: Number of database worker tasks (default: 2)
- `HOST/PORT`: Server binding address (default: localhost:8765)
- `timeout`: Graceful shutdown timeout (default: 10s)

## Troubleshooting

**Connection Refused**: Ensure server is running and port 8765 is available

**High Latency**: Check system load and consider increasing consumer workers

**Queue Full Errors**: Increase queue size or add more consumer workers

**Database Locked**: Ensure only one server instance is running
