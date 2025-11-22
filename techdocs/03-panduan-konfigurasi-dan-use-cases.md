# Panduan Konfigurasi dan Use Cases NATS JetStream

## Daftar Isi
1. [Setup Awal](#setup-awal)
2. [Use Case 1: Work Queue untuk Background Jobs](#use-case-1-work-queue-untuk-background-jobs)
3. [Use Case 2: Event Sourcing untuk Audit Log](#use-case-2-event-sourcing-untuk-audit-log)
4. [Use Case 3: Real-time Notifications](#use-case-3-real-time-notifications)
5. [Use Case 4: Data Pipeline dengan Stream Chaining](#use-case-4-data-pipeline-dengan-stream-chaining)
6. [Use Case 5: High Availability Cluster](#use-case-5-high-availability-cluster)
7. [Use Case 6: Geographic Replication](#use-case-6-geographic-replication)
8. [Use Case 7: Rate-Limited Processing](#use-case-7-rate-limited-processing)
9. [Use Case 8: Dead Letter Queue](#use-case-8-dead-letter-queue)
10. [Monitoring dan Troubleshooting](#monitoring-dan-troubleshooting)

---

## Setup Awal

### 1. Instalasi menggunakan Docker

Repository ini menyediakan Docker setup yang ready-to-use.

#### Single Node Setup

```bash
# Build Docker image
docker build -t nats-jetstream .

# Run single node dengan JetStream enabled
docker run -d \
  --name nats \
  -p 4222:4222 \
  -p 8222:8222 \
  -v $(pwd)/data:/data \
  nats-jetstream -js
```

#### 3-Node Cluster Setup (Recommended untuk Production)

```bash
# Gunakan docker-compose yang sudah disediakan
docker-compose up -d

# Verify cluster health
docker-compose exec n1 nats-server --signal status
```

File `docker-compose.yaml` mendefinisikan:
- 3 nodes (n1, n2, n3) dengan JetStream enabled
- Cluster routes untuk inter-node communication
- Persistent volumes untuk durability
- Exposed ports: 4222-4224 (NATS), 8222-8224 (Monitoring)

```yaml
# docker-compose.yaml structure
services:
  n1:
    image: nats-jetstream
    command: |
      -n n1
      -js
      -sd /data
      -p 4222
      -m 8222
      -cluster nats://0.0.0.0:4245
      -routes nats://n2:4245,nats://n3:4245
    ports:
      - "4222:4222"
      - "8222:8222"
    volumes:
      - ./data/n1:/data

  n2:
    # Similar configuration untuk node 2

  n3:
    # Similar configuration untuk node 3
```

### 2. Instalasi NATS CLI

NATS CLI diperlukan untuk management dan monitoring.

```bash
# Install menggunakan Go
go install github.com/nats-io/natscli/nats@latest

# Atau download binary
curl -L https://github.com/nats-io/natscli/releases/latest/download/nats-linux-amd64.zip -o nats.zip
unzip nats.zip
sudo mv nats /usr/local/bin/

# Verify installation
nats --version
```

### 3. Koneksi ke Server

```bash
# Connect ke local server
nats context save local \
  --server nats://localhost:4222 \
  --description "Local NATS Server"

# Select context
nats context select local

# Test connection
nats server info
```

### 4. Enable JetStream di Server

Jika menggunakan instalasi manual (non-Docker):

```bash
# nats-server.conf
jetstream {
    store_dir: "/data/jetstream"
    max_memory_store: 1GB
    max_file_store: 10GB
}

# Start server
nats-server -c nats-server.conf
```

---

## Use Case 1: Work Queue untuk Background Jobs

### Scenario
Aplikasi e-commerce perlu memproses pesanan secara asynchronous:
- Order validation
- Payment processing
- Inventory update
- Email notification

Multiple workers dapat process jobs secara parallel untuk scalability.

### Architecture

```
Web Server → Publish ke "orders.new" → Stream ORDERS → Pull Consumers → Worker Pool
```

### Step 1: Buat Stream dengan WorkQueue Retention

```bash
# Buat stream untuk orders
nats stream add ORDERS \
  --subjects "orders.>" \
  --retention work \
  --storage file \
  --max-msgs=-1 \
  --max-bytes=1GB \
  --max-age=24h \
  --max-msg-size=1MB \
  --discard old \
  --dupe-window=2m \
  --replicas=3

# Verify
nats stream info ORDERS
```

**Penjelasan Konfigurasi:**
- `--retention work`: Message dihapus setelah di-ack oleh worker manapun
- `--storage file`: Persistent storage (survive restarts)
- `--max-age=24h`: Safety limit - delete messages older than 24h
- `--dupe-window=2m`: Prevent duplicate orders dalam 2 menit
- `--replicas=3`: High availability dengan 3 copies

### Step 2: Buat Consumer untuk Workers

```bash
# Buat durable pull consumer
nats consumer add ORDERS WORKERS \
  --pull \
  --deliver all \
  --ack explicit \
  --max-deliver=5 \
  --wait=30s \
  --max-ack-pending=100 \
  --replay instant

# Verify
nats consumer info ORDERS WORKERS
```

**Penjelasan Konfigurasi:**
- `--pull`: Workers pull messages on-demand (better backpressure)
- `--deliver all`: Process all messages dari awal (idempotent workers)
- `--ack explicit`: Workers harus explicitly ack setelah success
- `--max-deliver=5`: Retry maksimal 5x, kemudian discard
- `--max-ack-pending=100`: Flow control - max 100 unacked messages

### Step 3: Publisher (Web Server)

```go
package main

import (
    "encoding/json"
    "fmt"
    "log"
    "github.com/nats-io/nats.go"
)

type Order struct {
    OrderID   string  `json:"order_id"`
    UserID    string  `json:"user_id"`
    Items     []Item  `json:"items"`
    Total     float64 `json:"total"`
}

type Item struct {
    SKU      string  `json:"sku"`
    Quantity int     `json:"quantity"`
    Price    float64 `json:"price"`
}

func publishOrder(nc *nats.Conn, order *Order) error {
    // Get JetStream context
    js, err := nc.JetStream()
    if err != nil {
        return err
    }

    // Serialize order
    data, err := json.Marshal(order)
    if err != nil {
        return err
    }

    // Publish dengan message ID untuk deduplication
    msg := &nats.Msg{
        Subject: "orders.new",
        Data:    data,
        Header:  nats.Header{
            "Nats-Msg-Id": []string{order.OrderID},
        },
    }

    // Publish dan wait for ack
    pubAck, err := js.PublishMsg(msg)
    if err != nil {
        return err
    }

    if pubAck.Duplicate {
        log.Printf("Duplicate order detected: %s (seq: %d)", order.OrderID, pubAck.Sequence)
    } else {
        log.Printf("Order published: %s (seq: %d)", order.OrderID, pubAck.Sequence)
    }

    return nil
}

func main() {
    // Connect to NATS
    nc, err := nats.Connect("nats://localhost:4222")
    if err != nil {
        log.Fatal(err)
    }
    defer nc.Close()

    // Example order
    order := &Order{
        OrderID: "ORD-12345",
        UserID:  "USR-789",
        Items: []Item{
            {SKU: "ITEM-001", Quantity: 2, Price: 29.99},
            {SKU: "ITEM-002", Quantity: 1, Price: 49.99},
        },
        Total: 109.97,
    }

    // Publish
    if err := publishOrder(nc, order); err != nil {
        log.Fatal(err)
    }

    fmt.Println("Order published successfully")
}
```

### Step 4: Consumer (Worker)

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "log"
    "time"
    "github.com/nats-io/nats.go"
)

type OrderProcessor struct {
    nc *nats.Conn
    js nats.JetStreamContext
}

func NewOrderProcessor(nc *nats.Conn) (*OrderProcessor, error) {
    js, err := nc.JetStream()
    if err != nil {
        return nil, err
    }

    return &OrderProcessor{
        nc: nc,
        js: js,
    }, nil
}

func (p *OrderProcessor) processOrder(order *Order) error {
    log.Printf("Processing order: %s", order.OrderID)

    // Step 1: Validate order
    if err := p.validateOrder(order); err != nil {
        return fmt.Errorf("validation failed: %w", err)
    }

    // Step 2: Process payment
    if err := p.processPayment(order); err != nil {
        return fmt.Errorf("payment failed: %w", err)
    }

    // Step 3: Update inventory
    if err := p.updateInventory(order); err != nil {
        return fmt.Errorf("inventory update failed: %w", err)
    }

    // Step 4: Send confirmation email
    if err := p.sendConfirmation(order); err != nil {
        // Non-critical - log but don't fail
        log.Printf("Warning: failed to send confirmation email: %v", err)
    }

    log.Printf("Order processed successfully: %s", order.OrderID)
    return nil
}

func (p *OrderProcessor) validateOrder(order *Order) error {
    // Validation logic
    if order.OrderID == "" {
        return fmt.Errorf("missing order ID")
    }
    if len(order.Items) == 0 {
        return fmt.Errorf("no items in order")
    }
    return nil
}

func (p *OrderProcessor) processPayment(order *Order) error {
    // Payment processing logic
    time.Sleep(100 * time.Millisecond) // Simulate API call
    return nil
}

func (p *OrderProcessor) updateInventory(order *Order) error {
    // Inventory update logic
    time.Sleep(50 * time.Millisecond) // Simulate DB update
    return nil
}

func (p *OrderProcessor) sendConfirmation(order *Order) error {
    // Email sending logic
    time.Sleep(30 * time.Millisecond) // Simulate email service
    return nil
}

func (p *OrderProcessor) Start(ctx context.Context, numWorkers int) error {
    // Subscribe to pull consumer
    sub, err := p.js.PullSubscribe("orders.>", "WORKERS")
    if err != nil {
        return err
    }

    // Start worker pool
    for i := 0; i < numWorkers; i++ {
        go p.worker(ctx, sub, i)
    }

    <-ctx.Done()
    return nil
}

func (p *OrderProcessor) worker(ctx context.Context, sub *nats.Subscription, workerID int) {
    log.Printf("Worker %d started", workerID)

    for {
        select {
        case <-ctx.Done():
            log.Printf("Worker %d stopped", workerID)
            return
        default:
        }

        // Fetch next message (batch of 1)
        msgs, err := sub.Fetch(1, nats.Context(ctx))
        if err != nil {
            if err == context.Canceled {
                return
            }
            log.Printf("Worker %d: fetch error: %v", workerID, err)
            time.Sleep(1 * time.Second)
            continue
        }

        if len(msgs) == 0 {
            continue
        }

        msg := msgs[0]

        // Parse order
        var order Order
        if err := json.Unmarshal(msg.Data, &order); err != nil {
            log.Printf("Worker %d: failed to parse order: %v", workerID, err)
            msg.Nak() // Negative ack - will be redelivered
            continue
        }

        // Process order
        if err := p.processOrder(&order); err != nil {
            log.Printf("Worker %d: failed to process order %s: %v", workerID, order.OrderID, err)

            // Check delivery count
            meta, _ := msg.Metadata()
            if meta.NumDelivered >= 5 {
                log.Printf("Worker %d: order %s exceeded max retries, terminating", workerID, order.OrderID)
                msg.Term() // Terminate - don't redeliver
            } else {
                log.Printf("Worker %d: order %s will be retried (attempt %d/5)", workerID, order.OrderID, meta.NumDelivered)
                msg.Nak() // Will be redelivered after AckWait
            }
            continue
        }

        // Success - acknowledge
        if err := msg.Ack(); err != nil {
            log.Printf("Worker %d: failed to ack message: %v", workerID, err)
        }
    }
}

func main() {
    // Connect to NATS
    nc, err := nats.Connect("nats://localhost:4222")
    if err != nil {
        log.Fatal(err)
    }
    defer nc.Close()

    // Create processor
    processor, err := NewOrderProcessor(nc)
    if err != nil {
        log.Fatal(err)
    }

    // Start worker pool (5 workers)
    ctx := context.Background()
    if err := processor.Start(ctx, 5); err != nil {
        log.Fatal(err)
    }
}
```

### Step 5: Monitoring

```bash
# Monitor stream status
nats stream info ORDERS

# Monitor consumer status
nats consumer info ORDERS WORKERS

# Watch consumer in real-time
watch -n 1 'nats consumer info ORDERS WORKERS'

# Check for pending/redelivered messages
nats consumer next ORDERS WORKERS --count=10
```

**Key Metrics untuk Monitor:**
- `num_ack_pending`: Should stay below max-ack-pending
- `num_redelivered`: High values indicate processing failures
- `num_pending`: Number of unprocessed messages

---

## Use Case 2: Event Sourcing untuk Audit Log

### Scenario
Financial application memerlukan complete audit trail:
- Setiap transaksi disimpan sebagai immutable event
- Dapat replay events untuk debugging
- Multiple services consume events untuk different purposes
- Retention: 7 years untuk compliance

### Architecture

```
Transaction Service → Publish Events → Stream TRANSACTIONS → Multiple Consumers
                                                              ├─ Accounting System
                                                              ├─ Fraud Detection
                                                              └─ Analytics
```

### Step 1: Buat Stream dengan Limits Retention

```bash
# Buat stream untuk transactions
nats stream add TRANSACTIONS \
  --subjects "transactions.>" \
  --retention limits \
  --storage file \
  --max-msgs=-1 \
  --max-bytes=100GB \
  --max-age=2555d \
  --max-msg-size=10MB \
  --discard old \
  --replicas=3

# Verify
nats stream info TRANSACTIONS
```

**Penjelasan Konfigurasi:**
- `--retention limits`: Keep messages until limits reached
- `--max-age=2555d`: 7 years retention untuk compliance
- `--max-bytes=100GB`: Total size limit
- `--discard old`: When limit reached, discard oldest

### Step 2: Buat Multiple Consumers untuk Different Purposes

#### Consumer 1: Accounting System (Process All Events)

```bash
nats consumer add TRANSACTIONS ACCOUNTING \
  --deliver all \
  --ack explicit \
  --pull \
  --replay instant \
  --max-ack-pending=1000
```

#### Consumer 2: Fraud Detection (Only New Events)

```bash
nats consumer add TRANSACTIONS FRAUD_DETECTION \
  --deliver new \
  --ack explicit \
  --pull \
  --replay instant \
  --filter "transactions.transfer" \
  --max-ack-pending=500
```

#### Consumer 3: Analytics (Replay at Original Speed)

```bash
nats consumer add TRANSACTIONS ANALYTICS \
  --deliver all \
  --ack none \
  --pull \
  --replay original
```

### Step 3: Publisher (Transaction Service)

```go
package main

import (
    "encoding/json"
    "fmt"
    "time"
    "github.com/nats-io/nats.go"
)

type TransactionEvent struct {
    EventID       string    `json:"event_id"`
    EventType     string    `json:"event_type"` // "created", "approved", "settled"
    TransactionID string    `json:"transaction_id"`
    Timestamp     time.Time `json:"timestamp"`
    FromAccount   string    `json:"from_account"`
    ToAccount     string    `json:"to_account"`
    Amount        float64   `json:"amount"`
    Currency      string    `json:"currency"`
    Metadata      map[string]interface{} `json:"metadata,omitempty"`
}

type TransactionService struct {
    js nats.JetStreamContext
}

func (s *TransactionService) PublishEvent(event *TransactionEvent) error {
    // Subject pattern: transactions.{type}.{transaction_id}
    subject := fmt.Sprintf("transactions.%s.%s", event.EventType, event.TransactionID)

    // Serialize event
    data, err := json.Marshal(event)
    if err != nil {
        return err
    }

    // Publish dengan message ID untuk deduplication
    msg := &nats.Msg{
        Subject: subject,
        Data:    data,
        Header: nats.Header{
            "Nats-Msg-Id": []string{event.EventID},
            "Content-Type": []string{"application/json"},
            "Event-Type": []string{event.EventType},
            "Transaction-ID": []string{event.TransactionID},
        },
    }

    _, err = s.js.PublishMsg(msg)
    return err
}

func main() {
    nc, _ := nats.Connect("nats://localhost:4222")
    defer nc.Close()

    js, _ := nc.JetStream()
    service := &TransactionService{js: js}

    // Example: Transfer transaction with 3 events
    transactionID := "TXN-12345"

    // Event 1: Transaction created
    service.PublishEvent(&TransactionEvent{
        EventID:       "EVT-001",
        EventType:     "created",
        TransactionID: transactionID,
        Timestamp:     time.Now(),
        FromAccount:   "ACC-111",
        ToAccount:     "ACC-222",
        Amount:        1000.00,
        Currency:      "USD",
        Metadata: map[string]interface{}{
            "initiated_by": "user@example.com",
        },
    })

    time.Sleep(100 * time.Millisecond)

    // Event 2: Transaction approved
    service.PublishEvent(&TransactionEvent{
        EventID:       "EVT-002",
        EventType:     "approved",
        TransactionID: transactionID,
        Timestamp:     time.Now(),
        FromAccount:   "ACC-111",
        ToAccount:     "ACC-222",
        Amount:        1000.00,
        Currency:      "USD",
        Metadata: map[string]interface{}{
            "approved_by": "manager@example.com",
        },
    })

    time.Sleep(100 * time.Millisecond)

    // Event 3: Transaction settled
    service.PublishEvent(&TransactionEvent{
        EventID:       "EVT-003",
        EventType:     "settled",
        TransactionID: transactionID,
        Timestamp:     time.Now(),
        FromAccount:   "ACC-111",
        ToAccount:     "ACC-222",
        Amount:        1000.00,
        Currency:      "USD",
        Metadata: map[string]interface{}{
            "settlement_id": "SETT-999",
        },
    })

    fmt.Println("Transaction events published")
}
```

### Step 4: Consumer - Event Replay untuk Debugging

```go
package main

import (
    "encoding/json"
    "fmt"
    "log"
    "time"
    "github.com/nats-io/nats.go"
)

func replayTransactionHistory(js nats.JetStreamContext, transactionID string) error {
    // Create ephemeral consumer untuk replay
    consumerName := fmt.Sprintf("REPLAY_%s_%d", transactionID, time.Now().Unix())

    // Subscribe dengan filter untuk specific transaction
    filterSubject := fmt.Sprintf("transactions.*.%s", transactionID)

    sub, err := js.PullSubscribe(filterSubject, consumerName, nats.DeliverAll())
    if err != nil {
        return err
    }
    defer sub.Unsubscribe()

    fmt.Printf("Replaying history for transaction: %s\n", transactionID)
    fmt.Println("================================================")

    eventCount := 0

    // Fetch all events
    for {
        msgs, err := sub.Fetch(10, nats.MaxWait(1*time.Second))
        if err != nil {
            if err == nats.ErrTimeout {
                break // No more messages
            }
            return err
        }

        for _, msg := range msgs {
            var event TransactionEvent
            if err := json.Unmarshal(msg.Data, &event); err != nil {
                log.Printf("Failed to parse event: %v", err)
                continue
            }

            eventCount++
            fmt.Printf("\n[Event %d] %s\n", eventCount, event.EventType)
            fmt.Printf("  Event ID:    %s\n", event.EventID)
            fmt.Printf("  Timestamp:   %s\n", event.Timestamp.Format(time.RFC3339))
            fmt.Printf("  From:        %s\n", event.FromAccount)
            fmt.Printf("  To:          %s\n", event.ToAccount)
            fmt.Printf("  Amount:      %.2f %s\n", event.Amount, event.Currency)
            if len(event.Metadata) > 0 {
                fmt.Printf("  Metadata:    %+v\n", event.Metadata)
            }

            // Get message metadata
            meta, _ := msg.Metadata()
            fmt.Printf("  Stream Seq:  %d\n", meta.Sequence.Stream)
            fmt.Printf("  Stored:      %s\n", meta.Timestamp.Format(time.RFC3339))

            msg.Ack()
        }

        if len(msgs) == 0 {
            break
        }
    }

    fmt.Println("\n================================================")
    fmt.Printf("Total events: %d\n", eventCount)

    return nil
}

func main() {
    nc, _ := nats.Connect("nats://localhost:4222")
    defer nc.Close()

    js, _ := nc.JetStream()

    // Replay specific transaction
    if err := replayTransactionHistory(js, "TXN-12345"); err != nil {
        log.Fatal(err)
    }
}
```

### Step 5: Snapshot Query - Get State at Specific Time

```bash
# Query messages dari specific time range
nats stream get TRANSACTIONS --last-for="transactions.*.TXN-12345"

# Get message at specific sequence
nats stream get TRANSACTIONS 12345

# Purge messages older than specific date (for maintenance)
nats stream purge TRANSACTIONS --seq=100000
```

---

## Use Case 3: Real-time Notifications

### Scenario
Social media application dengan real-time notifications:
- User posts, likes, comments trigger notifications
- Multiple notification channels (web, mobile, email)
- Each user only receives their own notifications
- Interest-based retention (delete when no active sessions)

### Architecture

```
App Backend → Publish "notifications.{user_id}" → Stream NOTIFICATIONS → Push Consumers
                                                                          ├─ WebSocket Handler
                                                                          ├─ Mobile Push
                                                                          └─ Email Digest
```

### Step 1: Buat Stream dengan Interest Retention

```bash
nats stream add NOTIFICATIONS \
  --subjects "notifications.>" \
  --retention interest \
  --storage memory \
  --max-age=1h \
  --max-msgs-per-subject=100 \
  --discard old \
  --replicas=3
```

**Penjelasan:**
- `--retention interest`: Delete when no consumers interested
- `--storage memory`: Fast access (not critical data)
- `--max-age=1h`: Delete after 1 hour anyway
- `--max-msgs-per-subject=100`: Max 100 notifications per user

### Step 2: Buat Push Consumer per User Session

```go
package main

import (
    "encoding/json"
    "fmt"
    "log"
    "github.com/nats-io/nats.go"
)

type Notification struct {
    NotificationID string `json:"notification_id"`
    UserID         string `json:"user_id"`
    Type           string `json:"type"` // "like", "comment", "mention"
    Title          string `json:"title"`
    Message        string `json:"message"`
    Link           string `json:"link,omitempty"`
    Timestamp      int64  `json:"timestamp"`
}

type NotificationSubscriber struct {
    nc       *nats.Conn
    js       nats.JetStreamContext
    userID   string
    sub      *nats.Subscription
    callback func(*Notification)
}

func NewNotificationSubscriber(nc *nats.Conn, userID string, callback func(*Notification)) (*NotificationSubscriber, error) {
    js, err := nc.JetStream()
    if err != nil {
        return nil, err
    }

    return &NotificationSubscriber{
        nc:       nc,
        js:       js,
        userID:   userID,
        callback: callback,
    }, nil
}

func (s *NotificationSubscriber) Subscribe() error {
    // Create ephemeral push consumer untuk this user session
    // Subject filter: hanya notifications untuk user ini
    filterSubject := fmt.Sprintf("notifications.%s", s.userID)

    // Generate unique delivery subject
    deliverSubject := fmt.Sprintf("_INBOX.notifications.%s.%s", s.userID, nats.NewInbox())

    // Subscribe dengan JetStream
    sub, err := s.js.Subscribe(
        filterSubject,
        s.messageHandler,
        nats.DeliverNew(),           // Only new notifications
        nats.AckExplicit(),
        nats.ManualAck(),
        nats.DeliverSubject(deliverSubject),
        nats.IdleHeartbeat(30*time.Second), // Detect connection loss
        nats.EnableFlowControl(),
    )
    if err != nil {
        return err
    }

    s.sub = sub
    log.Printf("Subscribed to notifications for user: %s", s.userID)
    return nil
}

func (s *NotificationSubscriber) messageHandler(msg *nats.Msg) {
    // Parse notification
    var notif Notification
    if err := json.Unmarshal(msg.Data, &notif); err != nil {
        log.Printf("Failed to parse notification: %v", err)
        msg.Nak()
        return
    }

    // Call user callback
    s.callback(&notif)

    // Acknowledge
    msg.Ack()
}

func (s *NotificationSubscriber) Unsubscribe() error {
    if s.sub != nil {
        return s.sub.Unsubscribe()
    }
    return nil
}

// Example usage: WebSocket handler
func main() {
    nc, _ := nats.Connect("nats://localhost:4222")
    defer nc.Close()

    userID := "user123"

    // Create subscriber
    subscriber, err := NewNotificationSubscriber(nc, userID, func(notif *Notification) {
        // Send to WebSocket
        fmt.Printf("[%s] %s: %s\n", notif.Type, notif.Title, notif.Message)

        // In real app, would send to WebSocket connection:
        // ws.WriteJSON(notif)
    })
    if err != nil {
        log.Fatal(err)
    }

    // Subscribe
    if err := subscriber.Subscribe(); err != nil {
        log.Fatal(err)
    }

    // Keep running
    select {}
}
```

### Step 3: Publisher - Trigger Notifications

```go
func publishNotification(js nats.JetStreamContext, notif *Notification) error {
    subject := fmt.Sprintf("notifications.%s", notif.UserID)

    data, err := json.Marshal(notif)
    if err != nil {
        return err
    }

    _, err = js.Publish(subject, data)
    return err
}

// Example: User likes a post
func handlePostLike(js nats.JetStreamContext, postOwnerID string, likerName string) {
    notif := &Notification{
        NotificationID: generateID(),
        UserID:         postOwnerID,
        Type:           "like",
        Title:          "New Like",
        Message:        fmt.Sprintf("%s liked your post", likerName),
        Link:           "/posts/123",
        Timestamp:      time.Now().Unix(),
    }

    publishNotification(js, notif)
}
```

---

## Use Case 4: Data Pipeline dengan Stream Chaining

### Scenario
IoT data processing pipeline:
- Sensors publish raw data
- Processing service transforms data
- Transformed data stored untuk analytics
- Alerts generated untuk anomalies

### Architecture

```
IoT Devices → RAW_SENSOR_DATA → Processing Service → PROCESSED_DATA → Analytics
                                                    └─> ALERTS
```

### Step 1: Setup Streams

```bash
# Stream 1: Raw sensor data (short retention)
nats stream add RAW_SENSOR_DATA \
  --subjects "sensors.raw.>" \
  --retention limits \
  --storage file \
  --max-age=1h \
  --max-bytes=10GB \
  --replicas=3

# Stream 2: Processed data (long retention)
nats stream add PROCESSED_DATA \
  --subjects "sensors.processed.>" \
  --retention limits \
  --storage file \
  --max-age=30d \
  --max-bytes=100GB \
  --replicas=3

# Stream 3: Alerts (interest-based)
nats stream add ALERTS \
  --subjects "alerts.>" \
  --retention interest \
  --storage memory \
  --max-age=24h \
  --replicas=3
```

### Step 2: Processing Service

```go
package main

import (
    "context"
    "encoding/json"
    "log"
    "github.com/nats-io/nats.go"
)

type RawSensorData struct {
    SensorID  string  `json:"sensor_id"`
    Timestamp int64   `json:"timestamp"`
    Values    []float64 `json:"values"` // Raw readings
}

type ProcessedData struct {
    SensorID  string  `json:"sensor_id"`
    Timestamp int64   `json:"timestamp"`
    Average   float64 `json:"average"`
    Min       float64 `json:"min"`
    Max       float64 `json:"max"`
    StdDev    float64 `json:"std_dev"`
}

type Alert struct {
    SensorID    string `json:"sensor_id"`
    Timestamp   int64  `json:"timestamp"`
    Severity    string `json:"severity"`
    Message     string `json:"message"`
    Value       float64 `json:"value"`
    Threshold   float64 `json:"threshold"`
}

type DataProcessor struct {
    js nats.JetStreamContext
}

func (p *DataProcessor) Process(raw *RawSensorData) error {
    // 1. Process raw data
    processed := p.transform(raw)

    // 2. Publish processed data
    if err := p.publishProcessed(processed); err != nil {
        return err
    }

    // 3. Check for alerts
    if alert := p.checkAlerts(processed); alert != nil {
        if err := p.publishAlert(alert); err != nil {
            log.Printf("Failed to publish alert: %v", err)
        }
    }

    return nil
}

func (p *DataProcessor) transform(raw *RawSensorData) *ProcessedData {
    // Calculate statistics
    sum := 0.0
    min := raw.Values[0]
    max := raw.Values[0]

    for _, v := range raw.Values {
        sum += v
        if v < min {
            min = v
        }
        if v > max {
            max = v
        }
    }

    avg := sum / float64(len(raw.Values))

    // Calculate std deviation
    variance := 0.0
    for _, v := range raw.Values {
        variance += (v - avg) * (v - avg)
    }
    stdDev := math.Sqrt(variance / float64(len(raw.Values)))

    return &ProcessedData{
        SensorID:  raw.SensorID,
        Timestamp: raw.Timestamp,
        Average:   avg,
        Min:       min,
        Max:       max,
        StdDev:    stdDev,
    }
}

func (p *DataProcessor) checkAlerts(data *ProcessedData) *Alert {
    // Example: Alert if average > threshold
    threshold := 80.0
    if data.Average > threshold {
        return &Alert{
            SensorID:  data.SensorID,
            Timestamp: data.Timestamp,
            Severity:  "WARNING",
            Message:   "Sensor reading above threshold",
            Value:     data.Average,
            Threshold: threshold,
        }
    }
    return nil
}

func (p *DataProcessor) publishProcessed(data *ProcessedData) error {
    subject := fmt.Sprintf("sensors.processed.%s", data.SensorID)
    jsonData, _ := json.Marshal(data)
    _, err := p.js.Publish(subject, jsonData)
    return err
}

func (p *DataProcessor) publishAlert(alert *Alert) error {
    subject := fmt.Sprintf("alerts.%s.%s", alert.Severity, alert.SensorID)
    jsonData, _ := json.Marshal(alert)
    _, err := p.js.Publish(subject, jsonData)
    return err
}

func (p *DataProcessor) Start(ctx context.Context) error {
    // Subscribe to raw data
    sub, err := p.js.PullSubscribe("sensors.raw.>", "PROCESSOR")
    if err != nil {
        return err
    }

    // Process messages
    for {
        select {
        case <-ctx.Done():
            return nil
        default:
        }

        msgs, err := sub.Fetch(10, nats.MaxWait(1*time.Second))
        if err != nil {
            continue
        }

        for _, msg := range msgs {
            var raw RawSensorData
            if err := json.Unmarshal(msg.Data, &raw); err != nil {
                msg.Nak()
                continue
            }

            if err := p.Process(&raw); err != nil {
                log.Printf("Processing failed: %v", err)
                msg.Nak()
                continue
            }

            msg.Ack()
        }
    }
}
```

---

## Use Case 5: High Availability Cluster

### Scenario
Production deployment dengan:
- 3-node cluster untuk redundancy
- Automatic failover
- Zero message loss
- Geographic distribution across availability zones

### Step 1: Cluster Configuration

Gunakan `docker-compose.yaml` yang sudah disediakan atau setup manual:

```bash
# Node 1 (AZ-1)
nats-server \
  -n node1 \
  -js \
  -sd /data/node1 \
  -p 4222 \
  -cluster nats://0.0.0.0:6222 \
  -routes nats://node2:6222,nats://node3:6222

# Node 2 (AZ-2)
nats-server \
  -n node2 \
  -js \
  -sd /data/node2 \
  -p 4222 \
  -cluster nats://0.0.0.0:6222 \
  -routes nats://node1:6222,nats://node3:6222

# Node 3 (AZ-3)
nats-server \
  -n node3 \
  -js \
  -sd /data/node3 \
  -p 4222 \
  -cluster nats://0.0.0.0:6222 \
  -routes nats://node1:6222,nats://node2:6222
```

### Step 2: Create Replicated Stream

```bash
# Connect ke cluster (any node)
nats context save prod-cluster \
  --server nats://node1:4222,nats://node2:4222,nats://node3:4222

nats context select prod-cluster

# Create stream dengan 3 replicas
nats stream add CRITICAL_DATA \
  --subjects "critical.>" \
  --replicas=3 \
  --storage file \
  --retention limits \
  --max-age=7d

# Verify replication
nats stream info CRITICAL_DATA
```

**Output akan menunjukkan:**
```
Cluster Information:

        Name: CRITICAL_DATA
        Leader: node1
        Replicas: node2, node3
```

### Step 3: Client Configuration dengan Failover

```go
package main

import (
    "log"
    "time"
    "github.com/nats-io/nats.go"
)

func connectWithFailover() (*nats.Conn, error) {
    // Multiple server URLs untuk automatic failover
    servers := []string{
        "nats://node1:4222",
        "nats://node2:4222",
        "nats://node3:4222",
    }

    opts := []nats.Option{
        nats.Name("critical-app"),
        nats.MaxReconnects(-1),              // Unlimited reconnects
        nats.ReconnectWait(1 * time.Second),
        nats.ReconnectBufSize(50 * 1024 * 1024), // 50MB buffer
        nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
            log.Printf("Disconnected: %v", err)
        }),
        nats.ReconnectHandler(func(nc *nats.Conn) {
            log.Printf("Reconnected to %v", nc.ConnectedUrl())
        }),
        nats.ClosedHandler(func(nc *nats.Conn) {
            log.Printf("Connection closed: %v", nc.LastError())
        }),
    }

    return nats.Connect(nats.Servers(servers), opts...)
}

func main() {
    nc, err := connectWithFailover()
    if err != nil {
        log.Fatal(err)
    }
    defer nc.Close()

    js, _ := nc.JetStream()

    // Publish dengan timeout dan retries
    for i := 0; i < 100; i++ {
        _, err := js.Publish("critical.data", []byte(fmt.Sprintf("message %d", i)),
            nats.AckWait(5*time.Second),
            nats.RetryAttempts(3),
        )
        if err != nil {
            log.Printf("Publish failed: %v", err)
            continue
        }

        time.Sleep(100 * time.Millisecond)
    }
}
```

### Step 4: Monitoring Cluster Health

```bash
# Check cluster status
nats server list

# Check stream cluster info
nats stream cluster CRITICAL_DATA

# Force leader stepdown (for testing failover)
nats stream cluster stepdown CRITICAL_DATA

# Monitor realtime
watch -n 2 'nats stream info CRITICAL_DATA | grep -A 5 "Cluster Information"'
```

---

## Use Case 6: Geographic Replication

### Scenario
Multi-region deployment:
- Primary region (US-EAST)
- Secondary region (EU-WEST) dengan mirror
- Disaster recovery capability
- Low-latency local reads

### Step 1: Primary Region Stream

```bash
# Primary stream di US-EAST
nats stream add GLOBAL_EVENTS \
  --subjects "events.>" \
  --retention limits \
  --storage file \
  --max-age=30d \
  --replicas=3
```

### Step 2: Secondary Region Mirror

```bash
# Connect ke EU-WEST cluster
nats context save eu-west --server nats://eu-node1:4222

nats context select eu-west

# Create mirror stream
nats stream add GLOBAL_EVENTS_MIRROR \
  --mirror GLOBAL_EVENTS \
  --storage file \
  --replicas=3
```

**Mirror configuration detail:**
```json
{
  "name": "GLOBAL_EVENTS_MIRROR",
  "mirror": {
    "name": "GLOBAL_EVENTS",
    "external": {
      "api": "$JS.us-east.API",
      "deliver": "$JS.us-east.DELIVER"
    }
  },
  "storage": "file",
  "replicas": 3
}
```

### Step 3: Monitor Replication Lag

```bash
# Check mirror status
nats stream info GLOBAL_EVENTS_MIRROR

# Key metrics:
# - Mirror lag (should be < 1s)
# - Last seen sequence
```

---

## Use Case 7: Rate-Limited Processing

### Scenario
API rate limiting dengan guaranteed processing:
- Third-party API memiliki rate limit (100 req/sec)
- Messages queued saat burst traffic
- Guaranteed delivery dalam rate limit

### Configuration

```bash
nats stream add API_QUEUE \
  --subjects "api.requests.>" \
  --retention work \
  --storage file

nats consumer add API_QUEUE API_WORKER \
  --pull \
  --rate-limit 100 \
  --max-ack-pending=100
```

### Rate-Limited Worker

```go
func (w *Worker) processWithRateLimit(ctx context.Context) {
    sub, _ := w.js.PullSubscribe("api.requests.>", "API_WORKER")

    // Rate limiter sudah built-in di consumer config
    // Fetch akan automatically respect rate limit

    for {
        msgs, err := sub.Fetch(10, nats.Context(ctx))
        if err != nil {
            continue
        }

        for _, msg := range msgs {
            w.callThirdPartyAPI(msg.Data)
            msg.Ack()
        }
    }
}
```

---

## Use Case 8: Dead Letter Queue

### Scenario
Handle messages yang repeatedly fail processing:
- Max 3 delivery attempts
- Failed messages → dead letter queue
- Manual review dan reprocessing

### Configuration

```bash
# Main stream
nats stream add ORDERS \
  --subjects "orders.>" \
  --retention work

# Dead letter stream
nats stream add ORDERS_DLQ \
  --subjects "orders.dlq.>" \
  --retention limits \
  --max-age=7d

# Consumer dengan max delivery
nats consumer add ORDERS PROCESSOR \
  --pull \
  --max-deliver=3
```

### Implementation

```go
func (p *Processor) handleMessage(msg *nats.Msg) {
    meta, _ := msg.Metadata()

    if meta.NumDelivered >= 3 {
        // Send to DLQ
        p.sendToDLQ(msg)
        msg.Term() // Terminate - don't redeliver
        return
    }

    if err := p.process(msg.Data); err != nil {
        log.Printf("Processing failed (attempt %d/3): %v", meta.NumDelivered, err)
        msg.Nak() // Will be redelivered
        return
    }

    msg.Ack()
}

func (p *Processor) sendToDLQ(msg *nats.Msg) {
    // Publish to DLQ dengan original data + metadata
    dlqData := map[string]interface{}{
        "original_subject": msg.Subject,
        "original_data":    string(msg.Data),
        "failure_reason":   "max_delivery_exceeded",
        "delivery_count":   3,
        "timestamp":        time.Now(),
    }

    data, _ := json.Marshal(dlqData)
    p.js.Publish("orders.dlq.failed", data)
}
```

---

## Monitoring dan Troubleshooting

### CLI Monitoring Commands

```bash
# Overall JetStream info
nats account info

# List all streams
nats stream list

# Stream details
nats stream info STREAM_NAME

# Consumer details
nats consumer info STREAM_NAME CONSUMER_NAME

# Real-time stream monitor
nats stream events

# Consumer events
nats consumer events STREAM_NAME CONSUMER_NAME

# Server info
nats server info

# Cluster report
nats server report jetstream
```

### Key Metrics untuk Monitor

**Stream Metrics:**
- `messages`: Total message count
- `bytes`: Total storage used
- `first_seq`, `last_seq`: Sequence range
- `consumer_count`: Number of consumers
- `num_deleted`: Deleted message count

**Consumer Metrics:**
- `num_pending`: Unprocessed messages
- `num_ack_pending`: Unacknowledged messages
- `num_redelivered`: Redelivery count
- `num_waiting`: Pull requests waiting

### Common Issues dan Solutions

#### Issue 1: High Redelivery Count

```bash
# Diagnosis
nats consumer info STREAM CONSUMER | grep redelivered

# Possible causes:
# 1. Processing errors
# 2. AckWait too short
# 3. MaxAckPending too low

# Solution: Increase AckWait
nats consumer edit STREAM CONSUMER --ack-wait=60s
```

#### Issue 2: Growing Pending Messages

```bash
# Diagnosis
nats consumer info STREAM CONSUMER | grep pending

# Solutions:
# 1. Add more workers
# 2. Increase processing speed
# 3. Check for stuck messages

# View pending messages
nats stream view STREAM --raw
```

#### Issue 3: Storage Full

```bash
# Check storage usage
nats account info

# Solutions:
# 1. Increase max-bytes limit
# 2. Decrease max-age
# 3. Purge old messages

nats stream purge STREAM --seq=1000000
```

#### Issue 4: Cluster Split Brain

```bash
# Check cluster health
nats stream cluster STREAM

# If split brain detected:
# 1. Check network connectivity
# 2. Force leader stepdown
nats stream cluster stepdown STREAM

# 3. Check RAFT state
nats server report jetstream
```

### Prometheus Monitoring

JetStream exposes metrics via HTTP:

```bash
# Enable monitoring endpoint
nats-server -m 8222

# Metrics available at:
curl http://localhost:8222/streaming/serverz
curl http://localhost:8222/jsz
```

**Key Prometheus Queries:**
```promql
# Stream message rate
rate(jetstream_stream_messages[5m])

# Consumer lag
jetstream_consumer_num_pending

# Redelivery rate
rate(jetstream_consumer_num_redelivered[5m])

# Storage usage
jetstream_stream_bytes
```

---

## Best Practices Summary

1. **Stream Design:**
   - Use appropriate retention policy untuk use case
   - Set reasonable limits (max-msgs, max-bytes, max-age)
   - Enable deduplication untuk critical data
   - Use 3+ replicas untuk production

2. **Consumer Design:**
   - Pull consumers untuk better backpressure handling
   - Set MaxAckPending based on processing capacity
   - Implement idempotent processing
   - Handle redeliveries gracefully

3. **Clustering:**
   - Use odd number of nodes (3 or 5)
   - Deploy across availability zones
   - Monitor cluster health
   - Test failover scenarios

4. **Monitoring:**
   - Track key metrics (pending, redelivered, lag)
   - Set up alerts untuk anomalies
   - Regular capacity planning
   - Performance testing

5. **Security:**
   - Use authentication (JWT atau credentials)
   - Enable TLS untuk production
   - Implement access control
   - Regular security audits
