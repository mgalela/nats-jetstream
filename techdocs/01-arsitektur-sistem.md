# Arsitektur Sistem NATS JetStream

## Daftar Isi
1. [Pengenalan](#pengenalan)
2. [Arsitektur C4 Model](#arsitektur-c4-model)
3. [Design Patterns](#design-patterns)
4. [Interface Patterns di Go](#interface-patterns-di-go)
5. [Bagian-Bagian Kritis](#bagian-bagian-kritis)

---

## Pengenalan

NATS JetStream adalah platform data streaming yang dibangun di atas NATS messaging system. JetStream menyediakan kemampuan persistent messaging, delivery guarantees, dan berbagai fitur streaming yang powerfull untuk membangun sistem terdistribusi yang reliable.

**Status:** General Availability (GA) sejak NATS 2.2.0

**Repositori Terkait:**
- `nats-server`: Implementasi core server (Go)
- `natscli`: Command-line tool untuk management
- `jsm.go`: Go client library dengan API schemas

---

## Arsitektur C4 Model

### Level 1: System Context Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│                        External Systems                          │
│                                                                  │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐        │
│  │  Producer   │    │  Consumer   │    │  Admin/Ops  │        │
│  │ Application │    │ Application │    │    Tools    │        │
│  └──────┬──────┘    └──────┬──────┘    └──────┬──────┘        │
│         │                   │                   │                │
└─────────┼───────────────────┼───────────────────┼────────────────┘
          │                   │                   │
          │    NATS Protocol  │                   │  CLI/API
          │    (Port 4222)    │                   │
          │                   │                   │
┌─────────▼───────────────────▼───────────────────▼────────────────┐
│                                                                   │
│              NATS JetStream Cluster                              │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │                   JetStream Layer                        │    │
│  │  - Streams (Persistent Message Store)                    │    │
│  │  - Consumers (Message Delivery)                          │    │
│  │  - Retention Policies                                    │    │
│  │  - Replication & Clustering                              │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │                    NATS Core                             │    │
│  │  - Subject-based routing                                 │    │
│  │  - Pub/Sub messaging                                     │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                   │
└───────────────────────────────────────────────────────────────────┘
          │                                           │
          │                                           │
┌─────────▼───────────────┐            ┌─────────────▼──────────┐
│   File System Storage   │            │   NGS (NATS Global)    │
│   - Stream data         │            │   - Leaf node sync     │
│   - Snapshots           │            │   - Edge connectivity  │
└─────────────────────────┘            └────────────────────────┘
```

**Deskripsi:**
- **Producer Applications:** Aplikasi yang mengirim pesan ke JetStream
- **Consumer Applications:** Aplikasi yang menerima pesan dari JetStream
- **Admin Tools:** CLI tools (nats) untuk management dan monitoring
- **JetStream Cluster:** Cluster NATS server dengan JetStream enabled
- **File System:** Persistent storage untuk stream data
- **NGS:** NATS Global Service untuk edge/cloud synchronization

---

### Level 2: Container Diagram

```
┌────────────────────────────────────────────────────────────────────┐
│                     NATS JetStream Node                            │
│                                                                    │
│  ┌──────────────────────────────────────────────────────────┐    │
│  │                    JetStream Manager                      │    │
│  │  - Stream lifecycle management                            │    │
│  │  - Consumer lifecycle management                          │    │
│  │  - API request handling ($JS.API.*)                      │    │
│  └────────────┬──────────────────────────┬──────────────────┘    │
│               │                          │                        │
│  ┌────────────▼──────────┐  ┌───────────▼──────────┐            │
│  │   Stream Controller   │  │  Consumer Controller  │            │
│  │  - Message storage    │  │  - Message delivery   │            │
│  │  - Retention policy   │  │  - Acknowledgment     │            │
│  │  - Deduplication      │  │  - Filtering          │            │
│  │  - Replication        │  │  - Flow control       │            │
│  └────────────┬──────────┘  └───────────┬──────────┘            │
│               │                          │                        │
│  ┌────────────▼──────────────────────────▼──────────┐            │
│  │              Storage Engine                       │            │
│  │  - File-based storage (default)                   │            │
│  │  - Memory storage (optional)                      │            │
│  │  - Snapshot management                            │            │
│  │  - WAL (Write-Ahead Log)                          │            │
│  └────────────┬──────────────────────────────────────┘            │
│               │                                                    │
│  ┌────────────▼──────────────────────────────────────┐            │
│  │              Clustering Layer                      │            │
│  │  - RAFT consensus protocol                         │            │
│  │  - Meta Group (cluster coordination)               │            │
│  │  - Peer management                                 │            │
│  │  - Leader election                                 │            │
│  └────────────┬──────────────────────────────────────┘            │
│               │                                                    │
│  ┌────────────▼──────────────────────────────────────┐            │
│  │              NATS Core Server                      │            │
│  │  - Subject routing                                 │            │
│  │  - Connection management                           │            │
│  │  - Protocol handling                               │            │
│  └────────────────────────────────────────────────────┘            │
│                                                                    │
└────────────────────────────────────────────────────────────────────┘
```

**Komponen Utama:**

1. **JetStream Manager**
   - Menangani API requests untuk create/update/delete streams dan consumers
   - Subject pattern: `$JS.API.*`
   - Validasi konfigurasi berdasarkan schemas

2. **Stream Controller**
   - Menyimpan messages secara persistent
   - Menerapkan retention policies (limits, interest, workqueue)
   - Message deduplication menggunakan duplicate window
   - Replication ke nodes lain dalam cluster

3. **Consumer Controller**
   - Mengelola message delivery ke subscribers
   - Filtering messages berdasarkan subject patterns
   - Tracking acknowledgments dan retries
   - Flow control dengan heartbeats

4. **Storage Engine**
   - Default: File-based storage di `/data`
   - Optional: Memory storage untuk performance
   - Snapshot untuk backup dan recovery
   - Write-Ahead Log untuk durability

5. **Clustering Layer**
   - RAFT consensus untuk strong consistency
   - Meta Group untuk cluster-wide operations
   - Automatic failover dan leader election
   - Multi-node replication

---

### Level 3: Component Diagram - Stream Processing

```
                    Client Application
                           │
                           │ NATS Publish
                           ▼
                ┌──────────────────────┐
                │  Subject Router      │
                │  (NATS Core)         │
                └──────────┬───────────┘
                           │
                           │ Matches "IMAGES.>"
                           ▼
    ┌──────────────────────────────────────────────────┐
    │              Stream: "IMAGES"                    │
    │                                                  │
    │  ┌────────────────────────────────────────┐    │
    │  │  Message Validator                     │    │
    │  │  - Check max message size              │    │
    │  │  - Duplicate detection                 │    │
    │  └──────────┬─────────────────────────────┘    │
    │             │                                    │
    │             ▼                                    │
    │  ┌────────────────────────────────────────┐    │
    │  │  Message Store                         │    │
    │  │  - Append to log                       │    │
    │  │  - Assign sequence number              │    │
    │  │  - Update stream metadata              │    │
    │  └──────────┬─────────────────────────────┘    │
    │             │                                    │
    │             ▼                                    │
    │  ┌────────────────────────────────────────┐    │
    │  │  Retention Manager                     │    │
    │  │  - Apply retention policy              │    │
    │  │  - Enforce limits (max msgs/bytes/age) │    │
    │  │  - Discard old/new based on policy     │    │
    │  └──────────┬─────────────────────────────┘    │
    │             │                                    │
    │             ▼                                    │
    │  ┌────────────────────────────────────────┐    │
    │  │  Replication Engine                    │    │
    │  │  - Replicate to cluster peers          │    │
    │  │  - Mirror to other streams             │    │
    │  │  - Source from external streams        │    │
    │  └────────────────────────────────────────┘    │
    │                                                  │
    └───────────────┬──────────────┬───────────────────┘
                    │              │
         Consumer A │              │ Consumer B
                    │              │
    ┌───────────────▼──────┐  ┌───▼──────────────────┐
    │ Consumer: "COLOR"    │  │ Consumer: "BW"       │
    │ Filter: "IMAGES.color"│  │ Filter: "IMAGES.bw" │
    │ Type: Pull           │  │ Type: Push           │
    │ Ack: Explicit        │  │ Ack: Explicit        │
    └──────────────────────┘  └──────────────────────┘
```

**Flow Message Processing:**

1. **Message Ingestion**
   - Client publish ke subject (e.g., `IMAGES.color.photo1.jpg`)
   - NATS Core router mencocokkan dengan stream subjects pattern
   - Stream menerima message untuk processing

2. **Validation**
   - Check max message size limit
   - Duplicate detection dalam duplicate window (e.g., 1 hour)
   - Reject jika tidak valid

3. **Storage**
   - Append message ke persistent log
   - Assign sequence number (monotonically increasing)
   - Update stream metadata (msg count, bytes, timestamps)

4. **Retention Processing**
   - Apply retention policy:
     - **Limits:** Enforce max messages/bytes/age
     - **Interest:** Mark for deletion jika no active consumers
     - **WorkQueue:** Delete after any consumer acks
   - Discard policy: old (FIFO) atau new (reject new messages)

5. **Replication**
   - Replicate ke cluster nodes (if replicas > 1)
   - Mirror ke streams lain (if mirrors configured)
   - Pull from source streams (if sources configured)

6. **Delivery**
   - Consumer filters mendapatkan message sesuai filter subject
   - Pull consumers: client requests messages (Next)
   - Push consumers: server pushes ke deliver subject
   - Track acknowledgments dan retries

---

### Level 4: Code Structure - Consumer Implementation

```go
// Simplified structure based on JetStream design

type Consumer struct {
    // Configuration
    stream      *Stream
    config      ConsumerConfig

    // State management
    delivered   uint64          // Last delivered sequence
    ackFloor    uint64          // Last acknowledged sequence
    pending     map[uint64]time.Time  // Pending acks with timestamp

    // Delivery mechanism
    deliverSubj string          // Push delivery subject
    pullQueue   chan PullRequest // Pull request queue

    // Flow control
    maxAckPending int
    ackWait       time.Duration

    // Filtering
    filterSubject string

    // Metrics
    numDelivered  uint64
    numAck        uint64
    numRedelivered uint64
}

type ConsumerConfig struct {
    Name           string
    FilterSubject  string       // e.g., "IMAGES.blackandwhite"
    DeliverSubject string       // For push consumers
    DeliverPolicy  string       // "all", "last", "new", "by_start_sequence", "by_start_time"
    AckPolicy      string       // "explicit", "none", "all"
    AckWait        time.Duration
    MaxDeliver     int          // Max redelivery attempts
    MaxAckPending  int
    ReplayPolicy   string       // "instant", "original"
    FlowControl    bool
    Heartbeat      time.Duration
}

// Core operations
func (c *Consumer) Next(ctx context.Context) (*Message, error) {
    // Pull next message from stream
    // Apply filter subject matching
    // Track delivery count
    // Start ack timer
}

func (c *Consumer) Ack(msg *Message) error {
    // Mark message as acknowledged
    // Update ackFloor if sequential
    // Remove from pending map
    // Notify stream if workqueue retention
}

func (c *Consumer) checkRedelivery() {
    // Periodic check for ack timeouts
    // Redeliver messages not acked within AckWait
    // Increment delivery count
    // Remove if exceeds MaxDeliver
}
```

---

## Design Patterns

### 1. **Work Queue Pattern**

**Deskripsi:** Multiple workers compete untuk mengambil messages dari queue. Setiap message diproses exactly once oleh salah satu worker.

**Implementasi di JetStream:**
```
Producer → Subject → Stream (workqueue retention) → Consumer (pull) → Worker Pool
```

**Karakteristik:**
- Retention policy: `workqueue`
- Consumer type: Pull-based
- Ack policy: `explicit`
- Message dihapus setelah di-ack oleh any worker
- Scalable horizontal dengan menambah workers

**Use Case:**
- Background job processing
- Task distribution
- Load balancing workloads

**Konfigurasi:**
```bash
# Stream dengan work queue retention
nats stream add TASKS \
  --subjects "tasks.>" \
  --retention work \
  --storage file

# Consumer pull-based
nats consumer add TASKS WORKER \
  --pull \
  --ack explicit \
  --max-deliver 5
```

---

### 2. **Event Sourcing Pattern**

**Deskripsi:** Semua perubahan state disimpan sebagai sequence of events yang immutable. State direkontruksi dengan replay events.

**Implementasi di JetStream:**
```
Events → Stream (limits retention) → Multiple Consumers → Different Views/Projections
```

**Karakteristik:**
- Retention policy: `limits` (unlimited atau very long)
- Replay policy: `instant` atau `original`
- Deliver policy: `all` (replay dari awal)
- Multiple consumers untuk different projections
- Immutable event log

**Use Case:**
- Audit logging
- Event-driven architectures
- CQRS implementations
- Data analytics

**Konfigurasi:**
```bash
# Stream untuk event sourcing
nats stream add EVENTS \
  --subjects "events.>" \
  --retention limits \
  --max-age=-1 \
  --max-msgs=-1 \
  --storage file

# Consumer yang replay dari awal
nats consumer add EVENTS PROJECTION1 \
  --deliver all \
  --replay instant \
  --ack none
```

---

### 3. **Publish-Subscribe Pattern**

**Deskripsi:** Messages di-broadcast ke multiple subscribers yang tertarik dengan topic tertentu.

**Implementasi di JetStream:**
```
Publisher → Subject Pattern → Stream → Multiple Consumers (filtered) → Subscribers
```

**Karakteristik:**
- Retention policy: `interest` (delete when no interest)
- Multiple consumers dengan filter subjects berbeda
- Push-based delivery
- Subject-based routing menggunakan wildcards

**Use Case:**
- Event notifications
- Data broadcasting
- Real-time updates

**Konfigurasi:**
```bash
# Stream untuk pub-sub
nats stream add NOTIFICATIONS \
  --subjects "notify.>" \
  --retention interest \
  --storage memory

# Consumer 1: hanya notifications.email
nats consumer add NOTIFICATIONS EMAIL \
  --filter "notify.email" \
  --deliver new \
  --ack none

# Consumer 2: hanya notifications.sms
nats consumer add NOTIFICATIONS SMS \
  --filter "notify.sms" \
  --deliver new \
  --ack none
```

---

### 4. **Leader-Based Consensus Pattern (RAFT)**

**Deskripsi:** Cluster menggunakan consensus algorithm untuk memilih leader dan replicate state.

**Implementasi di JetStream:**
```
Meta Group (RAFT) → Leader Election → Log Replication → Followers
```

**Karakteristik:**
- Strong consistency dengan RAFT consensus
- Single leader untuk writes
- Log replication ke followers
- Automatic failover saat leader failure
- Quorum-based decisions

**Komponen:**
- **Meta Group:** Cluster-wide metadata dan coordination
- **Stream Group:** Per-stream replication group
- **Leader:** Handles writes dan coordinates replicas
- **Followers:** Replicate leader's log

**Critical Operations:**
- Leader election saat startup atau failover
- Log replication dengan sequence numbers
- Snapshot creation dan installation
- Peer membership changes

---

### 5. **Stream Mirroring Pattern**

**Deskripsi:** Real-time synchronization antara streams, biasanya across clusters atau accounts.

**Implementasi:**
```
Source Stream (Account A) → Mirror Stream (Account B)
```

**Karakteristik:**
- One-way replication
- Real-time sync
- Preserve message ordering dan sequence
- Cross-account atau cross-cluster

**Use Case:**
- Disaster recovery
- Geographic distribution
- Multi-tenancy dengan data isolation
- Edge-to-cloud synchronization

**Konfigurasi:**
```bash
# Mirror stream dari source lain
nats stream add MIRROR_EVENTS \
  --mirror EVENTS \
  --storage file
```

---

### 6. **Stream Sourcing Pattern**

**Deskripsi:** Aggregate messages dari multiple source streams ke single stream.

**Implementasi:**
```
Source Stream 1 ─┐
Source Stream 2 ─┼→ Aggregate Stream
Source Stream 3 ─┘
```

**Use Case:**
- Data aggregation
- Multi-source consolidation
- Stream composition

---

## Interface Patterns di Go

### 1. **Interface-Based Abstraction**

JetStream menggunakan Go interfaces untuk abstraction dan testability.

#### Stream Interface Pattern

```go
// Core abstraction untuk Stream
type Stream interface {
    // Lifecycle
    Create(config StreamConfig) error
    Update(config StreamConfig) error
    Delete() error

    // Operations
    Publish(subject string, data []byte) (*PubAck, error)
    Purge() error
    GetMsg(seq uint64) (*RawStreamMsg, error)
    DeleteMsg(seq uint64) error

    // Queries
    Info() (*StreamInfo, error)
    State() (*StreamState, error)

    // Consumer management
    AddConsumer(config ConsumerConfig) (Consumer, error)
    DeleteConsumer(name string) error
    Consumers() ([]Consumer, error)
}

type StreamConfig struct {
    Name         string        `json:"name"`
    Subjects     []string      `json:"subjects,omitempty"`
    Retention    RetentionPolicy `json:"retention"`
    MaxConsumers int           `json:"max_consumers"`
    MaxMsgs      int64         `json:"max_msgs"`
    MaxBytes     int64         `json:"max_bytes"`
    MaxAge       time.Duration `json:"max_age"`
    MaxMsgSize   int32         `json:"max_msg_size,omitempty"`
    Storage      StorageType   `json:"storage"`
    Replicas     int           `json:"num_replicas"`
    NoAck        bool          `json:"no_ack,omitempty"`
    Discard      DiscardPolicy `json:"discard"`
    DuplicateWindow time.Duration `json:"duplicate_window,omitempty"`

    // Advanced features
    Mirror       *StreamSource   `json:"mirror,omitempty"`
    Sources      []*StreamSource `json:"sources,omitempty"`
}

type StreamInfo struct {
    Config  StreamConfig  `json:"config"`
    State   StreamState   `json:"state"`
    Created time.Time     `json:"created"`
}

type StreamState struct {
    Msgs      uint64    `json:"messages"`
    Bytes     uint64    `json:"bytes"`
    FirstSeq  uint64    `json:"first_seq"`
    LastSeq   uint64    `json:"last_seq"`
    FirstTime time.Time `json:"first_ts"`
    LastTime  time.Time `json:"last_ts"`
    Consumers int       `json:"consumer_count"`
}
```

#### Consumer Interface Pattern

```go
type Consumer interface {
    // Message delivery
    Next(ctx context.Context, opts ...PullOpt) (*Msg, error)
    Fetch(batch int, opts ...PullOpt) (Messages, error)

    // Lifecycle
    Delete() error

    // Queries
    Info() (*ConsumerInfo, error)
}

type ConsumerConfig struct {
    Durable         string        `json:"durable_name,omitempty"`
    Name            string        `json:"name,omitempty"`
    Description     string        `json:"description,omitempty"`
    DeliverSubject  string        `json:"deliver_subject,omitempty"`
    DeliverPolicy   DeliverPolicy `json:"deliver_policy"`
    OptStartSeq     uint64        `json:"opt_start_seq,omitempty"`
    OptStartTime    *time.Time    `json:"opt_start_time,omitempty"`
    AckPolicy       AckPolicy     `json:"ack_policy"`
    AckWait         time.Duration `json:"ack_wait,omitempty"`
    MaxDeliver      int           `json:"max_deliver,omitempty"`
    FilterSubject   string        `json:"filter_subject,omitempty"`
    ReplayPolicy    ReplayPolicy  `json:"replay_policy"`
    RateLimit       uint64        `json:"rate_limit_bps,omitempty"`
    SampleFreq      string        `json:"sample_freq,omitempty"`
    MaxWaiting      int           `json:"max_waiting,omitempty"`
    MaxAckPending   int           `json:"max_ack_pending,omitempty"`
    FlowControl     bool          `json:"flow_control,omitempty"`
    Heartbeat       time.Duration `json:"idle_heartbeat,omitempty"`
}

type ConsumerInfo struct {
    Stream         string         `json:"stream_name"`
    Name           string         `json:"name"`
    Created        time.Time      `json:"created"`
    Config         ConsumerConfig `json:"config"`
    Delivered      SequenceInfo   `json:"delivered"`
    AckFloor       SequenceInfo   `json:"ack_floor"`
    NumAckPending  int            `json:"num_ack_pending"`
    NumRedelivered int            `json:"num_redelivered"`
    NumWaiting     int            `json:"num_waiting"`
    NumPending     uint64         `json:"num_pending"`
}
```

#### JetStreamContext Interface Pattern

```go
// Main context untuk JetStream operations
type JetStreamContext interface {
    // Stream operations
    AddStream(cfg *StreamConfig) (*StreamInfo, error)
    UpdateStream(cfg *StreamConfig) (*StreamInfo, error)
    DeleteStream(name string) error
    StreamInfo(stream string) (*StreamInfo, error)
    Streams(opts ...JSOpt) <-chan *StreamInfo
    StreamNames(opts ...JSOpt) <-chan string

    // Consumer operations
    AddConsumer(stream string, cfg *ConsumerConfig) (*ConsumerInfo, error)
    UpdateConsumer(stream string, cfg *ConsumerConfig) (*ConsumerInfo, error)
    DeleteConsumer(stream, consumer string) error
    ConsumerInfo(stream, consumer string) (*ConsumerInfo, error)
    Consumers(stream string) <-chan *ConsumerInfo
    ConsumerNames(stream string) <-chan string

    // Publishing
    Publish(subj string, data []byte, opts ...PubOpt) (*PubAck, error)
    PublishAsync(subj string, data []byte, opts ...PubOpt) (PubAckFuture, error)
    PublishMsg(m *Msg, opts ...PubOpt) (*PubAck, error)
    PublishMsgAsync(m *Msg, opts ...PubOpt) (PubAckFuture, error)

    // Subscribing
    Subscribe(subj string, cb MsgHandler, opts ...SubOpt) (*Subscription, error)
    SubscribeSync(subj string, opts ...SubOpt) (*Subscription, error)
    ChanSubscribe(subj string, ch chan *Msg, opts ...SubOpt) (*Subscription, error)

    // Pull-based consuming
    PullSubscribe(subj, durable string, opts ...SubOpt) (*Subscription, error)
}
```

---

### 2. **Strategy Pattern untuk Retention Policies**

```go
// Strategy interface
type RetentionPolicy interface {
    ShouldRetain(stream *Stream, msg *Message) bool
    OnConsumerAck(stream *Stream, msg *Message, consumer *Consumer)
    OnConsumerDelete(stream *Stream, consumer *Consumer)
}

// Concrete strategy: Limits
type LimitsRetention struct {
    maxMsgs  int64
    maxBytes int64
    maxAge   time.Duration
}

func (r *LimitsRetention) ShouldRetain(stream *Stream, msg *Message) bool {
    state := stream.State()

    // Check message limit
    if r.maxMsgs > 0 && state.Msgs >= uint64(r.maxMsgs) {
        return false
    }

    // Check bytes limit
    if r.maxBytes > 0 && state.Bytes >= uint64(r.maxBytes) {
        return false
    }

    // Check age limit
    if r.maxAge > 0 && time.Since(msg.Time) > r.maxAge {
        return false
    }

    return true
}

func (r *LimitsRetention) OnConsumerAck(stream *Stream, msg *Message, consumer *Consumer) {
    // No action for limits retention
}

// Concrete strategy: WorkQueue
type WorkQueueRetention struct{}

func (r *WorkQueueRetention) ShouldRetain(stream *Stream, msg *Message) bool {
    return true // Retain until acknowledged
}

func (r *WorkQueueRetention) OnConsumerAck(stream *Stream, msg *Message, consumer *Consumer) {
    // Delete message immediately after any consumer acks
    stream.DeleteMsg(msg.Sequence)
}

// Concrete strategy: Interest
type InterestRetention struct {
    limitsRetention *LimitsRetention
}

func (r *InterestRetention) ShouldRetain(stream *Stream, msg *Message) bool {
    // Apply limits first
    if !r.limitsRetention.ShouldRetain(stream, msg) {
        return false
    }

    // Check if any consumers are interested
    consumers := stream.Consumers()
    for _, consumer := range consumers {
        if consumer.IsInterested(msg) {
            return true
        }
    }

    return false // Delete if no interest
}
```

---

### 3. **Observer Pattern untuk Stream Updates**

```go
type StreamObserver interface {
    OnMessageStored(stream *Stream, msg *Message)
    OnMessageDeleted(stream *Stream, seq uint64)
    OnConsumerCreated(stream *Stream, consumer *Consumer)
    OnConsumerDeleted(stream *Stream, consumerName string)
}

type Stream struct {
    // ... other fields
    observers []StreamObserver
}

func (s *Stream) Attach(observer StreamObserver) {
    s.observers = append(s.observers, observer)
}

func (s *Stream) notifyMessageStored(msg *Message) {
    for _, observer := range s.observers {
        observer.OnMessageStored(s, msg)
    }
}

// Example observer: MetricsCollector
type MetricsCollector struct {
    msgCount    atomic.Uint64
    bytesCount  atomic.Uint64
}

func (m *MetricsCollector) OnMessageStored(stream *Stream, msg *Message) {
    m.msgCount.Add(1)
    m.bytesCount.Add(uint64(len(msg.Data)))
}
```

---

### 4. **Factory Pattern untuk Consumer Creation**

```go
type ConsumerFactory struct {
    stream *Stream
}

func (f *ConsumerFactory) CreateConsumer(config ConsumerConfig) (Consumer, error) {
    // Validation
    if err := f.validateConfig(config); err != nil {
        return nil, err
    }

    // Determine consumer type
    if config.DeliverSubject != "" {
        // Push consumer
        return f.createPushConsumer(config)
    } else {
        // Pull consumer
        return f.createPullConsumer(config)
    }
}

func (f *ConsumerFactory) createPushConsumer(config ConsumerConfig) (Consumer, error) {
    consumer := &PushConsumer{
        baseConsumer: newBaseConsumer(f.stream, config),
        deliverSubj:  config.DeliverSubject,
        flowControl:  config.FlowControl,
    }

    // Start delivery loop
    go consumer.deliveryLoop()

    return consumer, nil
}

func (f *ConsumerFactory) createPullConsumer(config ConsumerConfig) (Consumer, error) {
    consumer := &PullConsumer{
        baseConsumer: newBaseConsumer(f.stream, config),
        pullQueue:    make(chan PullRequest, 100),
    }

    // Start pull request handler
    go consumer.pullRequestLoop()

    return consumer, nil
}
```

---

### 5. **Builder Pattern untuk Configuration**

```go
type StreamBuilder struct {
    config StreamConfig
}

func NewStreamBuilder(name string) *StreamBuilder {
    return &StreamBuilder{
        config: StreamConfig{
            Name:      name,
            Retention: LimitsPolicy,
            Storage:   FileStorage,
            Replicas:  1,
        },
    }
}

func (b *StreamBuilder) Subjects(subjects ...string) *StreamBuilder {
    b.config.Subjects = subjects
    return b
}

func (b *StreamBuilder) Retention(policy RetentionPolicy) *StreamBuilder {
    b.config.Retention = policy
    return b
}

func (b *StreamBuilder) MaxMessages(max int64) *StreamBuilder {
    b.config.MaxMsgs = max
    return b
}

func (b *StreamBuilder) MaxBytes(max int64) *StreamBuilder {
    b.config.MaxBytes = max
    return b
}

func (b *StreamBuilder) MaxAge(age time.Duration) *StreamBuilder {
    b.config.MaxAge = age
    return b
}

func (b *StreamBuilder) Storage(storage StorageType) *StreamBuilder {
    b.config.Storage = storage
    return b
}

func (b *StreamBuilder) Replicas(replicas int) *StreamBuilder {
    b.config.Replicas = replicas
    return b
}

func (b *StreamBuilder) DuplicateWindow(window time.Duration) *StreamBuilder {
    b.config.DuplicateWindow = window
    return b
}

func (b *StreamBuilder) Build() StreamConfig {
    return b.config
}

// Usage
config := NewStreamBuilder("ORDERS").
    Subjects("orders.>").
    Retention(WorkQueuePolicy).
    MaxMessages(10000).
    MaxAge(24 * time.Hour).
    Storage(FileStorage).
    Replicas(3).
    DuplicateWindow(2 * time.Minute).
    Build()
```

---

## Bagian-Bagian Kritis

### 1. **Message Ordering dan Sequence Numbers**

**Kritikalitas:** VERY HIGH

**Deskripsi:**
JetStream menjamin message ordering dalam stream melalui monotonically increasing sequence numbers. Ini critical untuk:
- Event sourcing (order of events matters)
- Replication (consistent ordering across replicas)
- Consumer delivery (replay with correct order)

**Implementation Points:**
- Sequence number assignment harus atomic
- No gaps dalam sequence (kecuali after message deletion)
- Sequence preserved during replication
- Consumer tracking: delivered vs ack_floor sequences

**Potential Issues:**
- Sequence gaps after message deletion dapat confuse consumers
- Clock skew dalam distributed systems
- Replication lag dapat cause temporary inconsistency

**Best Practices:**
- Always check sequence numbers saat replay
- Handle sequence gaps gracefully
- Monitor replication lag metrics

---

### 2. **Acknowledgment Tracking dan Redelivery**

**Kritikalitas:** VERY HIGH

**Deskripsi:**
Consumer acknowledgment system menentukan message delivery guarantees. System harus track:
- Pending acknowledgments dengan timestamps
- Redelivery attempts per message
- Max delivery limits

**Critical Components:**
```go
type AckTracker struct {
    pending     map[uint64]*PendingAck // seq -> pending info
    ackWait     time.Duration
    maxDeliver  int
    redeliveryTimer *time.Timer
}

type PendingAck struct {
    sequence     uint64
    deliveryCount int
    timestamp    time.Time
    consumer     *Consumer
}
```

**Flow:**
1. Message delivered → Add to pending map dengan timestamp
2. Ack received → Remove from pending
3. Periodic check (every AckWait/2):
   - Cari pending messages yang timeout
   - Redeliver jika deliveryCount < MaxDeliver
   - Delete atau move to dead letter jika exceeds limit

**Potential Issues:**
- Memory leak jika pending map tidak dibersihkan (zombie acks)
- Thundering herd saat banyak messages timeout bersamaan
- Duplicate processing jika ack arrives setelah redelivery triggered

**Best Practices:**
- Set reasonable AckWait (default: 30s)
- Limit MaxAckPending untuk flow control
- Implement idempotent processing di consumer side
- Monitor num_ack_pending dan num_redelivered metrics

---

### 3. **RAFT Consensus dan Cluster Coordination**

**Kritikalitas:** VERY HIGH

**Deskripsi:**
RAFT consensus algorithm menjamin strong consistency dalam cluster. Critical untuk:
- Leader election
- Log replication
- Cluster membership changes

**Key Components:**
- **Meta Group:** Cluster-wide metadata (stream/consumer configs)
- **Stream Groups:** Per-stream replication groups
- **Log:** Ordered sequence of operations (commands)
- **State Machine:** Applies committed log entries

**Critical Operations:**

**Leader Election:**
```
Follower → (election timeout) → Candidate → Request votes →
  (majority votes) → Leader → Send heartbeats
```

**Log Replication:**
```
Leader receives write → Append to local log →
  Replicate to followers → Wait for majority →
  Commit → Apply to state machine → Respond to client
```

**Potential Issues:**
- Split brain scenarios (network partitions)
- Leader election storms (frequent elections)
- Log divergence (followers fall behind)
- Snapshot installation overhead

**Best Practices:**
- Use odd number of replicas (3 or 5) untuk quorum
- Monitor election frequency (should be rare)
- Set appropriate election timeout (default: 2-5s)
- Regular snapshot creation untuk log compaction
- Network latency < 10ms dalam cluster (ideally same datacenter)

**Critical Metrics:**
- Leader elections per hour (should be < 1)
- Log replication lag (milliseconds)
- Quorum health (number of healthy nodes)

---

### 4. **Storage Engine dan Persistence**

**Kritikalitas:** VERY HIGH

**Deskripsi:**
Storage engine bertanggung jawab untuk durable message storage. File-based storage menggunakan:
- **Message Store:** Append-only log files per stream
- **Index Files:** Mapping sequence → file offset
- **Metadata:** Stream state dan consumer state

**File Layout:**
```
/data/jetstream/
  $G/              # Global (meta group)
    meta.db        # Cluster metadata
  streams/
    STREAM_NAME/
      msgs/
        1.blk      # Message block file 1
        1.idx      # Index file 1
        2.blk      # Message block file 2
        2.idx      # Index file 2
      obs/         # Observers (consumers)
        CONSUMER_NAME/
          o.dat    # Consumer state
```

**Write Path:**
1. Receive message
2. Acquire write lock
3. Append to current block file (.blk)
4. Update index file (.idx) dengan offset
5. Sync to disk (fsync) - CRITICAL
6. Update in-memory state
7. Release lock

**Critical Points:**
- **Fsync:** Ensures durability tetapi slow (dapat batch)
- **Block rotation:** Saat block file reaches max size (default: 128MB)
- **Index corruption:** Dapat cause data loss atau inconsistency
- **Disk full:** Harus handle gracefully

**Potential Issues:**
- Fsync latency impacts write throughput
- Disk full scenario → publish failures
- File corruption (hardware failure, kernel bugs)
- Large files → slow startup (index rebuild)

**Best Practices:**
- Use fast SSDs dengan battery-backed cache
- Monitor disk space (alert at 80% usage)
- Regular backups via snapshots
- Set appropriate max_file_size untuk balance performance vs recovery time
- Enable CRC checks untuk detect corruption

**Performance Tuning:**
```go
type StorageConfig struct {
    MaxFileSize   int64         // Block file size (default: 128MB)
    SyncInterval  time.Duration // Fsync interval (default: 2s)
    SyncAlways    bool          // Fsync every write (slow but durable)
    Compression   bool          // Enable compression (saves space)
}
```

---

### 5. **Flow Control dan Backpressure**

**Kritikalitas:** HIGH

**Deskripsi:**
Flow control mencegah fast producer overwhelming slow consumer.

**Mechanisms:**

**1. MaxAckPending:**
```
Consumer stops receiving messages ketika num_ack_pending >= MaxAckPending
```

**2. Heartbeats:**
```
Server sends periodic heartbeats ke consumer
Consumer detects idle heartbeat → triggers flow control reset
```

**3. Flow Control Messages:**
```
Consumer → "SLOW DOWN" → Server
Server pauses delivery until consumer catches up
```

**Critical Configuration:**
```go
type FlowControl struct {
    MaxAckPending int           // Max unacked messages (default: 1000)
    Heartbeat     time.Duration // Heartbeat interval (default: 30s)
    FlowControl   bool          // Enable flow control (default: false)
}
```

**Potential Issues:**
- Slow consumer blocks entire stream (if push consumer)
- Flow control message loss → deadlock
- Heartbeat timeout → false slow consumer detection

**Best Practices:**
- Enable FlowControl untuk push consumers
- Set MaxAckPending based on consumer processing rate
- Monitor consumer lag metrics
- Use pull consumers untuk better backpressure handling

---

### 6. **Duplicate Detection**

**Kritikalitas:** MEDIUM-HIGH

**Deskripsi:**
JetStream provides deduplication window untuk prevent duplicate messages.

**Mechanism:**
```go
type DuplicateTracker struct {
    window   time.Duration       // Dedup window (e.g., 1 hour)
    messages map[string]uint64   // msgID -> sequence number
    cleanup  *time.Ticker         // Periodic cleanup
}

func (d *DuplicateTracker) IsDuplicate(msgID string) (bool, uint64) {
    if seq, exists := d.messages[msgID]; exists {
        return true, seq // Duplicate detected
    }
    return false, 0
}

func (d *DuplicateTracker) Track(msgID string, seq uint64) {
    d.messages[msgID] = seq

    // Schedule cleanup after window expires
    time.AfterFunc(d.window, func() {
        delete(d.messages, msgID)
    })
}
```

**Usage:**
```go
// Client provides message ID for deduplication
msg := &nats.Msg{
    Subject: "orders.new",
    Data:    orderData,
    Header: nats.Header{
        "Nats-Msg-Id": []string{"order-12345"},
    },
}
```

**Critical Points:**
- Duplicate window harus cukup besar untuk cover retry scenarios
- Memory usage grows dengan window size dan message rate
- Duplicate detection hanya works untuk messages dengan Nats-Msg-Id header

**Potential Issues:**
- Large duplicate window → high memory usage
- Clock skew dalam distributed systems
- Message ID collisions (use UUIDs)

**Best Practices:**
- Set duplicate window = max retry timeout + buffer
- Use UUIDs atau timestamp+random untuk message IDs
- Monitor duplicate tracker memory usage
- Periodic cleanup untuk prevent memory leaks

---

### 7. **Subject Routing dan Wildcards**

**Kritikalitas:** MEDIUM

**Deskripsi:**
NATS subject-based routing menggunakan hierarchical naming dengan wildcard support.

**Subject Syntax:**
- Tokens separated by dots: `orders.new.usa.california`
- `*` matches single token: `orders.*.usa` matches `orders.new.usa`, `orders.cancel.usa`
- `>` matches one or more tokens: `orders.>` matches `orders.new`, `orders.new.usa`, dll

**Matching Algorithm:**
```go
func SubjectMatches(subject, pattern string) bool {
    // Exact match
    if subject == pattern {
        return true
    }

    // Wildcard match
    subjectTokens := strings.Split(subject, ".")
    patternTokens := strings.Split(pattern, ".")

    for i := 0; i < len(patternTokens); i++ {
        if patternTokens[i] == ">" {
            // Match rest of subject
            return true
        }

        if i >= len(subjectTokens) {
            return false
        }

        if patternTokens[i] != "*" && patternTokens[i] != subjectTokens[i] {
            return false
        }
    }

    return len(subjectTokens) == len(patternTokens)
}
```

**Critical Points:**
- Subject matching must be fast (hot path)
- Wildcard patterns dapat match unintended subjects
- Subject hierarchy design impacts performance dan maintainability

**Best Practices:**
- Design subject hierarchy carefully (e.g., `<domain>.<entity>.<action>.<region>`)
- Use specific patterns untuk reduce false matches
- Avoid overly broad wildcards (e.g., `>` alone)
- Document subject naming conventions

---

### 8. **Memory Management dan Resource Limits**

**Kritikalitas:** HIGH

**Deskripsi:**
JetStream harus manage memory carefully untuk prevent OOM (Out of Memory).

**Key Resource Limits:**

**Stream Limits:**
```go
type StreamLimits struct {
    MaxMsgs      int64  // Max messages in stream
    MaxBytes     int64  // Max bytes in stream
    MaxMsgSize   int32  // Max size per message
    MaxConsumers int    // Max consumers per stream
}
```

**Global JetStream Limits:**
```go
type JetStreamLimits struct {
    MaxMemory    int64  // Max memory for all streams
    MaxStore     int64  // Max file storage for all streams
    MaxStreams   int    // Max number of streams
    MaxConsumers int    // Max total consumers
}
```

**Memory Types:**
- **Stream messages:** In-memory cache untuk recent messages
- **Consumer state:** Pending acks, delivery tracking
- **Duplicate tracker:** Message IDs dalam window
- **Index cache:** File offsets untuk fast lookup

**Potential Issues:**
- Memory streams → entire stream in memory
- Large MaxAckPending → high memory per consumer
- Long duplicate windows → high memory usage
- Index cache growth dengan large streams

**Best Practices:**
- Use file storage untuk large streams
- Set MaxBytes limit untuk prevent unbounded growth
- Monitor JetStream memory usage
- Set appropriate MaxAckPending per consumer
- Regular stream purging untuk old data

**Monitoring:**
```bash
# Check JetStream account limits
nats account info

# Check stream state
nats stream info STREAM_NAME

# Monitor memory usage
nats server report jetstream
```

---

## Kesimpulan

Arsitektur NATS JetStream didesain dengan prinsip:
1. **Durability:** Persistent storage dengan fsync guarantees
2. **Scalability:** Horizontal scaling via clustering
3. **Flexibility:** Multiple retention policies dan delivery modes
4. **Performance:** Subject-based routing dengan O(1) matching
5. **Reliability:** RAFT consensus untuk strong consistency

**Critical Success Factors:**
- Proper cluster sizing (3 atau 5 replicas)
- Fast disks untuk storage (NVMe SSDs recommended)
- Low-latency network (<10ms within cluster)
- Appropriate resource limits configuration
- Active monitoring dan alerting

**Common Pitfalls:**
- Undersized clusters (single node = no HA)
- Slow disks → fsync bottlenecks
- No resource limits → OOM scenarios
- Improper subject design → routing complexity
- Insufficient monitoring → undetected issues
