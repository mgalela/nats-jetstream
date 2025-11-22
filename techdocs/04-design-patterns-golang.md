# Design Patterns dan Go Interface Patterns di NATS JetStream

## Daftar Isi
1. [Go Interface Patterns](#go-interface-patterns)
2. [Concurrency Patterns](#concurrency-patterns)
3. [Structural Patterns](#structural-patterns)
4. [Behavioral Patterns](#behavioral-patterns)
5. [Error Handling Patterns](#error-handling-patterns)
6. [Testing Patterns](#testing-patterns)
7. [Performance Patterns](#performance-patterns)

---

## Go Interface Patterns

### 1. Interface Segregation Pattern

JetStream menggunakan small, focused interfaces untuk flexibility dan testability.

```go
// Bad: Fat interface
type BadStream interface {
    Publish(subject string, data []byte) error
    Subscribe(subject string) (*Subscription, error)
    GetMsg(seq uint64) (*Message, error)
    DeleteMsg(seq uint64) error
    Purge() error
    CreateConsumer(config ConsumerConfig) error
    DeleteConsumer(name string) error
    Info() (*StreamInfo, error)
    // ... 20 more methods
}

// Good: Segregated interfaces
type Publisher interface {
    Publish(subject string, data []byte) error
}

type Subscriber interface {
    Subscribe(subject string) (*Subscription, error)
}

type MessageStore interface {
    GetMsg(seq uint64) (*Message, error)
    DeleteMsg(seq uint64) error
    Purge() error
}

type ConsumerManager interface {
    CreateConsumer(config ConsumerConfig) error
    DeleteConsumer(name string) error
}

type StreamInfo interface {
    Info() (*StreamInfo, error)
}

// Composition untuk create full stream
type Stream interface {
    Publisher
    Subscriber
    MessageStore
    ConsumerManager
    StreamInfo
}
```

**Benefits:**
- Easy to mock untuk testing
- Clear separation of concerns
- Clients dapat depend on minimal interface
- Backward compatibility easier

### 2. Accept Interfaces, Return Structs Pattern

```go
// Accept interface - flexible untuk testing dan different implementations
func ProcessMessages(store MessageStore, processor func(*Message) error) error {
    for seq := uint64(1); seq <= 1000; seq++ {
        msg, err := store.GetMsg(seq)
        if err != nil {
            continue
        }

        if err := processor(msg); err != nil {
            return err
        }
    }
    return nil
}

// Return concrete struct - caller knows exactly what they get
func NewFileStore(dir string, config *StoreConfig) (*FileStore, error) {
    store := &FileStore{
        dir:    dir,
        config: config,
        blocks: make([]*BlockFile, 0),
        index:  newIndex(),
    }

    if err := store.init(); err != nil {
        return nil, err
    }

    return store, nil
}
```

### 3. Functional Options Pattern

Digunakan extensively untuk configuration dengan defaults yang sensible.

```go
// Option type
type StreamOption func(*StreamConfig)

// Option builders
func WithRetention(policy RetentionPolicy) StreamOption {
    return func(c *StreamConfig) {
        c.Retention = policy
    }
}

func WithMaxMessages(max int64) StreamOption {
    return func(c *StreamConfig) {
        c.MaxMsgs = max
    }
}

func WithMaxBytes(max int64) StreamOption {
    return func(c *StreamConfig) {
        c.MaxBytes = max
    }
}

func WithReplicas(replicas int) StreamOption {
    return func(c *StreamConfig) {
        c.Replicas = replicas
    }
}

func WithStorage(storage StorageType) StreamOption {
    return func(c *StreamConfig) {
        c.Storage = storage
    }
}

// Constructor menggunakan options
func NewStream(name string, subjects []string, opts ...StreamOption) (*Stream, error) {
    // Default configuration
    config := &StreamConfig{
        Name:      name,
        Subjects:  subjects,
        Retention: LimitsPolicy,
        Storage:   FileStorage,
        Replicas:  1,
        MaxMsgs:   -1,  // Unlimited
        MaxBytes:  -1,  // Unlimited
    }

    // Apply options
    for _, opt := range opts {
        opt(config)
    }

    // Validate
    if err := validateConfig(config); err != nil {
        return nil, err
    }

    // Create stream
    return createStream(config)
}

// Usage - clean dan readable
stream, err := NewStream("ORDERS", []string{"orders.>"},
    WithRetention(WorkQueuePolicy),
    WithMaxMessages(10000),
    WithReplicas(3),
    WithStorage(FileStorage),
)
```

**Advantages:**
- Backward compatible (dapat add options tanpa breaking API)
- Self-documenting (option names explain purpose)
- Default values handled cleanly
- Optional parameters tanpa complexity

### 4. Interface Assertion Pattern untuk Type-Safe Casting

```go
// Base consumer interface
type Consumer interface {
    Info() (*ConsumerInfo, error)
    Delete() error
}

// Specialized interfaces
type PullConsumer interface {
    Consumer
    Fetch(batch int, opts ...PullOpt) (Messages, error)
    Next(ctx context.Context) (*Message, error)
}

type PushConsumer interface {
    Consumer
    SetPendingLimits(msgLimit, bytesLimit int) error
}

// Type assertion dengan safety check
func HandleConsumer(c Consumer) {
    // Check if pull consumer
    if pc, ok := c.(PullConsumer); ok {
        msgs, _ := pc.Fetch(10)
        // Handle pull consumer specific logic
    }

    // Check if push consumer
    if pc, ok := c.(PushConsumer); ok {
        pc.SetPendingLimits(1000, 1024*1024)
        // Handle push consumer specific logic
    }

    // Common operations work on base interface
    info, _ := c.Info()
    fmt.Println(info)
}
```

### 5. Empty Interface dengan Type Switch Pattern

```go
type Message struct {
    Subject string
    Data    []byte
    Header  Header
}

// Header dapat contain any type
type Header map[string][]string

// Type-safe getter dengan type switch
func (h Header) Get(key string) interface{} {
    return h[key]
}

func (h Header) GetString(key string) string {
    if v, ok := h[key]; ok && len(v) > 0 {
        return v[0]
    }
    return ""
}

func (h Header) GetInt(key string) (int, error) {
    s := h.GetString(key)
    return strconv.Atoi(s)
}

func (h Header) GetTime(key string) (time.Time, error) {
    s := h.GetString(key)
    return time.Parse(time.RFC3339, s)
}

// Decode custom types dengan type switch
func DecodeHeaderValue(key string, value interface{}) error {
    switch v := value.(type) {
    case string:
        // Handle string
        return nil
    case int:
        // Handle int
        return nil
    case time.Time:
        // Handle time
        return nil
    case []byte:
        // Handle bytes
        return nil
    default:
        return fmt.Errorf("unsupported type: %T", v)
    }
}
```

---

## Concurrency Patterns

### 1. Worker Pool Pattern

Efficient parallel processing dengan bounded concurrency.

```go
type WorkerPool struct {
    workers   int
    jobs      chan Job
    results   chan Result
    wg        sync.WaitGroup
    ctx       context.Context
    cancel    context.CancelFunc
}

type Job struct {
    ID   string
    Data []byte
}

type Result struct {
    JobID string
    Data  []byte
    Error error
}

func NewWorkerPool(workers int) *WorkerPool {
    ctx, cancel := context.WithCancel(context.Background())

    return &WorkerPool{
        workers: workers,
        jobs:    make(chan Job, workers*2),    // Buffer untuk reduce blocking
        results: make(chan Result, workers*2),
        ctx:     ctx,
        cancel:  cancel,
    }
}

func (wp *WorkerPool) Start() {
    for i := 0; i < wp.workers; i++ {
        wp.wg.Add(1)
        go wp.worker(i)
    }
}

func (wp *WorkerPool) worker(id int) {
    defer wp.wg.Done()

    log.Printf("Worker %d started", id)

    for {
        select {
        case <-wp.ctx.Done():
            log.Printf("Worker %d stopped", id)
            return

        case job, ok := <-wp.jobs:
            if !ok {
                return
            }

            // Process job
            result := wp.processJob(job)

            // Send result
            select {
            case wp.results <- result:
            case <-wp.ctx.Done():
                return
            }
        }
    }
}

func (wp *WorkerPool) processJob(job Job) Result {
    // Actual processing logic
    time.Sleep(100 * time.Millisecond) // Simulate work

    return Result{
        JobID: job.ID,
        Data:  job.Data,
        Error: nil,
    }
}

func (wp *WorkerPool) Submit(job Job) error {
    select {
    case wp.jobs <- job:
        return nil
    case <-wp.ctx.Done():
        return fmt.Errorf("worker pool stopped")
    }
}

func (wp *WorkerPool) Results() <-chan Result {
    return wp.results
}

func (wp *WorkerPool) Stop() {
    close(wp.jobs)  // No more jobs
    wp.wg.Wait()    // Wait for workers to finish
    close(wp.results)
    wp.cancel()     // Cancel context
}

// Usage example
func main() {
    pool := NewWorkerPool(5)
    pool.Start()

    // Submit jobs
    go func() {
        for i := 0; i < 100; i++ {
            pool.Submit(Job{
                ID:   fmt.Sprintf("job-%d", i),
                Data: []byte(fmt.Sprintf("data-%d", i)),
            })
        }
    }()

    // Collect results
    for result := range pool.Results() {
        if result.Error != nil {
            log.Printf("Job %s failed: %v", result.JobID, result.Error)
        } else {
            log.Printf("Job %s completed", result.JobID)
        }
    }

    pool.Stop()
}
```

### 2. Pipeline Pattern

Chaining processing stages dengan channels.

```go
type Stage func(<-chan interface{}) <-chan interface{}

// Pipeline builder
func Pipeline(stages ...Stage) Stage {
    return func(in <-chan interface{}) <-chan interface{} {
        out := in
        for _, stage := range stages {
            out = stage(out)
        }
        return out
    }
}

// Example stages
func DecodeStage() Stage {
    return func(in <-chan interface{}) <-chan interface{} {
        out := make(chan interface{})

        go func() {
            defer close(out)

            for data := range in {
                // Decode JSON
                var msg Message
                if err := json.Unmarshal(data.([]byte), &msg); err != nil {
                    continue
                }
                out <- msg
            }
        }()

        return out
    }
}

func ValidateStage() Stage {
    return func(in <-chan interface{}) <-chan interface{} {
        out := make(chan interface{})

        go func() {
            defer close(out)

            for data := range in {
                msg := data.(Message)

                // Validate
                if msg.Subject == "" || len(msg.Data) == 0 {
                    continue
                }

                out <- msg
            }
        }()

        return out
    }
}

func TransformStage() Stage {
    return func(in <-chan interface{}) <-chan interface{} {
        out := make(chan interface{})

        go func() {
            defer close(out)

            for data := range in {
                msg := data.(Message)

                // Transform
                msg.Subject = strings.ToUpper(msg.Subject)

                out <- msg
            }
        }()

        return out
    }
}

// Usage
func main() {
    // Input channel
    input := make(chan interface{})

    // Create pipeline
    pipeline := Pipeline(
        DecodeStage(),
        ValidateStage(),
        TransformStage(),
    )

    // Start pipeline
    output := pipeline(input)

    // Feed data
    go func() {
        for i := 0; i < 100; i++ {
            data := []byte(fmt.Sprintf(`{"subject":"msg-%d","data":"..."}`, i))
            input <- data
        }
        close(input)
    }()

    // Consume results
    for msg := range output {
        fmt.Printf("Processed: %+v\n", msg)
    }
}
```

### 3. Fan-Out/Fan-In Pattern

Distribute work to multiple workers dan aggregate results.

```go
// Fan-out: distribute work
func fanOut(input <-chan Job, workers int) []<-chan Result {
    channels := make([]<-chan Result, workers)

    for i := 0; i < workers; i++ {
        channels[i] = worker(input)
    }

    return channels
}

func worker(input <-chan Job) <-chan Result {
    output := make(chan Result)

    go func() {
        defer close(output)

        for job := range input {
            // Process job
            result := processJob(job)
            output <- result
        }
    }()

    return output
}

// Fan-in: merge results dari multiple channels
func fanIn(channels ...<-chan Result) <-chan Result {
    merged := make(chan Result)
    var wg sync.WaitGroup

    // Start goroutine untuk each channel
    for _, ch := range channels {
        wg.Add(1)

        go func(c <-chan Result) {
            defer wg.Done()

            for result := range c {
                merged <- result
            }
        }(ch)
    }

    // Close merged channel when all inputs closed
    go func() {
        wg.Wait()
        close(merged)
    }()

    return merged
}

// Usage
func main() {
    jobs := make(chan Job, 100)

    // Send jobs
    go func() {
        for i := 0; i < 100; i++ {
            jobs <- Job{ID: fmt.Sprintf("job-%d", i)}
        }
        close(jobs)
    }()

    // Fan-out to 5 workers
    workerChannels := fanOut(jobs, 5)

    // Fan-in results
    results := fanIn(workerChannels...)

    // Process results
    for result := range results {
        fmt.Printf("Result: %+v\n", result)
    }
}
```

### 4. Circuit Breaker Pattern

Prevent cascading failures dengan automatic recovery.

```go
type CircuitBreaker struct {
    maxFailures  int
    timeout      time.Duration
    state        State
    failures     int
    lastFailTime time.Time
    mu           sync.RWMutex
}

type State int

const (
    StateClosed State = iota  // Normal operation
    StateOpen                 // Circuit broken
    StateHalfOpen            // Testing recovery
)

func NewCircuitBreaker(maxFailures int, timeout time.Duration) *CircuitBreaker {
    return &CircuitBreaker{
        maxFailures: maxFailures,
        timeout:     timeout,
        state:       StateClosed,
    }
}

func (cb *CircuitBreaker) Call(fn func() error) error {
    cb.mu.Lock()

    // Check if circuit should transition from open to half-open
    if cb.state == StateOpen {
        if time.Since(cb.lastFailTime) > cb.timeout {
            cb.state = StateHalfOpen
            cb.failures = 0
        }
    }

    state := cb.state
    cb.mu.Unlock()

    // Reject if circuit is open
    if state == StateOpen {
        return fmt.Errorf("circuit breaker is open")
    }

    // Execute function
    err := fn()

    cb.mu.Lock()
    defer cb.mu.Unlock()

    if err != nil {
        cb.failures++
        cb.lastFailTime = time.Now()

        if cb.failures >= cb.maxFailures {
            cb.state = StateOpen
        }

        return err
    }

    // Success - reset
    if cb.state == StateHalfOpen {
        cb.state = StateClosed
    }
    cb.failures = 0

    return nil
}

func (cb *CircuitBreaker) State() State {
    cb.mu.RLock()
    defer cb.mu.RUnlock()
    return cb.state
}

// Usage dengan JetStream publish
type ResilientPublisher struct {
    js      nats.JetStreamContext
    breaker *CircuitBreaker
}

func (p *ResilientPublisher) Publish(subject string, data []byte) error {
    return p.breaker.Call(func() error {
        _, err := p.js.Publish(subject, data,
            nats.AckWait(5*time.Second),
        )
        return err
    })
}

func main() {
    nc, _ := nats.Connect("nats://localhost:4222")
    js, _ := nc.JetStream()

    publisher := &ResilientPublisher{
        js:      js,
        breaker: NewCircuitBreaker(5, 30*time.Second),
    }

    // Publish dengan circuit breaker protection
    for i := 0; i < 100; i++ {
        err := publisher.Publish("test", []byte("data"))
        if err != nil {
            log.Printf("Publish failed: %v", err)
            time.Sleep(1 * time.Second)
            continue
        }
    }
}
```

### 5. Semaphore Pattern untuk Resource Limiting

```go
type Semaphore struct {
    permits chan struct{}
}

func NewSemaphore(max int) *Semaphore {
    return &Semaphore{
        permits: make(chan struct{}, max),
    }
}

func (s *Semaphore) Acquire() {
    s.permits <- struct{}{}
}

func (s *Semaphore) Release() {
    <-s.permits
}

func (s *Semaphore) TryAcquire(timeout time.Duration) bool {
    select {
    case s.permits <- struct{}{}:
        return true
    case <-time.After(timeout):
        return false
    }
}

// Usage: Limit concurrent consumers
type Consumer struct {
    sem         *Semaphore
    maxConcurrent int
}

func (c *Consumer) ProcessMessage(msg *Message) error {
    // Acquire semaphore
    if !c.sem.TryAcquire(5 * time.Second) {
        return fmt.Errorf("processing capacity exceeded")
    }
    defer c.sem.Release()

    // Process message
    return c.doProcess(msg)
}

func main() {
    consumer := &Consumer{
        sem: NewSemaphore(10), // Max 10 concurrent
    }

    // Process messages
    for msg := range messages {
        go consumer.ProcessMessage(msg)
    }
}
```

---

## Structural Patterns

### 1. Repository Pattern

Abstraction over storage layer untuk testability.

```go
// Repository interface
type MessageRepository interface {
    Store(msg *Message) error
    Get(seq uint64) (*Message, error)
    Delete(seq uint64) error
    List(start, end uint64) ([]*Message, error)
    Count() (uint64, error)
}

// File-based implementation
type FileMessageRepository struct {
    dir   string
    index map[uint64]*IndexEntry
    mu    sync.RWMutex
}

func (r *FileMessageRepository) Store(msg *Message) error {
    r.mu.Lock()
    defer r.mu.Unlock()

    // Encode message
    data := encodeMessage(msg)

    // Write to file
    filename := filepath.Join(r.dir, fmt.Sprintf("%d.msg", msg.Sequence))
    if err := ioutil.WriteFile(filename, data, 0640); err != nil {
        return err
    }

    // Update index
    r.index[msg.Sequence] = &IndexEntry{
        Sequence: msg.Sequence,
        Offset:   0,
        Size:     uint32(len(data)),
    }

    return nil
}

func (r *FileMessageRepository) Get(seq uint64) (*Message, error) {
    r.mu.RLock()
    defer r.mu.RUnlock()

    // Check index
    entry, exists := r.index[seq]
    if !exists {
        return nil, ErrNotFound
    }

    // Read file
    filename := filepath.Join(r.dir, fmt.Sprintf("%d.msg", seq))
    data, err := ioutil.ReadFile(filename)
    if err != nil {
        return nil, err
    }

    // Decode message
    return decodeMessage(data)
}

// Memory implementation untuk testing
type MemoryMessageRepository struct {
    messages map[uint64]*Message
    mu       sync.RWMutex
}

func (r *MemoryMessageRepository) Store(msg *Message) error {
    r.mu.Lock()
    defer r.mu.Unlock()

    r.messages[msg.Sequence] = msg
    return nil
}

func (r *MemoryMessageRepository) Get(seq uint64) (*Message, error) {
    r.mu.RLock()
    defer r.mu.RUnlock()

    msg, exists := r.messages[seq]
    if !exists {
        return nil, ErrNotFound
    }

    return msg, nil
}

// Service uses repository interface
type StreamService struct {
    repo MessageRepository
}

func (s *StreamService) PublishMessage(msg *Message) error {
    // Business logic
    if err := validateMessage(msg); err != nil {
        return err
    }

    // Store using repository
    return s.repo.Store(msg)
}

// Easy testing dengan mock repository
type MockMessageRepository struct {
    mock.Mock
}

func (m *MockMessageRepository) Store(msg *Message) error {
    args := m.Called(msg)
    return args.Error(0)
}

func TestStreamService_PublishMessage(t *testing.T) {
    repo := new(MockMessageRepository)
    repo.On("Store", mock.Anything).Return(nil)

    service := &StreamService{repo: repo}

    msg := &Message{Sequence: 1, Data: []byte("test")}
    err := service.PublishMessage(msg)

    assert.NoError(t, err)
    repo.AssertExpectations(t)
}
```

### 2. Adapter Pattern

Convert satu interface ke another untuk compatibility.

```go
// Legacy storage interface
type LegacyStorage interface {
    Put(key string, value []byte) error
    Get(key string) ([]byte, error)
}

// New storage interface
type Storage interface {
    Store(msg *Message) error
    Load(seq uint64) (*Message, error)
}

// Adapter
type StorageAdapter struct {
    legacy LegacyStorage
}

func (a *StorageAdapter) Store(msg *Message) error {
    key := fmt.Sprintf("msg:%d", msg.Sequence)
    data := encodeMessage(msg)
    return a.legacy.Put(key, data)
}

func (a *StorageAdapter) Load(seq uint64) (*Message, error) {
    key := fmt.Sprintf("msg:%d", seq)
    data, err := a.legacy.Get(key)
    if err != nil {
        return nil, err
    }
    return decodeMessage(data)
}

// Usage
func main() {
    legacyStore := &LegacyFileStore{}

    // Adapt to new interface
    storage := &StorageAdapter{legacy: legacyStore}

    // Use with new code
    service := &StreamService{storage: storage}
}
```

### 3. Decorator Pattern

Add behavior without modifying original struct.

```go
// Base publisher
type Publisher interface {
    Publish(subject string, data []byte) error
}

// Concrete publisher
type NATSPublisher struct {
    js nats.JetStreamContext
}

func (p *NATSPublisher) Publish(subject string, data []byte) error {
    _, err := p.js.Publish(subject, data)
    return err
}

// Decorator: Add logging
type LoggingPublisher struct {
    publisher Publisher
    logger    *log.Logger
}

func (p *LoggingPublisher) Publish(subject string, data []byte) error {
    p.logger.Printf("Publishing to %s: %d bytes", subject, len(data))

    err := p.publisher.Publish(subject, data)

    if err != nil {
        p.logger.Printf("Publish failed: %v", err)
    } else {
        p.logger.Printf("Publish succeeded")
    }

    return err
}

// Decorator: Add metrics
type MetricsPublisher struct {
    publisher Publisher
    counter   *prometheus.CounterVec
    histogram *prometheus.HistogramVec
}

func (p *MetricsPublisher) Publish(subject string, data []byte) error {
    start := time.Now()

    err := p.publisher.Publish(subject, data)

    duration := time.Since(start).Seconds()

    if err != nil {
        p.counter.WithLabelValues(subject, "error").Inc()
    } else {
        p.counter.WithLabelValues(subject, "success").Inc()
    }

    p.histogram.WithLabelValues(subject).Observe(duration)

    return err
}

// Decorator: Add retry
type RetryPublisher struct {
    publisher  Publisher
    maxRetries int
    backoff    time.Duration
}

func (p *RetryPublisher) Publish(subject string, data []byte) error {
    var err error

    for i := 0; i < p.maxRetries; i++ {
        err = p.publisher.Publish(subject, data)
        if err == nil {
            return nil
        }

        time.Sleep(p.backoff * time.Duration(i+1))
    }

    return fmt.Errorf("max retries exceeded: %w", err)
}

// Stack decorators
func main() {
    nc, _ := nats.Connect("nats://localhost:4222")
    js, _ := nc.JetStream()

    // Base publisher
    publisher := &NATSPublisher{js: js}

    // Add logging
    publisher = &LoggingPublisher{
        publisher: publisher,
        logger:    log.New(os.Stdout, "NATS: ", log.LstdFlags),
    }

    // Add metrics
    publisher = &MetricsPublisher{
        publisher: publisher,
        counter:   publishCounter,
        histogram: publishLatency,
    }

    // Add retry
    publisher = &RetryPublisher{
        publisher:  publisher,
        maxRetries: 3,
        backoff:    100 * time.Millisecond,
    }

    // Use decorated publisher
    publisher.Publish("test", []byte("data"))
}
```

---

## Behavioral Patterns

### 1. Strategy Pattern untuk Retention Policies

```go
// Strategy interface
type RetentionStrategy interface {
    ShouldRetain(stream *Stream, msg *Message) bool
    OnMessageAck(stream *Stream, msg *Message, consumer *Consumer)
}

// Limits strategy
type LimitsRetention struct {
    maxMsgs  int64
    maxBytes int64
    maxAge   time.Duration
}

func (r *LimitsRetention) ShouldRetain(stream *Stream, msg *Message) bool {
    state := stream.State()

    if r.maxMsgs > 0 && state.Msgs >= uint64(r.maxMsgs) {
        return false
    }

    if r.maxBytes > 0 && state.Bytes >= uint64(r.maxBytes) {
        return false
    }

    if r.maxAge > 0 && time.Since(msg.Timestamp) > r.maxAge {
        return false
    }

    return true
}

func (r *LimitsRetention) OnMessageAck(stream *Stream, msg *Message, consumer *Consumer) {
    // No action for limits retention
}

// WorkQueue strategy
type WorkQueueRetention struct{}

func (r *WorkQueueRetention) ShouldRetain(stream *Stream, msg *Message) bool {
    return true // Retain until acked
}

func (r *WorkQueueRetention) OnMessageAck(stream *Stream, msg *Message, consumer *Consumer) {
    // Delete message after any consumer acks
    stream.DeleteMessage(msg.Sequence)
}

// Interest strategy
type InterestRetention struct {
    limits *LimitsRetention
}

func (r *InterestRetention) ShouldRetain(stream *Stream, msg *Message) bool {
    // Apply limits first
    if !r.limits.ShouldRetain(stream, msg) {
        return false
    }

    // Check if any consumers interested
    for _, consumer := range stream.Consumers() {
        if consumer.IsInterested(msg) && !consumer.HasAcked(msg) {
            return true
        }
    }

    return false
}

func (r *InterestRetention) OnMessageAck(stream *Stream, msg *Message, consumer *Consumer) {
    // Check if all interested consumers have acked
    for _, c := range stream.Consumers() {
        if c.IsInterested(msg) && !c.HasAcked(msg) {
            return // Still has interest
        }
    }

    // No more interest - delete
    stream.DeleteMessage(msg.Sequence)
}

// Stream uses strategy
type Stream struct {
    retention RetentionStrategy
    // ... other fields
}

func (s *Stream) SetRetentionStrategy(strategy RetentionStrategy) {
    s.retention = strategy
}

func (s *Stream) StoreMessage(msg *Message) error {
    if !s.retention.ShouldRetain(s, msg) {
        return ErrRetentionLimitExceeded
    }

    return s.store.Store(msg)
}
```

### 2. Observer Pattern untuk Stream Events

```go
// Observer interface
type StreamObserver interface {
    OnMessageStored(stream *Stream, msg *Message)
    OnMessageDeleted(stream *Stream, seq uint64)
    OnConsumerCreated(stream *Stream, consumer *Consumer)
}

// Subject (Observable)
type Stream struct {
    observers []StreamObserver
    mu        sync.RWMutex
    // ... other fields
}

func (s *Stream) Attach(observer StreamObserver) {
    s.mu.Lock()
    defer s.mu.Unlock()

    s.observers = append(s.observers, observer)
}

func (s *Stream) Detach(observer StreamObserver) {
    s.mu.Lock()
    defer s.mu.Unlock()

    for i, obs := range s.observers {
        if obs == observer {
            s.observers = append(s.observers[:i], s.observers[i+1:]...)
            return
        }
    }
}

func (s *Stream) notifyMessageStored(msg *Message) {
    s.mu.RLock()
    observers := make([]StreamObserver, len(s.observers))
    copy(observers, s.observers)
    s.mu.RUnlock()

    for _, observer := range observers {
        observer.OnMessageStored(s, msg)
    }
}

// Concrete observers
type MetricsObserver struct {
    msgCount   *prometheus.CounterVec
    bytesCount *prometheus.CounterVec
}

func (o *MetricsObserver) OnMessageStored(stream *Stream, msg *Message) {
    o.msgCount.WithLabelValues(stream.Name()).Inc()
    o.bytesCount.WithLabelValues(stream.Name()).Add(float64(len(msg.Data)))
}

func (o *MetricsObserver) OnMessageDeleted(stream *Stream, seq uint64) {
    o.msgCount.WithLabelValues(stream.Name()).Dec()
}

func (o *MetricsObserver) OnConsumerCreated(stream *Stream, consumer *Consumer) {
    // Track consumer metrics
}

type AuditObserver struct {
    logger *log.Logger
}

func (o *AuditObserver) OnMessageStored(stream *Stream, msg *Message) {
    o.logger.Printf("Message stored: stream=%s seq=%d subject=%s",
        stream.Name(), msg.Sequence, msg.Subject)
}

func (o *AuditObserver) OnMessageDeleted(stream *Stream, seq uint64) {
    o.logger.Printf("Message deleted: stream=%s seq=%d", stream.Name(), seq)
}

func (o *AuditObserver) OnConsumerCreated(stream *Stream, consumer *Consumer) {
    o.logger.Printf("Consumer created: stream=%s consumer=%s",
        stream.Name(), consumer.Name())
}

// Usage
func main() {
    stream := NewStream("EVENTS")

    // Attach observers
    stream.Attach(&MetricsObserver{
        msgCount:   messageCounter,
        bytesCount: bytesCounter,
    })

    stream.Attach(&AuditObserver{
        logger: log.New(os.Stdout, "AUDIT: ", log.LstdFlags),
    })

    // Operations will trigger observers
    stream.StoreMessage(msg)
}
```

### 3. Command Pattern untuk API Operations

```go
// Command interface
type Command interface {
    Execute() error
    Undo() error
}

// Create stream command
type CreateStreamCommand struct {
    js     *JetStream
    config StreamConfig
    stream *Stream // Set after execution
}

func (c *CreateStreamCommand) Execute() error {
    stream, err := c.js.createStream(&c.config)
    if err != nil {
        return err
    }

    c.stream = stream
    return nil
}

func (c *CreateStreamCommand) Undo() error {
    if c.stream != nil {
        return c.js.deleteStream(c.stream.Name())
    }
    return nil
}

// Delete stream command
type DeleteStreamCommand struct {
    js       *JetStream
    name     string
    snapshot *StreamSnapshot // Backup for undo
}

func (c *DeleteStreamCommand) Execute() error {
    // Backup stream before deletion
    stream := c.js.lookupStream(c.name)
    if stream != nil {
        c.snapshot = stream.CreateSnapshot()
    }

    return c.js.deleteStream(c.name)
}

func (c *DeleteStreamCommand) Undo() error {
    if c.snapshot != nil {
        return c.js.restoreStream(c.snapshot)
    }
    return nil
}

// Command invoker
type CommandInvoker struct {
    history []Command
    current int
}

func (ci *CommandInvoker) Execute(cmd Command) error {
    if err := cmd.Execute(); err != nil {
        return err
    }

    // Clear redo history
    ci.history = ci.history[:ci.current]

    // Add to history
    ci.history = append(ci.history, cmd)
    ci.current++

    return nil
}

func (ci *CommandInvoker) Undo() error {
    if ci.current <= 0 {
        return fmt.Errorf("nothing to undo")
    }

    ci.current--
    return ci.history[ci.current].Undo()
}

func (ci *CommandInvoker) Redo() error {
    if ci.current >= len(ci.history) {
        return fmt.Errorf("nothing to redo")
    }

    cmd := ci.history[ci.current]
    ci.current++

    return cmd.Execute()
}
```

---

## Error Handling Patterns

### 1. Wrapped Errors dengan Context

```go
// Custom error types
type StreamError struct {
    Op      string // Operation
    Stream  string // Stream name
    Err     error  // Underlying error
}

func (e *StreamError) Error() string {
    return fmt.Sprintf("%s stream %s: %v", e.Op, e.Stream, e.Err)
}

func (e *StreamError) Unwrap() error {
    return e.Err
}

// Error constructors
func ErrStreamNotFound(stream string) error {
    return &StreamError{
        Op:     "lookup",
        Stream: stream,
        Err:    errors.New("stream not found"),
    }
}

func ErrStreamExists(stream string) error {
    return &StreamError{
        Op:     "create",
        Stream: stream,
        Err:    errors.New("stream already exists"),
    }
}

// Usage dengan errors.Is dan errors.As
func (js *JetStream) GetStream(name string) (*Stream, error) {
    stream := js.lookupStream(name)
    if stream == nil {
        return nil, ErrStreamNotFound(name)
    }
    return stream, nil
}

func main() {
    stream, err := js.GetStream("ORDERS")
    if err != nil {
        // Check error type
        var streamErr *StreamError
        if errors.As(err, &streamErr) {
            log.Printf("Stream error: op=%s stream=%s", streamErr.Op, streamErr.Stream)
        }

        // Check specific error
        if errors.Is(err, ErrNotFound) {
            log.Println("Stream not found")
        }

        return
    }
}
```

### 2. Result Type Pattern

```go
// Result type untuk operations yang dapat fail
type Result struct {
    value interface{}
    err   error
}

func Success(value interface{}) Result {
    return Result{value: value, err: nil}
}

func Failure(err error) Result {
    return Result{err: err}
}

func (r Result) IsSuccess() bool {
    return r.err == nil
}

func (r Result) IsFailure() bool {
    return r.err != nil
}

func (r Result) Value() interface{} {
    if r.err != nil {
        panic("called Value() on failure result")
    }
    return r.value
}

func (r Result) Error() error {
    return r.err
}

// Usage
func (s *Stream) GetMessage(seq uint64) Result {
    msg, err := s.store.Load(seq)
    if err != nil {
        return Failure(err)
    }
    return Success(msg)
}

func main() {
    result := stream.GetMessage(123)

    if result.IsSuccess() {
        msg := result.Value().(*Message)
        fmt.Printf("Message: %+v\n", msg)
    } else {
        fmt.Printf("Error: %v\n", result.Error())
    }
}
```

---

## Testing Patterns

### 1. Table-Driven Tests

```go
func TestSubjectMatches(t *testing.T) {
    tests := []struct {
        name     string
        subject  string
        pattern  string
        expected bool
    }{
        {
            name:     "exact match",
            subject:  "orders.new",
            pattern:  "orders.new",
            expected: true,
        },
        {
            name:     "single wildcard",
            subject:  "orders.new",
            pattern:  "orders.*",
            expected: true,
        },
        {
            name:     "multi wildcard",
            subject:  "orders.new.usa.california",
            pattern:  "orders.>",
            expected: true,
        },
        {
            name:     "no match",
            subject:  "users.new",
            pattern:  "orders.*",
            expected: false,
        },
    }

    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            result := SubjectMatches(tt.subject, tt.pattern)
            if result != tt.expected {
                t.Errorf("SubjectMatches(%q, %q) = %v, want %v",
                    tt.subject, tt.pattern, result, tt.expected)
            }
        })
    }
}
```

### 2. Test Fixtures Pattern

```go
type TestFixture struct {
    nc     *nats.Conn
    js     nats.JetStreamContext
    stream *Stream
    cleanup []func()
}

func NewTestFixture(t *testing.T) *TestFixture {
    // Start embedded NATS server
    opts := &server.Options{
        JetStream: true,
        StoreDir:  t.TempDir(),
    }
    ns, err := server.NewServer(opts)
    require.NoError(t, err)

    go ns.Start()
    require.True(t, ns.ReadyForConnections(5*time.Second))

    // Connect client
    nc, err := nats.Connect(ns.ClientURL())
    require.NoError(t, err)

    js, err := nc.JetStream()
    require.NoError(t, err)

    fixture := &TestFixture{
        nc: nc,
        js: js,
        cleanup: []func(){
            func() { nc.Close() },
            func() { ns.Shutdown() },
        },
    }

    return fixture
}

func (f *TestFixture) CreateStream(name string, subjects []string) {
    _, err := f.js.AddStream(&nats.StreamConfig{
        Name:     name,
        Subjects: subjects,
    })
    if err != nil {
        panic(err)
    }

    f.cleanup = append(f.cleanup, func() {
        f.js.DeleteStream(name)
    })
}

func (f *TestFixture) Cleanup() {
    for i := len(f.cleanup) - 1; i >= 0; i-- {
        f.cleanup[i]()
    }
}

// Usage
func TestStreamOperations(t *testing.T) {
    fixture := NewTestFixture(t)
    defer fixture.Cleanup()

    fixture.CreateStream("ORDERS", []string{"orders.>"})

    // Test operations
    _, err := fixture.js.Publish("orders.new", []byte("test"))
    require.NoError(t, err)

    info, err := fixture.js.StreamInfo("ORDERS")
    require.NoError(t, err)
    assert.Equal(t, uint64(1), info.State.Msgs)
}
```

---

## Performance Patterns

### 1. Object Pool Pattern

Reduce allocations untuk frequently created objects.

```go
var messagePool = sync.Pool{
    New: func() interface{} {
        return &Message{
            Header: make(Header),
        }
    },
}

func AcquireMessage() *Message {
    return messagePool.Get().(*Message)
}

func ReleaseMessage(msg *Message) {
    // Reset message
    msg.Subject = ""
    msg.Data = msg.Data[:0]
    msg.Sequence = 0

    // Clear header
    for k := range msg.Header {
        delete(msg.Header, k)
    }

    messagePool.Put(msg)
}

// Usage
func processMessage(data []byte) {
    msg := AcquireMessage()
    defer ReleaseMessage(msg)

    // Use message
    msg.Subject = "test"
    msg.Data = append(msg.Data, data...)

    // Process...
}
```

### 2. Batch Processing Pattern

```go
type Batcher struct {
    batchSize int
    flushInterval time.Duration
    buffer    []Message
    mu        sync.Mutex
    processor func([]Message) error
}

func (b *Batcher) Add(msg Message) error {
    b.mu.Lock()
    defer b.mu.Unlock()

    b.buffer = append(b.buffer, msg)

    if len(b.buffer) >= b.batchSize {
        return b.flushLocked()
    }

    return nil
}

func (b *Batcher) flushLocked() error {
    if len(b.buffer) == 0 {
        return nil
    }

    batch := make([]Message, len(b.buffer))
    copy(batch, b.buffer)
    b.buffer = b.buffer[:0]

    return b.processor(batch)
}

func (b *Batcher) Start() {
    ticker := time.NewTicker(b.flushInterval)

    go func() {
        for range ticker.C {
            b.mu.Lock()
            b.flushLocked()
            b.mu.Unlock()
        }
    }()
}
```

---

## Kesimpulan

Design patterns dan Go interface patterns yang digunakan di NATS JetStream mencakup:

**Interface Patterns:**
- Interface segregation untuk flexibility
- Functional options untuk clean configuration
- Accept interfaces, return structs untuk testing

**Concurrency Patterns:**
- Worker pool untuk bounded parallelism
- Pipeline untuk data transformation
- Circuit breaker untuk resilience

**Structural Patterns:**
- Repository untuk storage abstraction
- Adapter untuk compatibility
- Decorator untuk composable behavior

**Behavioral Patterns:**
- Strategy untuk pluggable algorithms
- Observer untuk event notification
- Command untuk undo/redo operations

**Performance Patterns:**
- Object pooling untuk reduced allocations
- Batch processing untuk efficiency

Patterns ini memungkinkan JetStream untuk achieve:
- **High performance** dengan minimal allocations
- **Testability** dengan interface-based design
- **Flexibility** dengan pluggable components
- **Reliability** dengan proper error handling dan circuit breakers
- **Maintainability** dengan clean separation of concerns
