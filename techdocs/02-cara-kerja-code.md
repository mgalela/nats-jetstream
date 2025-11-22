# Cara Kerja Code NATS JetStream - Detail Implementasi

## Daftar Isi
1. [Message Flow End-to-End](#message-flow-end-to-end)
2. [Stream Lifecycle](#stream-lifecycle)
3. [Consumer Lifecycle](#consumer-lifecycle)
4. [Clustering dan Replication](#clustering-dan-replication)
5. [Storage Layer](#storage-layer)
6. [API Request Processing](#api-request-processing)
7. [Internal Data Structures](#internal-data-structures)

---

## Message Flow End-to-End

### 1. Message Publishing Flow

Berikut adalah detail step-by-step bagaimana message dipublikasikan ke JetStream:

```
Client → NATS Connection → Subject Router → Stream → Storage → Replication → Consumers
```

#### Step 1: Client Publishes Message

```go
// Client code
js, _ := nc.JetStream()

msg := &nats.Msg{
    Subject: "orders.new",
    Data:    []byte(`{"order_id": "12345", "amount": 100}`),
    Header:  nats.Header{
        "Nats-Msg-Id": []string{"order-12345-uuid"},
    },
}

pubAck, err := js.PublishMsg(msg)
// pubAck contains: Stream, Sequence, Duplicate (bool)
```

**Internal Processing:**

```go
// Simplified internal flow dalam nats-server

func (s *Server) processJetStreamPublish(c *client, msg *nats.Msg) {
    // 1. Parse subject dan identify target stream(s)
    streams := s.jetstream.findStreamsForSubject(msg.Subject)

    if len(streams) == 0 {
        // No stream matches - return error
        c.sendError("no stream matches subject")
        return
    }

    for _, stream := range streams {
        // 2. Process each matching stream
        pubAck, err := stream.processInboundMessage(msg)

        if err != nil {
            c.sendError(err.Error())
            return
        }

        // 3. Send acknowledgment back to client
        c.sendPubAck(pubAck)
    }
}
```

#### Step 2: Stream Receives Message

```go
func (s *Stream) processInboundMessage(msg *nats.Msg) (*PubAck, error) {
    // 1. Acquire stream lock (critical section)
    s.mu.Lock()
    defer s.mu.Unlock()

    // 2. Check duplicate detection
    if msgID := msg.Header.Get("Nats-Msg-Id"); msgID != "" {
        if isDup, seq := s.duplicateTracker.Check(msgID); isDup {
            // Return existing sequence number
            return &PubAck{
                Stream:    s.name,
                Sequence:  seq,
                Duplicate: true,
            }, nil
        }
    }

    // 3. Validate message
    if err := s.validateMessage(msg); err != nil {
        return nil, err
    }

    // 4. Check retention limits BEFORE storing
    if !s.retentionPolicy.AllowStore(s) {
        // Apply discard policy
        if s.config.Discard == DiscardNew {
            return nil, ErrMaxMsgs
        }
        // DiscardOld: remove oldest message
        s.removeFirstMsg()
    }

    // 5. Assign sequence number
    s.state.LastSeq++
    seq := s.state.LastSeq

    // 6. Create internal message structure
    internalMsg := &StoredMessage{
        Subject:   msg.Subject,
        Sequence:  seq,
        Timestamp: time.Now(),
        Data:      msg.Data,
        Headers:   msg.Header,
    }

    // 7. Store to storage engine
    if err := s.store.StoreMsg(internalMsg); err != nil {
        s.state.LastSeq-- // Rollback sequence
        return nil, err
    }

    // 8. Update stream state
    s.state.Msgs++
    s.state.Bytes += uint64(len(msg.Data))
    s.state.LastTime = internalMsg.Timestamp

    // 9. Track for duplicate detection
    if msgID := msg.Header.Get("Nats-Msg-Id"); msgID != "" {
        s.duplicateTracker.Track(msgID, seq)
    }

    // 10. Notify consumers (observer pattern)
    s.notifyConsumers(internalMsg)

    // 11. Trigger replication (if clustered)
    if s.isClustered() {
        s.replicateMsg(internalMsg)
    }

    // 12. Return acknowledgment
    return &PubAck{
        Stream:    s.name,
        Sequence:  seq,
        Duplicate: false,
    }, nil
}
```

#### Step 3: Message Validation

```go
func (s *Stream) validateMessage(msg *nats.Msg) error {
    // 1. Check message size limit
    if s.config.MaxMsgSize > 0 && int32(len(msg.Data)) > s.config.MaxMsgSize {
        return ErrMaxMsgSize
    }

    // 2. Check subject matches stream subjects
    matched := false
    for _, subj := range s.config.Subjects {
        if subjectMatches(msg.Subject, subj) {
            matched = true
            break
        }
    }
    if !matched {
        return ErrSubjectMismatch
    }

    // 3. Validate headers (if any specific requirements)
    // ...

    return nil
}
```

#### Step 4: Storage Layer Writing

```go
func (fs *FileStore) StoreMsg(msg *StoredMessage) error {
    // 1. Get current block file (or create new if needed)
    blk := fs.getCurrentBlock()

    // 2. Check if block rotation needed
    if blk.Size() >= fs.config.MaxBlockSize {
        blk = fs.rotateBlock()
    }

    // 3. Serialize message
    data := fs.encodeMessage(msg)

    // 4. Write to block file
    offset, err := blk.Write(data)
    if err != nil {
        return err
    }

    // 5. Update index
    fs.index.Add(msg.Sequence, IndexEntry{
        BlockID: blk.ID,
        Offset:  offset,
        Size:    uint32(len(data)),
        Time:    msg.Timestamp,
    })

    // 6. Sync to disk (based on sync policy)
    if fs.config.SyncAlways {
        // Immediate fsync (slower but most durable)
        return blk.Sync()
    } else {
        // Buffered sync (handled by periodic sync goroutine)
        fs.markDirty(blk)
        return nil
    }
}
```

#### Step 5: Consumer Notification

```go
func (s *Stream) notifyConsumers(msg *StoredMessage) {
    // Iterate all consumers attached to this stream
    for _, consumer := range s.consumers {
        // Check if consumer is interested in this message
        if consumer.filterMatches(msg.Subject) {
            consumer.notify(msg)
        }
    }
}

func (c *Consumer) notify(msg *StoredMessage) {
    // For push consumers
    if c.isPush() {
        c.pushQueue <- msg
        return
    }

    // For pull consumers
    if c.hasPendingPulls() {
        c.deliverToPuller(msg)
    }
}
```

#### Step 6: Replication to Cluster Peers

```go
func (s *Stream) replicateMsg(msg *StoredMessage) {
    if !s.isClustered() || !s.isLeader() {
        return
    }

    // Create replication entry
    entry := &ReplicationEntry{
        Type:     EntryMessage,
        Sequence: msg.Sequence,
        Data:     s.encodeMsg(msg),
    }

    // Append to RAFT log
    s.raft.Propose(entry)

    // RAFT will:
    // 1. Replicate to followers
    // 2. Wait for quorum
    // 3. Commit entry
    // 4. Apply to state machine on all nodes
}
```

---

### 2. Message Consumption Flow (Pull Consumer)

```
Consumer Request → Stream → Message Selection → Delivery → Acknowledgment → Cleanup
```

#### Step 1: Consumer Requests Message

```go
// Client code
sub, _ := js.PullSubscribe("orders.>", "WORKER")

// Request next message
msgs, _ := sub.Fetch(1)
msg := msgs[0]

// Process message
processOrder(msg.Data)

// Acknowledge
msg.Ack()
```

**Internal Processing:**

```go
func (c *PullConsumer) Next(ctx context.Context) (*Message, error) {
    // 1. Create pull request
    req := &PullRequest{
        Consumer: c.name,
        Batch:    1,
        Timeout:  30 * time.Second,
        Response: make(chan *Message, 1),
    }

    // 2. Send to pull queue
    select {
    case c.pullQueue <- req:
    case <-ctx.Done():
        return nil, ctx.Err()
    }

    // 3. Wait for response
    select {
    case msg := <-req.Response:
        return msg, nil
    case <-ctx.Done():
        return nil, ctx.Err()
    }
}
```

#### Step 2: Stream Processes Pull Request

```go
func (c *PullConsumer) pullRequestLoop() {
    for req := range c.pullQueue {
        c.processPullRequest(req)
    }
}

func (c *PullConsumer) processPullRequest(req *PullRequest) {
    c.mu.Lock()
    defer c.mu.Unlock()

    // 1. Check flow control (MaxAckPending)
    if c.numAckPending >= c.config.MaxAckPending {
        req.Response <- nil // Signal: no messages (backpressure)
        return
    }

    // 2. Find next message to deliver
    msg := c.findNextMessage()
    if msg == nil {
        // No messages available
        if req.Timeout > 0 {
            // Wait for new messages
            c.addWaiter(req)
        } else {
            req.Response <- nil
        }
        return
    }

    // 3. Prepare for delivery
    c.state.Delivered.Stream = msg.Sequence
    c.state.Delivered.Consumer++

    // 4. Track pending ack
    c.trackPendingAck(msg)

    // 5. Deliver message
    req.Response <- c.wrapMessage(msg)
}
```

#### Step 3: Message Selection Logic

```go
func (c *Consumer) findNextMessage() *StoredMessage {
    // 1. Determine start sequence
    startSeq := c.getNextDeliverSequence()

    // 2. Iterate from start sequence
    for seq := startSeq; seq <= c.stream.state.LastSeq; seq++ {
        // 3. Load message from storage
        msg, err := c.stream.store.LoadMsg(seq)
        if err != nil {
            // Message deleted or not found
            continue
        }

        // 4. Apply filter subject
        if !c.filterMatches(msg.Subject) {
            continue
        }

        // 5. Check if already delivered and pending
        if c.isPending(seq) {
            continue
        }

        // 6. Found next message
        return msg
    }

    return nil // No messages available
}

func (c *Consumer) getNextDeliverSequence() uint64 {
    switch c.config.DeliverPolicy {
    case DeliverAll:
        // Start from beginning of stream
        return c.stream.state.FirstSeq

    case DeliverLast:
        // Start from last message
        return c.stream.state.LastSeq

    case DeliverNew:
        // Start from next new message
        return c.stream.state.LastSeq + 1

    case DeliverByStartSequence:
        // Start from specific sequence
        return c.config.OptStartSeq

    case DeliverByStartTime:
        // Find sequence at specific time
        return c.stream.findSequenceByTime(c.config.OptStartTime)
    }

    // Default: continue from last delivered
    return c.state.Delivered.Stream + 1
}
```

#### Step 4: Acknowledgment Processing

```go
// Client sends ack
msg.Ack()

// Internal processing
func (c *Consumer) processAck(seq uint64) error {
    c.mu.Lock()
    defer c.mu.Unlock()

    // 1. Find pending ack
    pending, exists := c.pending[seq]
    if !exists {
        return ErrAckNotFound
    }

    // 2. Remove from pending
    delete(c.pending, seq)
    c.numAckPending--

    // 3. Update ack floor (sequential acks)
    if seq == c.state.AckFloor.Stream + 1 {
        c.state.AckFloor.Stream = seq
        c.state.AckFloor.Consumer++

        // Advance ack floor for consecutive acks
        c.advanceAckFloor()
    }

    // 4. Notify retention policy
    if c.stream.config.Retention == WorkQueuePolicy {
        // Delete message from stream
        c.stream.deleteMsg(seq)
    } else if c.stream.config.Retention == InterestPolicy {
        // Mark message as acked by this consumer
        c.stream.markAcked(c, seq)
    }

    // 5. Persist consumer state
    c.persistState()

    // 6. Trigger waiting pull requests (if any)
    c.notifyWaiters()

    return nil
}

func (c *Consumer) advanceAckFloor() {
    // Advance ack floor through consecutive acked messages
    nextSeq := c.state.AckFloor.Stream + 1

    for {
        if _, pending := c.pending[nextSeq]; pending {
            break // Still pending
        }

        if c.hasAcked(nextSeq) {
            c.state.AckFloor.Stream = nextSeq
            c.state.AckFloor.Consumer++
            nextSeq++
        } else {
            break
        }
    }
}
```

#### Step 5: Redelivery Logic

```go
func (c *Consumer) redeliveryLoop() {
    ticker := time.NewTicker(c.config.AckWait / 2)
    defer ticker.Stop()

    for range ticker.C {
        c.checkRedeliveries()
    }
}

func (c *Consumer) checkRedeliveries() {
    c.mu.Lock()
    defer c.mu.Unlock()

    now := time.Now()

    for seq, pending := range c.pending {
        // Check if ack timeout exceeded
        if now.Sub(pending.Timestamp) < c.config.AckWait {
            continue // Not yet timed out
        }

        // Increment delivery count
        pending.DeliveryCount++

        // Check max delivery limit
        if c.config.MaxDeliver > 0 && pending.DeliveryCount > c.config.MaxDeliver {
            // Exceeded max delivery attempts
            c.handleMaxDeliverExceeded(seq, pending)
            continue
        }

        // Redeliver message
        c.redeliverMessage(seq, pending)
    }
}

func (c *Consumer) handleMaxDeliverExceeded(seq uint64, pending *PendingAck) {
    // Remove from pending
    delete(c.pending, seq)
    c.numAckPending--

    // Log failure
    c.logDeliveryFailure(seq, pending.DeliveryCount)

    // Optional: send to dead letter queue (if configured)
    if c.config.DeadLetterQueue != "" {
        c.sendToDeadLetter(seq)
    }

    // Update metrics
    c.numFailed++
}

func (c *Consumer) redeliverMessage(seq uint64, pending *PendingAck) {
    // Update timestamp for next timeout check
    pending.Timestamp = time.Now()

    // Load message from storage
    msg, err := c.stream.store.LoadMsg(seq)
    if err != nil {
        // Message deleted - clean up pending
        delete(c.pending, seq)
        c.numAckPending--
        return
    }

    // Deliver based on consumer type
    if c.isPush() {
        c.pushMessage(msg, true) // isRedelivery = true
    } else {
        // For pull consumer, message will be picked up by next pull request
        // Just update the timestamp
    }

    // Update metrics
    c.numRedelivered++
}
```

---

## Stream Lifecycle

### 1. Stream Creation

```go
// API Request: $JS.API.STREAM.CREATE.{stream}
func (js *JetStream) createStream(req *CreateStreamRequest) (*StreamInfo, error) {
    // 1. Validate configuration
    if err := validateStreamConfig(&req.Config); err != nil {
        return nil, err
    }

    // 2. Check name uniqueness
    if js.lookupStream(req.Config.Name) != nil {
        return nil, ErrStreamExists
    }

    // 3. Check account limits
    if err := js.checkAccountLimits(&req.Config); err != nil {
        return nil, err
    }

    // 4. Create stream object
    stream := &Stream{
        name:     req.Config.Name,
        config:   req.Config,
        state:    newStreamState(),
        consumers: make(map[string]*Consumer),
        created:  time.Now(),
    }

    // 5. Initialize storage
    if err := stream.initStorage(); err != nil {
        return nil, err
    }

    // 6. Initialize retention policy
    stream.retentionPolicy = createRetentionPolicy(req.Config.Retention)

    // 7. Initialize duplicate tracker
    if req.Config.DuplicateWindow > 0 {
        stream.duplicateTracker = newDuplicateTracker(req.Config.DuplicateWindow)
    }

    // 8. If clustered, create RAFT group
    if req.Config.Replicas > 1 {
        if err := stream.initCluster(req.Config.Replicas); err != nil {
            stream.cleanup()
            return nil, err
        }
    }

    // 9. Register stream
    js.registerStream(stream)

    // 10. Persist metadata
    if err := js.persistStreamMeta(stream); err != nil {
        stream.cleanup()
        js.unregisterStream(stream.name)
        return nil, err
    }

    // 11. Start background tasks
    stream.start()

    return stream.info(), nil
}
```

### 2. Stream Initialization

```go
func (s *Stream) initStorage() error {
    // 1. Create storage directory
    dir := filepath.Join(s.jetstream.config.StoreDir, "streams", s.name)
    if err := os.MkdirAll(dir, 0750); err != nil {
        return err
    }

    // 2. Initialize storage engine
    switch s.config.Storage {
    case FileStorage:
        s.store = newFileStore(dir, &s.config)
    case MemoryStorage:
        s.store = newMemoryStore(&s.config)
    default:
        return ErrInvalidStorageType
    }

    // 3. Recover existing state (if any)
    if err := s.store.Recover(); err != nil {
        return err
    }

    // 4. Load stream state from storage
    s.state = s.store.State()

    return nil
}

func (s *Stream) start() {
    // 1. Start retention policy enforcer
    go s.retentionLoop()

    // 2. Start storage sync loop (for file storage)
    if s.config.Storage == FileStorage {
        go s.syncLoop()
    }

    // 3. Start cluster heartbeat (if clustered)
    if s.isClustered() {
        go s.clusterHeartbeatLoop()
    }

    // 4. Start metrics collector
    go s.metricsLoop()
}
```

### 3. Stream Deletion

```go
func (js *JetStream) deleteStream(name string) error {
    // 1. Lookup stream
    stream := js.lookupStream(name)
    if stream == nil {
        return ErrStreamNotFound
    }

    // 2. Lock stream
    stream.mu.Lock()
    defer stream.mu.Unlock()

    // 3. Delete all consumers first
    for consumerName := range stream.consumers {
        if err := stream.deleteConsumerLocked(consumerName); err != nil {
            return err
        }
    }

    // 4. Stop background tasks
    stream.stop()

    // 5. If clustered, remove from RAFT group
    if stream.isClustered() {
        stream.leaveCluster()
    }

    // 6. Unregister from JetStream
    js.unregisterStream(name)

    // 7. Delete storage
    if err := stream.store.Delete(); err != nil {
        return err
    }

    // 8. Delete metadata
    js.deleteStreamMeta(name)

    return nil
}
```

---

## Consumer Lifecycle

### 1. Consumer Creation

```go
// API Request: $JS.API.CONSUMER.CREATE.{stream}.{consumer}
func (s *Stream) createConsumer(req *CreateConsumerRequest) (*ConsumerInfo, error) {
    s.mu.Lock()
    defer s.mu.Unlock()

    // 1. Validate configuration
    if err := validateConsumerConfig(&req.Config); err != nil {
        return nil, err
    }

    // 2. Check consumer limit
    if s.config.MaxConsumers > 0 && len(s.consumers) >= s.config.MaxConsumers {
        return nil, ErrMaxConsumers
    }

    // 3. Check name uniqueness
    name := req.Config.Name
    if name == "" {
        name = req.Config.Durable // Fallback to durable name
    }
    if name == "" {
        name = generateConsumerName() // Ephemeral consumer
    }

    if _, exists := s.consumers[name]; exists {
        return nil, ErrConsumerExists
    }

    // 4. Create consumer object
    consumer := &Consumer{
        stream:        s,
        name:          name,
        config:        req.Config,
        state:         newConsumerState(),
        pending:       make(map[uint64]*PendingAck),
        created:       time.Now(),
    }

    // 5. Initialize based on type
    if req.Config.DeliverSubject != "" {
        // Push consumer
        consumer.initPush()
    } else {
        // Pull consumer
        consumer.initPull()
    }

    // 6. Initialize state based on deliver policy
    consumer.initializePosition()

    // 7. Create storage for consumer state
    if err := consumer.initStorage(); err != nil {
        return nil, err
    }

    // 8. Register consumer
    s.consumers[name] = consumer

    // 9. Persist metadata
    if err := s.persistConsumerMeta(consumer); err != nil {
        delete(s.consumers, name)
        consumer.cleanup()
        return nil, err
    }

    // 10. Start consumer
    consumer.start()

    return consumer.info(), nil
}
```

### 2. Consumer Position Initialization

```go
func (c *Consumer) initializePosition() {
    switch c.config.DeliverPolicy {
    case DeliverAll:
        // Start from first message in stream
        c.state.Delivered.Stream = c.stream.state.FirstSeq - 1

    case DeliverLast:
        // Start from last message
        c.state.Delivered.Stream = c.stream.state.LastSeq - 1

    case DeliverNew:
        // Start from next new message
        c.state.Delivered.Stream = c.stream.state.LastSeq

    case DeliverByStartSequence:
        // Start from specific sequence
        c.state.Delivered.Stream = c.config.OptStartSeq - 1

    case DeliverByStartTime:
        // Find sequence at specific time
        seq := c.stream.findSequenceByTime(c.config.OptStartTime)
        c.state.Delivered.Stream = seq - 1
    }

    // Initialize ack floor
    c.state.AckFloor.Stream = c.state.Delivered.Stream
}
```

### 3. Push Consumer Loop

```go
func (c *PushConsumer) deliveryLoop() {
    // Delivery loop untuk push consumer
    for {
        select {
        case <-c.quit:
            return

        case msg := <-c.pushQueue:
            c.deliverMessage(msg)

        case <-time.After(c.config.Heartbeat):
            if c.config.FlowControl {
                c.sendHeartbeat()
            }
        }
    }
}

func (c *PushConsumer) deliverMessage(msg *StoredMessage) {
    // 1. Check flow control
    if c.numAckPending >= c.config.MaxAckPending {
        // Backpressure - requeue message
        c.requeueMessage(msg)
        c.sendFlowControl("slow consumer")
        return
    }

    // 2. Prepare NATS message
    deliverMsg := &nats.Msg{
        Subject: c.config.DeliverSubject,
        Reply:   c.generateReplySubject(msg.Sequence),
        Data:    msg.Data,
        Header:  c.buildHeaders(msg),
    }

    // 3. Publish to deliver subject
    if err := c.nc.PublishMsg(deliverMsg); err != nil {
        c.handleDeliveryError(msg, err)
        return
    }

    // 4. Track pending ack
    c.trackPendingAck(msg)

    // 5. Update delivered state
    c.state.Delivered.Stream = msg.Sequence
    c.state.Delivered.Consumer++

    // 6. Persist state
    c.persistState()
}
```

---

## Clustering dan Replication

### 1. RAFT Group Initialization

```go
func (s *Stream) initCluster(replicas int) error {
    // 1. Create RAFT configuration
    config := &raft.Config{
        ID:              s.name,
        Replicas:        replicas,
        ElectionTimeout: 2 * time.Second,
        HeartbeatTimeout: 1 * time.Second,
        LogStore:        s.store,
        SnapshotStore:   s.snapshotStore,
    }

    // 2. Create RAFT node
    raftNode, err := raft.NewRaft(config)
    if err != nil {
        return err
    }

    s.raft = raftNode

    // 3. Bootstrap cluster (if first node)
    if s.isBootstrap() {
        peers := s.getInitialPeers()
        if err := raftNode.Bootstrap(peers); err != nil {
            return err
        }
    }

    // 4. Start RAFT loop
    go s.raftLoop()

    return nil
}
```

### 2. RAFT Message Replication

```go
func (s *Stream) raftLoop() {
    for {
        select {
        case <-s.quit:
            return

        case entry := <-s.raft.ApplyCh():
            // Apply committed entry to state machine
            s.applyEntry(entry)

        case snapshot := <-s.raft.SnapshotCh():
            // Install snapshot
            s.installSnapshot(snapshot)

        case peer := <-s.raft.PeerCh():
            // Handle peer changes
            s.handlePeerChange(peer)
        }
    }
}

func (s *Stream) applyEntry(entry *raft.Entry) {
    switch entry.Type {
    case EntryMessage:
        // Replicated message from leader
        msg := s.decodeMessage(entry.Data)
        s.applyReplicatedMessage(msg)

    case EntryDeleteMessage:
        // Delete message operation
        seq := decodeSequence(entry.Data)
        s.applyDeleteMessage(seq)

    case EntryPurge:
        // Purge stream operation
        s.applyPurge()

    case EntryConsumerCreate:
        // Consumer creation
        config := decodeConsumerConfig(entry.Data)
        s.applyConsumerCreate(config)

    case EntryConsumerDelete:
        // Consumer deletion
        name := decodeConsumerName(entry.Data)
        s.applyConsumerDelete(name)
    }
}

func (s *Stream) applyReplicatedMessage(msg *StoredMessage) {
    // This runs on follower nodes

    // 1. Store message locally
    if err := s.store.StoreMsg(msg); err != nil {
        s.logger.Error("failed to store replicated message", err)
        return
    }

    // 2. Update stream state
    s.state.Msgs++
    s.state.Bytes += uint64(len(msg.Data))
    s.state.LastSeq = msg.Sequence
    s.state.LastTime = msg.Timestamp

    // 3. Notify local consumers
    s.notifyConsumers(msg)
}
```

### 3. Leader Election

```go
func (r *Raft) runElection() {
    r.mu.Lock()

    // 1. Increment term
    r.currentTerm++

    // 2. Vote for self
    r.votedFor = r.id
    votesReceived := 1

    // 3. Reset election timer
    r.resetElectionTimer()

    // 4. Become candidate
    r.state = Candidate

    r.mu.Unlock()

    // 5. Request votes from peers
    votesCh := make(chan bool, len(r.peers))

    for _, peer := range r.peers {
        go r.requestVote(peer, votesCh)
    }

    // 6. Count votes
    needed := (len(r.peers) + 1) / 2 + 1

    for vote := range votesCh {
        if vote {
            votesReceived++
        }

        if votesReceived >= needed {
            // Won election!
            r.becomeLeader()
            return
        }

        if len(r.peers) - votesReceived + votesReceived < needed {
            // Can't win - not enough votes possible
            return
        }
    }
}

func (r *Raft) becomeLeader() {
    r.mu.Lock()
    defer r.mu.Unlock()

    r.state = Leader
    r.logger.Info("became leader", "term", r.currentTerm)

    // Initialize leader state
    for _, peer := range r.peers {
        r.nextIndex[peer] = r.lastLogIndex() + 1
        r.matchIndex[peer] = 0
    }

    // Start sending heartbeats
    go r.heartbeatLoop()

    // Start replication
    go r.replicationLoop()
}
```

### 4. Log Replication

```go
func (r *Raft) replicationLoop() {
    for r.isLeader() {
        // 1. Send AppendEntries to all peers
        for _, peer := range r.peers {
            go r.replicateToPeer(peer)
        }

        // 2. Wait before next round
        time.Sleep(r.config.ReplicationInterval)
    }
}

func (r *Raft) replicateToPeer(peer string) {
    r.mu.Lock()

    // 1. Get next index for this peer
    nextIdx := r.nextIndex[peer]

    // 2. Get entries to send
    entries := r.log.GetEntries(nextIdx, r.lastLogIndex())

    // 3. Get previous log entry
    prevLogIdx := nextIdx - 1
    prevLogTerm := r.log.GetTerm(prevLogIdx)

    r.mu.Unlock()

    // 4. Send AppendEntries RPC
    req := &AppendEntriesRequest{
        Term:         r.currentTerm,
        LeaderID:     r.id,
        PrevLogIndex: prevLogIdx,
        PrevLogTerm:  prevLogTerm,
        Entries:      entries,
        LeaderCommit: r.commitIndex,
    }

    resp, err := r.sendAppendEntries(peer, req)
    if err != nil {
        return
    }

    r.mu.Lock()
    defer r.mu.Unlock()

    // 5. Handle response
    if resp.Success {
        // Update indices
        r.matchIndex[peer] = prevLogIdx + uint64(len(entries))
        r.nextIndex[peer] = r.matchIndex[peer] + 1

        // Try to commit
        r.tryCommit()
    } else {
        // Decrement nextIndex and retry
        if r.nextIndex[peer] > 1 {
            r.nextIndex[peer]--
        }
    }
}

func (r *Raft) tryCommit() {
    // Find highest index replicated on majority
    for idx := r.lastLogIndex(); idx > r.commitIndex; idx-- {
        // Count replicas
        replicas := 1 // Self

        for _, matchIdx := range r.matchIndex {
            if matchIdx >= idx {
                replicas++
            }
        }

        // Check if majority
        if replicas >= (len(r.peers)+1)/2+1 {
            // Check term matches
            if r.log.GetTerm(idx) == r.currentTerm {
                // Commit!
                r.commitIndex = idx
                r.applyCommitted()
                return
            }
        }
    }
}
```

---

## Storage Layer

### 1. File-Based Storage Structure

```go
type FileStore struct {
    // Configuration
    dir           string
    config        *StorageConfig

    // Block files
    blocks        []*BlockFile
    currentBlock  *BlockFile
    blockMu       sync.RWMutex

    // Index
    index         *MessageIndex
    indexMu       sync.RWMutex

    // State
    state         *StreamState
    stateMu       sync.RWMutex

    // Sync management
    dirty         map[int]*BlockFile
    syncTicker    *time.Ticker

    // Snapshot
    snapshotMu    sync.Mutex
}

type BlockFile struct {
    id      int
    file    *os.File
    size    int64
    maxSize int64
    crc     hash.Hash32
}

type MessageIndex struct {
    // seq -> IndexEntry
    entries map[uint64]IndexEntry

    // Subject index for fast filtering
    subjects map[string][]uint64 // subject -> sequences
}

type IndexEntry struct {
    BlockID   int
    Offset    int64
    Size      uint32
    Timestamp time.Time
    Subject   string
}
```

### 2. Message Encoding/Decoding

```go
// Wire format:
// [ magic(4) | version(1) | flags(1) | sequence(8) | timestamp(8) |
//   subject_len(2) | subject | header_len(4) | headers | data_len(4) | data | crc(4) ]

func (fs *FileStore) encodeMessage(msg *StoredMessage) []byte {
    buf := new(bytes.Buffer)

    // Magic number
    binary.Write(buf, binary.LittleEndian, uint32(0x4A534D47)) // "JSMG"

    // Version
    buf.WriteByte(1)

    // Flags
    flags := uint8(0)
    if len(msg.Headers) > 0 {
        flags |= 0x01
    }
    buf.WriteByte(flags)

    // Sequence
    binary.Write(buf, binary.LittleEndian, msg.Sequence)

    // Timestamp
    binary.Write(buf, binary.LittleEndian, msg.Timestamp.UnixNano())

    // Subject
    binary.Write(buf, binary.LittleEndian, uint16(len(msg.Subject)))
    buf.WriteString(msg.Subject)

    // Headers (if present)
    if len(msg.Headers) > 0 {
        headerData := encodeHeaders(msg.Headers)
        binary.Write(buf, binary.LittleEndian, uint32(len(headerData)))
        buf.Write(headerData)
    } else {
        binary.Write(buf, binary.LittleEndian, uint32(0))
    }

    // Data
    binary.Write(buf, binary.LittleEndian, uint32(len(msg.Data)))
    buf.Write(msg.Data)

    // CRC32
    data := buf.Bytes()
    crc := crc32.ChecksumIEEE(data)
    binary.Write(buf, binary.LittleEndian, crc)

    return buf.Bytes()
}

func (fs *FileStore) decodeMessage(data []byte) (*StoredMessage, error) {
    buf := bytes.NewReader(data)

    // Verify magic
    var magic uint32
    binary.Read(buf, binary.LittleEndian, &magic)
    if magic != 0x4A534D47 {
        return nil, ErrInvalidMagic
    }

    // Read version
    version, _ := buf.ReadByte()
    if version != 1 {
        return nil, ErrUnsupportedVersion
    }

    // Read flags
    flags, _ := buf.ReadByte()
    hasHeaders := (flags & 0x01) != 0

    // Read sequence
    var seq uint64
    binary.Read(buf, binary.LittleEndian, &seq)

    // Read timestamp
    var ts int64
    binary.Read(buf, binary.LittleEndian, &ts)
    timestamp := time.Unix(0, ts)

    // Read subject
    var subjectLen uint16
    binary.Read(buf, binary.LittleEndian, &subjectLen)
    subjectBytes := make([]byte, subjectLen)
    buf.Read(subjectBytes)
    subject := string(subjectBytes)

    // Read headers
    var headers map[string][]string
    if hasHeaders {
        var headerLen uint32
        binary.Read(buf, binary.LittleEndian, &headerLen)
        headerData := make([]byte, headerLen)
        buf.Read(headerData)
        headers = decodeHeaders(headerData)
    }

    // Read data
    var dataLen uint32
    binary.Read(buf, binary.LittleEndian, &dataLen)
    msgData := make([]byte, dataLen)
    buf.Read(msgData)

    // Verify CRC
    var crc uint32
    binary.Read(buf, binary.LittleEndian, &crc)
    calculatedCRC := crc32.ChecksumIEEE(data[:len(data)-4])
    if crc != calculatedCRC {
        return nil, ErrCRCMismatch
    }

    return &StoredMessage{
        Sequence:  seq,
        Subject:   subject,
        Timestamp: timestamp,
        Headers:   headers,
        Data:      msgData,
    }, nil
}
```

### 3. Block Rotation

```go
func (fs *FileStore) rotateBlock() *BlockFile {
    fs.blockMu.Lock()
    defer fs.blockMu.Unlock()

    // 1. Close current block
    if fs.currentBlock != nil {
        fs.currentBlock.Sync()
        fs.currentBlock.file.Close()
    }

    // 2. Create new block
    blockID := len(fs.blocks) + 1
    filename := filepath.Join(fs.dir, "msgs", fmt.Sprintf("%d.blk", blockID))

    file, err := os.OpenFile(filename, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0640)
    if err != nil {
        panic(err) // Critical error
    }

    block := &BlockFile{
        id:      blockID,
        file:    file,
        size:    0,
        maxSize: fs.config.MaxBlockSize,
        crc:     crc32.NewIEEE(),
    }

    fs.blocks = append(fs.blocks, block)
    fs.currentBlock = block

    // 3. Create index file
    fs.createBlockIndex(blockID)

    return block
}
```

### 4. Snapshot Creation

```go
func (fs *FileStore) CreateSnapshot() error {
    fs.snapshotMu.Lock()
    defer fs.snapshotMu.Unlock()

    // 1. Create snapshot directory
    snapshotID := time.Now().UnixNano()
    snapshotDir := filepath.Join(fs.dir, "snapshots", fmt.Sprintf("%d", snapshotID))
    os.MkdirAll(snapshotDir, 0750)

    // 2. Copy current state
    state := fs.state.Clone()

    // 3. Write state file
    stateFile := filepath.Join(snapshotDir, "state.json")
    stateData, _ := json.Marshal(state)
    ioutil.WriteFile(stateFile, stateData, 0640)

    // 4. Copy block files (hard links untuk efficiency)
    for _, block := range fs.blocks {
        src := filepath.Join(fs.dir, "msgs", fmt.Sprintf("%d.blk", block.id))
        dst := filepath.Join(snapshotDir, "msgs", fmt.Sprintf("%d.blk", block.id))
        os.Link(src, dst)
    }

    // 5. Copy index
    indexSrc := filepath.Join(fs.dir, "index.db")
    indexDst := filepath.Join(snapshotDir, "index.db")
    copyFile(indexSrc, indexDst)

    // 6. Write snapshot metadata
    meta := &SnapshotMeta{
        ID:          snapshotID,
        Created:     time.Now(),
        State:       state,
        BlockCount:  len(fs.blocks),
    }
    metaData, _ := json.Marshal(meta)
    metaFile := filepath.Join(snapshotDir, "meta.json")
    ioutil.WriteFile(metaFile, metaData, 0640)

    // 7. Cleanup old snapshots (keep last N)
    fs.cleanupOldSnapshots(5)

    return nil
}
```

---

## API Request Processing

### 1. API Subject Pattern

JetStream API menggunakan subject-based routing:

```
$JS.API.STREAM.CREATE.{stream}          - Create stream
$JS.API.STREAM.UPDATE.{stream}          - Update stream
$JS.API.STREAM.DELETE.{stream}          - Delete stream
$JS.API.STREAM.INFO.{stream}            - Get stream info
$JS.API.STREAM.LIST                     - List streams
$JS.API.STREAM.PURGE.{stream}           - Purge stream
$JS.API.STREAM.MSG.DELETE.{stream}      - Delete message

$JS.API.CONSUMER.CREATE.{stream}.{consumer}   - Create consumer
$JS.API.CONSUMER.DELETE.{stream}.{consumer}   - Delete consumer
$JS.API.CONSUMER.INFO.{stream}.{consumer}     - Get consumer info
$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer} - Get next message (pull)
```

### 2. API Request Handler

```go
func (js *JetStream) setupAPIHandlers() {
    // Stream APIs
    js.nc.Subscribe("$JS.API.STREAM.CREATE.*", js.handleStreamCreate)
    js.nc.Subscribe("$JS.API.STREAM.UPDATE.*", js.handleStreamUpdate)
    js.nc.Subscribe("$JS.API.STREAM.DELETE.*", js.handleStreamDelete)
    js.nc.Subscribe("$JS.API.STREAM.INFO.*", js.handleStreamInfo)
    js.nc.Subscribe("$JS.API.STREAM.LIST", js.handleStreamList)

    // Consumer APIs
    js.nc.Subscribe("$JS.API.CONSUMER.CREATE.*.*", js.handleConsumerCreate)
    js.nc.Subscribe("$JS.API.CONSUMER.DELETE.*.*", js.handleConsumerDelete)
    js.nc.Subscribe("$JS.API.CONSUMER.INFO.*.*", js.handleConsumerInfo)
    js.nc.Subscribe("$JS.API.CONSUMER.MSG.NEXT.*.*", js.handleConsumerNext)
}

func (js *JetStream) handleStreamCreate(msg *nats.Msg) {
    // 1. Parse request
    var req CreateStreamRequest
    if err := json.Unmarshal(msg.Data, &req); err != nil {
        js.sendError(msg.Reply, err)
        return
    }

    // 2. Extract stream name from subject
    tokens := strings.Split(msg.Subject, ".")
    streamName := tokens[len(tokens)-1]
    req.Config.Name = streamName

    // 3. Process request
    info, err := js.createStream(&req)
    if err != nil {
        js.sendError(msg.Reply, err)
        return
    }

    // 4. Send response
    resp := &StreamCreateResponse{
        Type:   "io.nats.jetstream.api.v1.stream_create_response",
        Stream: info,
    }
    respData, _ := json.Marshal(resp)
    js.nc.Publish(msg.Reply, respData)
}
```

---

## Internal Data Structures

### 1. Stream State

```go
type StreamState struct {
    Msgs      uint64    `json:"messages"`      // Total messages
    Bytes     uint64    `json:"bytes"`         // Total bytes
    FirstSeq  uint64    `json:"first_seq"`     // First sequence
    LastSeq   uint64    `json:"last_seq"`      // Last sequence
    FirstTime time.Time `json:"first_ts"`      // First message time
    LastTime  time.Time `json:"last_ts"`       // Last message time
    Consumers int       `json:"consumer_count"`// Consumer count
    Deleted   []uint64  `json:"deleted,omitempty"` // Deleted sequences
}
```

### 2. Consumer State

```go
type ConsumerState struct {
    Delivered      SequenceInfo `json:"delivered"`
    AckFloor       SequenceInfo `json:"ack_floor"`
    NumAckPending  int          `json:"num_ack_pending"`
    NumRedelivered int          `json:"num_redelivered"`
    NumWaiting     int          `json:"num_waiting"`
    NumPending     uint64       `json:"num_pending"`
}

type SequenceInfo struct {
    Consumer uint64    `json:"consumer_seq"` // Consumer sequence
    Stream   uint64    `json:"stream_seq"`   // Stream sequence
    Last     time.Time `json:"last_active,omitempty"`
}
```

### 3. Pending Acknowledgments

```go
type PendingAck struct {
    Sequence      uint64
    DeliveryCount int
    Timestamp     time.Time
    Consumer      *Consumer
}

// Efficient tracking menggunakan map + heap untuk timeout checking
type AckTracker struct {
    pending map[uint64]*PendingAck  // Fast lookup by sequence
    heap    *TimeoutHeap             // Ordered by timeout
}

type TimeoutHeap []*PendingAck

func (h TimeoutHeap) Len() int { return len(h) }
func (h TimeoutHeap) Less(i, j int) bool {
    return h[i].Timestamp.Before(h[j].Timestamp)
}
func (h TimeoutHeap) Swap(i, j int) {
    h[i], h[j] = h[j], h[i]
}
```

---

## Kesimpulan

Cara kerja code NATS JetStream melibatkan:

1. **Message Publishing:**
   - Subject routing → Stream matching → Validation → Deduplication → Storage → Replication → Consumer notification

2. **Message Consumption:**
   - Pull/Push request → Message selection dengan filtering → Delivery → Ack tracking → Redelivery management

3. **Clustering:**
   - RAFT consensus → Leader election → Log replication → Quorum commits → State machine application

4. **Storage:**
   - Append-only log files → Block rotation → Index maintenance → Periodic sync → Snapshot creation

5. **API Processing:**
   - Subject-based routing → Request validation → Operation execution → Response delivery

Semua komponen bekerja secara asynchronous dan concurrent dengan careful locking strategy untuk ensure data consistency dan high performance.
