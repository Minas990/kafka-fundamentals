# Kafka — Complete Guide

---

## 1. Why Kafka?

Let's say you have **Service X** that needs to talk to Services Y, Z, and W — without Kafka, you'd use direct service-to-service communication. Looks simple, but it's not.

### Problem 1 — Tight Coupling

Every service needs to know about every other service. If any service goes down, the entire request fails. And if you add a new service tomorrow, you have to modify Service X.

```javascript
async function somefunctionInServiceX() {
    await somefunctionInServiceY(); // what if it goes down?
    await somefunctionInServiceZ(); // what if it times out?
    await somefunctionInServiceW(); // what if it's slow?
    await somefunctionInOtherService(); // do I even care if this fails?
}
```

### Problem 2 — Traffic Spikes

Your app becomes popular. Service X now receives 10,000 req/min, but calls to Service Y are slow — so the response time for every request increases because of it.

### Problem 3 — Durability

How do you ensure no data is lost if a service crashes mid-request?

### With Kafka

Service X fires an event to a topic and moves on. Other services subscribe to that topic and consume at their own pace. No tight coupling and no blocking. Kafka persists messages on disk, which enables replay and durability when configured correctly.

>  You don't *need* Kafka in the sense that your system won't crash without it. You use Kafka when your system outgrows simple request/response or direct service-to-service calls.

| Use REST/gRPC when | Use Kafka when |
|---|---|
| The user is waiting for a response | Services need to be independent |
| Simple request/response pattern | High message volume, many services |
| Low traffic, few services | Need event replay / audit logs |
| | Traffic spikes / async processing |

---

## 2. Core Concepts

### Pub/Sub vs Competing Consumers

**Pub/Sub:** One producer publishes a message and **every subscriber gets a copy**.

- Service X publishes to topic `T1`
- Services Y and Z both subscribe => **both** receive the message independently

**Competing Consumers:** Multiple consumers share the work — each message is processed by **only one** consumer in the group.

- Service X produces a message
- Services Y and Z are in the same consumer group => **only one of them** gets the message

> Kafka supports **both models** simultaneously using **consumer groups** — covered in section 3.

---

### Push vs Pull (Polling)

**Push:**
Once a message is produced, the broker immediately delivers it to the consumer. RabbitMQ uses this approach.

**Pull (Polling):**
Instead of the broker pushing messages, consumers ask the broker "do you have new messages for me?" There are two approaches:

- **Short Polling:** Every X seconds, send a request asking for new messages.
  - Generates a lot of unnecessary requests when there's nothing to consume.

- **Long Polling:** Send a request and *wait* until the broker replies with a message or the request times out.
  - Kafka uses this approach — near real-time delivery with zero wasted requests.

---

### Why Push Doesn't Scale

**1. The broker has to track every consumer's state**

The broker must know:
- How fast is each consumer processing?
- Is Consumer A ready for more messages?
- Did Consumer B crash mid-batch?

With thousands of consumers, this becomes a nightmare.

**2. Backpressure Hell**

If a consumer is slow, the broker has two bad options:
- Push anyway => consumer buffer overflows, messages dropped 
- Slow down => now ALL consumers are throttled because of one slow one 

With pull, the slow consumer simply stops asking — completely self-regulating, with zero impact on other consumers.

**3. Network Pressure**

Push means the broker decides when to send, which can suddenly flood the network with no consumer-side control.

---

## 3. Kafka Architecture

### Brokers

A **broker** is just a Kafka server. It receives messages from producers, stores them on disk, and serves them to consumers. Kafka is designed to run as a **cluster of multiple brokers** — this gives you fault tolerance and horizontal scalability.

```
Kafka Cluster
├── Broker 1  (kafka1:9092)
├── Broker 2  (kafka2:9092)
└── Broker 3  (kafka3:9092)
```

If one broker goes down, the others keep the system running. Your producer and consumer just need to know about at least one broker (called a **bootstrap server**) to discover the rest.

---

### Topics

A **topic** is a named category where messages are stored — think of it like a table in a database, or a channel in a chat app.

```
producers => [ orders topic ]        => consumers
producers => [ payments topic ]      => consumers
producers => [ notifications topic ] => consumers
```

Unlike a traditional queue, messages in a Kafka topic are **not deleted after consumption** — they are retained for a configurable period (often 7 days by default, but configurable).

This means:
- Multiple independent consumers can read the same topic 
- A crashed consumer can replay messages it missed 

---

### Partitions

A topic is split into **partitions**

```
"orders" topic with 4 partitions:

├── Partition 0: [msg1, msg5, msg9  ...]
├── Partition 1: [msg2, msg6, msg10 ...]
├── Partition 2: [msg3, msg7, msg11 ...]
└── Partition 3: [msg4, msg8, msg12 ...]
```

**How a message lands in a partition:**

| Scenario | Behaviour |
|---|---|
| Message **has a key** (e.g. `userId`) | `partition = hash(key) % numPartitions` — same key always => same partition (ordering preserved ) |
| Message has **no key** | Distributed round-robin across partitions |

**Why partitions matter:**
- Each partition can live on a **different broker** => horizontal scalability
- Each partition can be consumed by a **different consumer** => parallel processing
- Within a partition, message order is **strictly guaranteed**
- Kafka makes **no ordering guarantee** across partitions

> Choose your partition count carefully upfront. You can increase it later, but it breaks the key=>partition mapping for existing messages. You can **never** decrease it.

---

### Consumer Groups

A **consumer group** is a set of consumers that cooperate to consume a topic.

**The rule:** Each partition is assigned to exactly **one consumer** within a group — never two.

**Example — 4 partitions, 2 consumers:**

```
Partition 0 => Consumer A
Partition 1 => Consumer A
Partition 2 => Consumer B
Partition 3 => Consumer B
```

**Scale up to 4 consumers (perfect parallelism):**

```
Partition 0 => Consumer A
Partition 1 => Consumer B
Partition 2 => Consumer C
Partition 3 => Consumer D  
```

**Add a 5th consumer:**

```
Partition 0 => Consumer A
Partition 1 => Consumer B
Partition 2 => Consumer C
Partition 3 => Consumer D
Consumer E  => idle 
```

> Your partition count is your **max parallelism ceiling** — you can never have more active consumers than partitions.

---

**How Kafka achieves both Pub/Sub AND Competing Consumers:**

```
"orders" topic
├── Consumer Group "inventory-service"  => gets ALL messages  
├── Consumer Group "payment-service"    => gets ALL messages  
└── Consumer Group "analytics-service" => gets ALL messages  

Within each group => competing consumers share the load (only one gets each message)
Across groups    => every group gets every message (pub/sub)
```

Each consumer group maintains its own **offset** — a pointer tracking which message it last consumed. Completely independent across groups.

To make this concrete, let's say you have 1 broker, 2 partitions, and 2 consumer groups:
CG1 => has 2 consumers: CG1[0], CG1[1]
CG2 => has 1 consumer:  CG2[0]

```
Partition 0:  CG1[0] can read from it  |  CG2[0] can read from it
Partition 1:  CG1[1] can read from it  |  CG2[0] can read from it
```

Each consumer tracks its own offset — think of it as a bookmark saying ->I have read up to here:

```
Partition 0 messages: [msg1, msg2, msg3, msg4, msg5 ...]
                                    ↑               ↑
                              CG1[0] offset    CG2[0] offset
                              (read up to 3)   (read up to 5)
```

CG1 and CG2 are completely independent — one being slow or crashing has zero effect on the other.

---

### The Leader-Follower Design

Each partition has one **leader** and one or more **followers** (replicas) spread across different brokers.

```
Partition 0:
├── Leader   => Broker 1  (handles all reads and writes)
├── Follower => Broker 2  (silently replicates)
└── Follower => Broker 3  (silently replicates)
```

All reads and writes go to the **leader only**. Followers exist for fault tolerance by replicating the leader's log.

**What happens if the leader dies?**

Kafka automatically detects the failure and elects one of the in-sync followers as the new leader — typically within seconds, with no data loss.

```
Broker 1 crashes 

Before: Leader = Broker 1  |  Followers = Broker 2, Broker 3
After:  Leader = Broker 2  |  Follower  = Broker 3  

```
Leader-Follower works at the partition level, not the broker level. This means a single broker can be a leader for some partitions and a follower for others simultaneously:

```
2 brokers, 3 partitions:

        P0        P1        P2
B1:  Leader    Follower   Leader
B2:  Follower  Leader     Follower
```

This is the genius of the design — there is no single point of failure. Even if B1 goes down, B2 already has up-to-date copies of P0 and P2 and immediately takes over as their leader. The load stays distributed, so no single broker becomes a bottleneck.

---

## 4. Run This Example

### Start the Kafka cluster

```bash
docker compose up -d
```

### Create and inspect the topic

```bash
docker exec -it kafka1 /usr/bin/kafka-topics --create --topic orders --bootstrap-server localhost:9092 --partitions 4 --replication-factor 2

docker exec -it kafka1 /usr/bin/kafka-topics --list --bootstrap-server localhost:9092

docker exec -it kafka1 /usr/bin/kafka-topics --describe --topic orders --bootstrap-server localhost:9092
```

### Run the consumer and producer

Open two terminals:

```bash
# Terminal 1
cd consumer
npm install
node index.js
```

```bash
# Terminal 2
cd producer
npm install
node index.js
```

Then send a POST request to `http://localhost:3000/order`.

**Things to observe:**

Logs are written to consumer.log — check it after each POST request to see messages being consumed
Spin up multiple consumer instances and watch the logs — you'll see Kafka rebalancing partitions in real time as consumers join and leave the group

---

**Note:** This example uses the older ZooKeeper-based Kafka setup.

---


***Learning Resources***

- Udemy: Fundamentals of Backend Communications and Protocols (Backend Communication Design Patterns section)
  https://www.udemy.com/course/fundamentals-of-backend-communications-and-protocols/
- Book: Designing Data-Intensive Applications (2nd edition)
