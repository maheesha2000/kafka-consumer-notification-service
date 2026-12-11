# kafka-consumer-notification-service

A Kafka **consumer** in the Kafka Orders Lab. It reads the same `orders` topic as inventory-service,
but in its own consumer group `notification-service`, and sends a (fake) email for CREATED, SHIPPED
and CANCELLED orders. It shows **publish/subscribe** and **non-blocking retries with retry topics**.

Shared Kafka setup, labs and AWS guide live in
[kafka-producer-order-service](https://github.com/maheesha2000/kafka-producer-order-service)
(`infra/` and `docs/`).

## Contents

- [System architecture](#system-architecture)
- [How this service works](#how-this-service-works)
- [Retry topics](#retry-topics)
- [Kafka concepts shown here](#kafka-concepts-shown-here)
- [REST API](#rest-api)
- [Configuration](#configuration)
- [Project structure](#project-structure)
- [Getting started](#getting-started)
- [Testing](#testing)
- [CI/CD and deployment](#cicd-and-deployment)
- [Troubleshooting](#troubleshooting)

## System architecture

The Kafka Orders Lab is a small online-shop backend split into three independently built and
deployed Spring Boot services that talk **only through Kafka**.

| Repository | Role | Port | Consumer group |
|---|---|---|---|
| [kafka-producer-order-service](https://github.com/maheesha2000/kafka-producer-order-service) | **Producer**: REST API, publishes order events. Also holds the shared Kafka setup (`infra/`) and the labs (`docs/`) | 8081 | n/a |
| [kafka-consumer-inventory-service](https://github.com/maheesha2000/kafka-consumer-inventory-service) | **Consumer**: reserves and releases stock | 8082 (8090 in Docker) | `inventory-service` |
| [kafka-consumer-notification-service](https://github.com/maheesha2000/kafka-consumer-notification-service) | **Consumer**: sends customer emails | 8083 | `notification-service` |

```mermaid
flowchart LR
    client(["Client / curl"]) -->|"POST /orders"| OS["order-service<br/>(producer)"]
    OS -->|"key = orderId<br/>acks=all, idempotent"| T[("orders<br/>3 partitions")]

    T -->|"group: inventory-service"| IS["inventory-service<br/>(consumer)"]
    T -->|"group: notification-service"| NS["notification-service<br/>(consumer)"]

    IS -.->|"after 3 blocking retries<br/>or invalid data"| DLT[("orders-dlt")]
    DLT -.-> IS

    NS -.->|"failure"| R1[("orders-notification-retry-2000")]
    R1 -.-> NS
    NS -.-> R2[("...-retry-4000 / -8000")]
    R2 -.-> NS
    NS -.->|"all retries failed"| NDLT[("orders-notification-dlt")]

    UI["Kafka UI :8080"] --- T
```

### Event flow for one order

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant O as order-service
    participant K as Kafka topic "orders"
    participant I as inventory-service
    participant N as notification-service

    C->>O: POST /orders {customerId, sku, quantity, amount}
    O->>K: send(key=orderId, OrderEvent CREATED)
    K-->>O: ack (partition, offset) after all in-sync replicas wrote it
    O-->>C: 201 {orderId, partition, offset}
    par each group gets its own copy
        K->>I: poll() → CREATED
        I->>I: skip if eventId already processed, else reserve stock
        I->>K: commit offset (manual, after success)
    and
        K->>N: poll() → CREATED
        N->>N: send email
        N->>K: commit offset (after the batch)
    end
    C->>O: POST /orders/{orderId}/events/SHIPPED
    O->>K: send(key=orderId, SHIPPED) → same partition, so it stays after CREATED
```

### The event contract

Every message on `orders` is a JSON `OrderEvent`, keyed by `orderId`. No Java type headers are sent,
so the three repositories only depend on the JSON field names. Each repository keeps **its own copy**
of the class in `src/main/java/.../event/` (there is no shared library), so each builds and deploys alone.

```jsonc
{
  "eventId":    "6f1c...",          // unique per event: used for duplicate detection
  "orderId":    "ORD-1a2b3c4d",     // also the Kafka key
  "type":       "CREATED",          // CREATED | PAID | SHIPPED | CANCELLED
  "customerId": "alice",
  "sku":        "SKU-1",
  "quantity":   2,
  "amount":     49.90,
  "occurredAt": "2026-12-11T04:00:00Z"
}
```

### Topics

| Topic | Partitions | Created by | Purpose |
|---|---|---|---|
| `orders` | 3 | every service (`KafkaTopicsConfig`) | main event stream |
| `orders-dlt` | 3 | every service | records inventory-service could not process |
| `orders-notification-retry-2000/-4000/-8000` | 3 | notification-service (`@RetryableTopic`) | delayed retries |
| `orders-notification-dlt` | 3 | notification-service | emails that failed every retry |

The broker runs with `auto.create.topics.enable=false`, so topics only exist when a service declares them.

### Deployment architecture (AWS)

```mermaid
flowchart LR
    subgraph GH["GitHub"]
        R1["kafka-producer-order-service"]
        R2["kafka-consumer-inventory-service"]
        R3["kafka-consumer-notification-service"]
    end
    subgraph J["Jenkins"]
        J0["kafka-infra<br/>(infra/Jenkinsfile)"]
        J1["order-service job"]
        J2["inventory-service job"]
        J3["notification-service job"]
    end
    ECR[("Amazon ECR<br/>kafka-orders-lab/*")]
    subgraph EC2["EC2 t3.medium · docker compose"]
        KF["kafka (KRaft)"]
        KU["kafka-ui :8080"]
        S1["order-service :8081"]
        S2["inventory-service :8090"]
        S3["notification-service :8083"]
    end
    R1 --> J0 & J1
    R2 --> J2
    R3 --> J3
    J1 & J2 & J3 -->|"mvn verify, docker build, push"| ECR
    J0 -->|"ssh: copy compose, start Kafka"| KF
    J1 & J2 & J3 -->|"ssh: pull + restart one service"| EC2
    ECR -->|"pull (instance role)"| EC2
```

### Tech stack

| | |
|---|---|
| Language / build | Java 21, Maven |
| Framework | Spring Boot 4.2.0, Spring Kafka 4.2.0, Jackson 3 |
| Broker | Apache Kafka 4.4.0 in KRaft mode (no ZooKeeper), Kafka UI (kafbat) |
| Tests | JUnit 5, `@EmbeddedKafka`, Awaitility |
| Packaging | multi-stage Docker image on `eclipse-temurin:21-jre`, non-root user |
| CI/CD | Jenkins declarative pipelines → Amazon ECR → EC2 with docker compose |

## How this service works

```mermaid
flowchart LR
    K[("orders")] -->|"group notification-service"| L["NotificationListener<br/>@RetryableTopic + @KafkaListener"]
    L -->|"CREATED / SHIPPED / CANCELLED"| G["EmailGateway<br/>(fake email provider)"]
    L -->|"PAID"| IGN["ignored"]
    G -->|"ok"| OK["email recorded<br/>offset committed with the batch"]
    G -->|"EmailGatewayException"| R["forward record to the next retry topic"]
```

1. Because it uses a **different group id** from inventory-service, Kafka delivers every event to both
   services independently (publish/subscribe). Each group has its own offsets and lag.
2. Offsets are committed by the container after each poll's batch is handled (Spring's default
   `BATCH` ack mode), unlike inventory-service, which commits each record by hand.
3. A failing email does **not** block the partition: the record is published to a retry topic and the
   main consumer moves on to the next record.

## Retry topics

```mermaid
sequenceDiagram
    participant M as orders
    participant L as NotificationListener
    participant R2 as orders-notification-retry-2000
    participant R4 as orders-notification-retry-4000
    participant R8 as orders-notification-retry-8000
    participant D as orders-notification-dlt

    M->>L: attempt 1 fails
    L->>R2: forward (due in 2 s)
    R2->>L: attempt 2 fails
    L->>R4: forward (due in 4 s)
    R4->>L: attempt 3 fails
    L->>R8: forward (due in 8 s)
    R8->>L: attempt 4 fails
    L->>D: forward to DLT
    D->>L: @DltHandler logs "NOTIFICATION GAVE UP"
```

Configured with one annotation:

```java
@RetryableTopic(
    attempts = "4",                                      // 1 try + 3 retries
    backOff = @BackOff(delay = 2000, multiplier = 2.0),  // 2 s, 4 s, 8 s
    retryTopicSuffix = "-notification-retry",
    dltTopicSuffix = "-notification-dlt",
    topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_DELAY_VALUE)
```

| Customer id | Outcome |
|---|---|
| anything normal | email sent on the first attempt |
| starts with `flaky` | fails twice, sent from `orders-notification-retry-4000` |
| starts with `bounce` | fails 4 times, ends in `orders-notification-dlt` |

**The trade-off.** Non-blocking retries keep throughput high, but a retried message is processed
**after** later messages of the same order. A "shipped" email can go out before the "order placed" one.
Fine for notifications; not fine for stock, which is why inventory-service uses blocking retries.

| | Blocking (inventory-service) | Non-blocking (this service) |
|---|---|---|
| Mechanism | `DefaultErrorHandler` retries in place | record moved to delayed retry topics |
| Partition while retrying | waits | keeps flowing |
| Per-key ordering | kept | lost |
| Extra topics | `orders-dlt` | 3 retry topics + DLT |
| Good for | state changes (stock, payments) | side effects (email, analytics) |

## Kafka concepts shown here

| Concept | Lab ([EXERCISES.md](https://github.com/maheesha2000/kafka-producer-order-service/blob/main/docs/EXERCISES.md)) |
|---|---|
| Publish/subscribe with two consumer groups | 4 |
| Consumer lag per group | 6 |
| Poison pills go straight to the DLT | 10 |
| Non-blocking retries and lost ordering | 11 |

## REST API

| Method | Path | Returns |
|---|---|---|
| `GET` | `/notifications` | `{sent: ["To alice: your order ORD-… is CREATED", …], deadLetters: ["order=… customer=… error=…"]}` |
| `GET` | `/actuator/health` | `{"status":"UP"}` |

## Configuration

`src/main/resources/application.yml`

| Property | Value | Why |
|---|---|---|
| `spring.kafka.consumer.group-id` | `notification-service` | its own group: gets every event |
| `auto-offset-reset` | `earliest` | new group starts from the beginning |
| `enable-auto-commit` | `false` | the Spring container commits after each batch |
| value deserializer | `ErrorHandlingDeserializer` → `JacksonJsonDeserializer`, default type `OrderEvent` | poison-pill safe JSON |
| producer | `JacksonJsonSerializer` | forwards records to retry topics and the DLT |
| `app.topics.partitions` / `replicas` | `3` / `1` | also used for the retry topics |

| Environment variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` |

## Project structure

```
src/main/java/com/learn/kafka/notification/
├── NotificationServiceApplication.java
├── NotificationListener.java        @RetryableTopic + @KafkaListener + @DltHandler
├── EmailGateway.java                fake provider with flaky / bounce simulation
├── EmailGatewayException.java
├── NotificationController.java      /notifications
├── config/KafkaTopicsConfig.java    declares orders + orders-dlt
└── event/                           OrderEvent, OrderEventType, Topics (this repo's copy)
src/test/java/.../NotificationRetryTest.java
Dockerfile, Jenkinsfile, pom.xml
```

## Getting started

**Prerequisites:** Docker with Compose v2; Java 21 and Maven 3.9 to run outside Docker.
Clone this repo **next to** `kafka-producer-order-service`, which has the shared Kafka setup.

```bash
git clone https://github.com/maheesha2000/kafka-producer-order-service.git
git clone https://github.com/maheesha2000/kafka-consumer-notification-service.git
cd kafka-producer-order-service/infra && docker compose up -d kafka kafka-ui
cd ../../kafka-consumer-notification-service && mvn spring-boot:run     # port 8083
```

Try it (with order-service running):

```bash
curl -s -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"bounce-bob","sku":"SKU-1","quantity":1,"amount":10}'
sleep 20; curl -s localhost:8083/notifications
```

## Testing

```bash
mvn verify
```

`NotificationRetryTest` (embedded Kafka) sends a `flaky-…` and a `bounce-…` order and asserts that the
first email is eventually sent through the retry topics and the second ends in the DLT (about 20 s).

## CI/CD and deployment

`Jenkinsfile`: `mvn verify` → `docker build` → push to ECR `kafka-orders-lab/notification-service:<build>-<commit>`
→ set `NOTIFICATION_SERVICE_TAG` in `.env` on EC2 → `docker compose up -d notification-service` → health check on port 8083.

Run the `kafka-infra` job (`infra/Jenkinsfile` in kafka-producer-order-service) once before this one.
Parameters: `AWS_REGION`, `AWS_ACCOUNT_ID`, `EC2_HOST`, `DEPLOY`. Credentials: `aws-jenkins`, `ec2-ssh-key`.
See [AWS-DEPLOYMENT.md](https://github.com/maheesha2000/kafka-producer-order-service/blob/main/docs/AWS-DEPLOYMENT.md).

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Emails arrive out of order | expected with retry topics (see the trade-off above) |
| Retry topics missing | they are created when the service starts (`autoCreateTopics`) |
| Every message goes to the DLT with a deserialization error | producer sent a different JSON shape; compare `OrderEvent` in both repos |
