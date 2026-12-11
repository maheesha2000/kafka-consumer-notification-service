# notification-service

A **consumer** (group `notification-service`) that sends a (fake) email for new, shipped and cancelled orders.

Part of the **Kafka Orders Lab**, a hands-on project for learning Apache Kafka producers and
consumers with Spring Boot 4.2 and Kafka 4.4. The shared Kafka setup, the 14 hands-on labs and the
AWS deployment guide live in the [kafka-producer-order-service](https://github.com/maheesha2000/kafka-producer-order-service) repository (`infra/` and `docs/`).

| Repository | Role |
|---|---|
| [kafka-producer-order-service](https://github.com/maheesha2000/kafka-producer-order-service) | Producer: REST API that publishes order events. Also holds the shared Kafka setup (`infra/`), AWS scripts and the labs (`docs/`) |
| [kafka-consumer-inventory-service](https://github.com/maheesha2000/kafka-consumer-inventory-service) | Consumer: reserves stock (manual commit, blocking retries, DLT) |
| [kafka-consumer-notification-service](https://github.com/maheesha2000/kafka-consumer-notification-service) | Consumer: sends emails (non-blocking retry topics) |

## What this service teaches

- **Publish/subscribe**: a second consumer group on the same topic gets its own copy of every event.
- **Non-blocking retries** with `@RetryableTopic`: failed records move to `orders-notification-retry-2000`, `-4000`, `-8000` and finally `orders-notification-dlt`, while the main partition keeps flowing.
- **The trade-off**: retried messages can arrive after later events of the same order, so per-key ordering is lost.

Failure switches: `customerId` starting with `flaky` (fails twice, then succeeds) or `bounce` (always fails).

| Endpoint | What it shows |
|---|---|
| `GET /notifications` | emails sent and notifications that gave up |

## Run it

```bash
# 1. Start Kafka (from kafka-producer-order-service, cloned next to this repo)
cd ../kafka-producer-order-service/infra && docker compose up -d kafka kafka-ui
# 2. Run this service on your machine (Java 21; Maven or your IDE)
cd ../../kafka-consumer-notification-service && mvn spring-boot:run
```

It listens on port 8083 and connects to Kafka at `localhost:29092`
(override with `KAFKA_BOOTSTRAP_SERVERS`).

## Test

```bash
mvn verify      # integration tests on an embedded Kafka broker; no Docker needed
```

## Event contract

`src/main/java/.../event/OrderEvent.java` is this service's own copy of the order event.
Each service keeps its own copy (no shared library), so it builds and deploys on its own.
The JSON field names are the contract between the repositories: change them in all of them together.

## Deploy

`Jenkinsfile` runs the tests, builds the Docker image, pushes it to Amazon ECR and restarts only
this service on the EC2 host. Run the **kafka-infra** job (`infra/Jenkinsfile` in kafka-producer-order-service) once first.
See [AWS-DEPLOYMENT.md](https://github.com/maheesha2000/kafka-producer-order-service/blob/main/docs/AWS-DEPLOYMENT.md).
