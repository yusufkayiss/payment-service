# Payment Microservice (`payment-service`)

**Language:** English | [Türkçe](README.tr.md)

[![Java CI with Maven](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml/badge.svg?branch=main)](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml)
![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.2.1-brightgreen?logo=springboot)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15%2B-336791?logo=postgresql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-Topic%20%26%20DLX-FF6600?logo=rabbitmq)

Event-driven payment processing microservice built with **Java 21**, **Spring Boot 4.2.1**, **PostgreSQL**, and **RabbitMQ**.

## Overview

`payment-service` handles asynchronous payment execution triggered by order creation events across the distributed e-commerce architecture. To eliminate dual-write inconsistencies between the database and message broker, it persists payment state transitions and outgoing domain events atomically within a single local PostgreSQL transaction using the **Transactional Outbox** pattern, while a scheduled relay reliably publishes events to **RabbitMQ** to drive forward progress or **Saga compensation**.

## Microservices Ecosystem

| Service | Repository | Port | Stack & Responsibility |
| :--- | :--- | :---: | :--- |
| **API Gateway** | [`api-gateway`](https://github.com/yusufkayiss/api-gateway) | `8080` | `Java 21`, `Spring Boot 4.2.1`, `Spring Cloud Gateway 2026.0.1`, `Redis`, `Resilience4j`<br>Central entry point, JWT validation, `X-User-Id` propagation, Rate Limiting & Circuit Breaker. |
| **Core Domain API** | [`ecommerce-core-api`](https://github.com/yusufkayiss/ecommerce-core-api) | `8081` | `Java 21`, `Spring Boot 4.2.1`, `PostgreSQL`, `Redis`, `Elasticsearch`, `RabbitMQ`<br>Auth/RBAC, Catalog, Search, Cart, Transactional Outbox & Saga Inventory Orchestrator. |
| **Notification Service** | [`notification-service`](https://github.com/yusufkayiss/notification-service) | `8082` | `Java 21`, `Spring Boot 4.2.1`, `RabbitMQ`, `Brave/Zipkin`<br>Asynchronous consumer listening to order events for notification logging and simulated email dispatch. |
| **Payment Service** | [`payment-service`](https://github.com/yusufkayiss/payment-service) | `8083` | `Java 21`, `Spring Boot 4.2.1`, `PostgreSQL`, `Flyway`, `RabbitMQ`<br>Idempotent payment processing, Transactional Outbox & Saga compensation events. |

## Event-Driven Saga & Outbox Flow

```mermaid
graph TD
    CoreAPI["ecommerce-core-api :8081"] -->|"OrderCreatedEvent<br/>(order.exchange)"| OrderQueue["payment.order.created.queue"]
    OrderQueue -.->|"On Failure / Poison Pill"| DLX["order.dlx<br/>(Dead-Letter Exchange)"]

    OrderQueue -->|"AMQP Consume"| Listener["OrderEventListener & PaymentService<br/>Idempotency Check: UNIQUE(order_id)"]

    subgraph Tx["Single Local PostgreSQL ACID Transaction"]
        direction LR
        PayTable[("payments<br/>COMPLETED / FAILED")]
        OutboxTable[("outbox_events<br/>status = PENDING")]
    end

    Listener --> Tx
    OutboxTable -->|"Poll (status, created_at)"| Relay["OutboxRelayService<br/>(@Scheduled Relay)"]

    Relay -->|"payment.completed"| CompletedQ["payment.completed.queue"]
    Relay -->|"payment.failed"| FailedQ["payment.failed.queue"]

    CompletedQ -->|"Confirm Order"| CoreSync["ecommerce-core-api :8081<br/>Order Status & Saga Rollback"]
    FailedQ -->|"Compensate Stock"| CoreSync

    style Tx fill:#161b22,stroke:#30363d,stroke-width:1.5px,color:#e6edf3
    style DLX fill:#4c1d1d,stroke:#ef4444,color:#fff
    style FailedQ fill:#4a3518,stroke:#f59e0b,color:#fff
    style CompletedQ fill:#143322,stroke:#22c55e,color:#fff
```

## RabbitMQ Messaging Topology (`RabbitMQConfig`)

| Direction | Exchange & Routing Key | Queue | Notes |
| :--- | :--- | :--- | :--- |
| **Consume** | `order.exchange`<br>`order.created.routingKey` | `payment.order.created.queue` | Failures route to `order.dlx` (DLQ) |
| **Publish** | `payment.exchange`<br>`payment.completed` | `payment.completed.queue` | Published via Outbox relay on success |
| **Publish** | `payment.exchange`<br>`payment.failed` | `payment.failed.queue` | Triggers Saga stock rollback in `ecommerce-core-api` |

- **Dead-Letter Routing:** Failed or poison messages from `payment.order.created.queue` route to `order.dlx` with routing key `payment.order.created.dlq.routingKey`.
- **Serialization & Tracing:** Uses `Jackson2JsonMessageConverter` (ISO-8601 timestamps, inferred type precedence) and Micrometer observation-enabled `RabbitTemplate`.

## Database Schema (`V1__init_payment_schema.sql`)

| Table | Key Columns | Constraints & Indexes | Purpose |
| :--- | :--- | :--- | :--- |
| **`payments`** | `order_id`, `user_email`, `amount`, `status`, `provider_reference`, `failure_reason`, audit timestamps | `order_id BIGINT NOT NULL UNIQUE`, index on `status` | Enforces DB-level idempotency and tracks payment lifecycle state |
| **`outbox_events`** | `aggregate_type`, `aggregate_id`, `event_type`, `exchange_name`, `routing_key`, `payload`, `trace_context`, `status`, `retry_count`, `last_error`, `created_at`, `published_at` | Composite index on `(status, created_at)` | Stores transactional domain events for reliable scheduled relay polling |

## Key Engineering Highlights

- **Transactional Outbox Pattern (`OutboxEvent` & `OutboxRelayService`):** Guarantees at-least-once event delivery by writing `PaymentCompletedEvent` and `PaymentFailedEvent` into `outbox_events` inside the same ACID transaction as the `Payment` entity, decoupled from broker availability via a `@EnableScheduling` background relay with retry tracking.
- **Saga Choreography & Compensation:** Emits `PaymentFailedEvent` on declined or failed transactions so upstream services (`ecommerce-core-api`) automatically roll back reserved inventory and mark orders as cancelled.
- **Idempotent Event Consumption:** Enforces duplicate protection at both application and database (`UNIQUE(order_id)`) levels so redelivered RabbitMQ messages never double-charge an order.
- **Database Schema Governance:** Managed with Flyway (`V1__init_payment_schema.sql`) and strict Hibernate validation (`ddl-auto: validate`, `open-in-view: false`).
- **Production Observability:** Exposes `/actuator/health`, `/actuator/info`, and `/actuator/prometheus` metrics via Micrometer, with configurable Brave/Zipkin distributed tracing.

## Configuration & Environment Variables

| Variable | Default | Description |
| :--- | :---: | :--- |
| `SERVER_PORT` | `8083` | HTTP server port |
| `DB_USERNAME` | `postgres` | PostgreSQL username (`jdbc:postgresql://localhost:5432/payment_db`) |
| `DB_PASSWORD` | `postgres` | PostgreSQL password |
| `RABBITMQ_HOST` | `localhost` | RabbitMQ broker host |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP port |
| `RABBITMQ_USERNAME` | `guest` | RabbitMQ username |
| `RABBITMQ_PASSWORD` | `guest` | RabbitMQ password |

## Getting Started

> **Note:** `payment-service` includes a `Dockerfile` and is orchestrated in `ecommerce-core-api/compose.yaml`. To run it standalone locally, follow the steps below.

### Prerequisites
- **Java 21+** & **Maven 3.9+**
- **PostgreSQL 15+** (`CREATE DATABASE payment_db;`)
- **RabbitMQ 3.12+**

### Run Locally

```bash
git clone https://github.com/yusufkayiss/payment-service.git
cd payment-service

# Build and run tests
mvn clean verify

# Start the microservice on port 8083
mvn spring-boot:run
```
