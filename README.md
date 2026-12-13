# Payment Microservice (`payment-service`)

[![Java CI with Maven](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml/badge.svg?branch=main)](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml)
![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2.0-brightgreen?logo=springboot)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15%2B-336791?logo=postgresql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-Topic%20%26%20DLX-FF6600?logo=rabbitmq)
![Redis](https://img.shields.io/badge/Redis-7%2B-DC382D?logo=redis&logoColor=white)

Event-driven payment processing microservice for the **E-Commerce Microservices Platform**, built with **Java 21**, **Spring Boot 3.2**, **PostgreSQL**, **RabbitMQ**, and **Redis** featuring **Transactional Outbox**, **Saga Compensation**, and **Idempotency** guarantees.

---

## English

### Overview

`payment-service` handles asynchronous payment execution triggered by order creation events across the distributed e-commerce architecture. To eliminate dual-write inconsistencies between the database and message broker, it persists payment state transitions and outgoing domain events atomically within a single local PostgreSQL transaction using the **Transactional Outbox** pattern, while a scheduled relay reliably publishes events to **RabbitMQ** to drive forward progress or **Saga compensation**.

### Microservices Ecosystem

| Service | Repository | Port | Stack & Responsibility |
| :--- | :--- | :---: | :--- |
| **API Gateway** | [`api-gateway`](https://github.com/yusufkayiss/api-gateway) | `8080` | `Java 21`, `Spring Cloud Gateway`, `Redis`, `Resilience4j`<br>Central entry point, JWT validation, `X-User-Id` propagation, Rate Limiting & Circuit Breaker. |
| **Core Domain API** | [`ecommerce-core-api`](https://github.com/yusufkayiss/ecommerce-core-api) | `8081` | `Java 17`, `Spring Boot 3.2`, `PostgreSQL`, `Redis`, `Elasticsearch`, `RabbitMQ`<br>Auth/RBAC, Catalog, Search, Cart, Transactional Outbox & Saga Inventory Orchestrator. |
| **Notification Service** | [`notification-service`](https://github.com/yusufkayiss/notification-service) | `8082` | `Java 21`, `Spring Boot 4.x`, `RabbitMQ`, `Brave/Zipkin`<br>Asynchronous consumer listening to order/payment events for customer notifications. |
| **Payment Service** | `payment-service` | `8083` | `Java 21`, `Spring Boot 3.2`, `PostgreSQL`, `Flyway`, `RabbitMQ`, `Redis`<br>Idempotent payment processing, Transactional Outbox & Saga compensation events. |

### Event-Driven Saga & Outbox Flow

```mermaid
graph TD
    CoreAPI["ecommerce-core-api :8081"] -->|"OrderCreatedEvent<br/>(order.exchange)"| OrderQueue["order.created.queue"]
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

### RabbitMQ Messaging Topology (`RabbitMQConfig`)

| Direction | Exchange & Routing Key | Queue | DLX / Notes |
| :--- | :--- | :--- | :--- |
| **Consume** | `order.exchange`<br>`order.created.routingKey` | `order.created.queue` | Routes failures to `order.dlx` (`order.created.dlq.routingKey`) |
| **Publish** | `payment.exchange`<br>`payment.completed` | `payment.completed.queue` | Published via Outbox relay on payment success |
| **Publish** | `payment.exchange`<br>`payment.failed` | `payment.failed.queue` | Triggers Saga stock rollback in `ecommerce-core-api` |

- **Serialization & Tracing:** Uses `Jackson2JsonMessageConverter` (ISO-8601 timestamps, inferred type precedence) and Micrometer observation-enabled `RabbitTemplate`.

### Database Schema (`V1__init_payment_schema.sql`)

| Table | Key Columns | Constraints & Indexes | Purpose |
| :--- | :--- | :--- | :--- |
| **`payments`** | `order_id`, `user_email`, `amount`, `status`, `provider_reference`, `failure_reason`, audit timestamps | `order_id BIGINT NOT NULL UNIQUE`, index on `status` | Enforces DB-level idempotency and tracks payment lifecycle state |
| **`outbox_events`** | `aggregate_type`, `aggregate_id`, `event_type`, `exchange_name`, `routing_key`, `payload`, `trace_context`, `status`, `retry_count`, `last_error`, `created_at`, `published_at` | Composite index on `(status, created_at)` | Stores transactional domain events for reliable scheduled relay polling |

### Key Engineering Highlights

- **Transactional Outbox Pattern (`OutboxEvent` & `OutboxRelayService`):** Guarantees at-least-once event delivery by writing `PaymentCompletedEvent` and `PaymentFailedEvent` into `outbox_events` inside the same ACID transaction as the `Payment` entity, decoupled from broker availability via a `@EnableScheduling` background relay with retry tracking.
- **Saga Choreography & Compensation:** Emits `PaymentFailedEvent` on declined or failed transactions so upstream services (`ecommerce-core-api`) automatically roll back reserved inventory and mark orders as cancelled.
- **Idempotent Event Consumption:** Enforces duplicate protection at both application and database (`UNIQUE(order_id)`) levels so redelivered RabbitMQ messages never double-charge an order.
- **Database Schema Governance:** Managed with Flyway (`V1__init_payment_schema.sql`) and strict Hibernate validation (`ddl-auto: validate`, `open-in-view: false`).
- **Production Observability:** Exposes `/actuator/health`, `/actuator/info`, and `/actuator/prometheus` metrics via Micrometer, with configurable Brave/Zipkin distributed tracing.

### Configuration & Environment Variables

| Variable | Default | Description |
| :--- | :---: | :--- |
| `SERVER_PORT` | `8083` | HTTP server port |
| `DB_USERNAME` | `postgres` | PostgreSQL username (`jdbc:postgresql://localhost:5432/payment_db`) |
| `DB_PASSWORD` | `postgres` | PostgreSQL password |
| `RABBITMQ_HOST` | `localhost` | RabbitMQ broker host |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP port |
| `RABBITMQ_USERNAME` | `guest` | RabbitMQ username |
| `RABBITMQ_PASSWORD` | `guest` | RabbitMQ password |
| `REDIS_HOST` | `localhost` | Redis host |
| `REDIS_PORT` | `6379` | Redis port |

### Getting Started

#### Prerequisites
- **Java 21+** & **Maven 3.9+**
- **PostgreSQL 15+** (`CREATE DATABASE payment_db;`)
- **RabbitMQ 3.12+** & **Redis 7+**

#### Run Locally

```bash
git clone [https://github.com/yusufkayiss/payment-service.git](https://github.com/yusufkayiss/payment-service.git)
cd payment-service

# Build and run tests
mvn clean verify

# Start the microservice on port 8083
mvn spring-boot:run
```

---

## Türkçe

### Genel Bakış

`payment-service`, dağıtık e-ticaret mikroservis mimarisinde sipariş oluşturma olaylarını (`OrderCreatedEvent`) asenkron olarak dinleyip ödeme süreçlerini yöneten servistir. Veritabanı ile mesaj kuyruğu (RabbitMQ) arasında oluşabilecek veri tutarsızlıklarını (dual-write problemini) önlemek amacıyla **Transactional Outbox** desenini kullanır; ödeme kaydı ve yayınlanacak olay tek bir PostgreSQL ACID transaction'ı içinde yazılır ve zamanlanmış relay mekanizması ile kuyruğa aktarılır.

### Mikroservis Ekosistemi

| Servis | GitHub Deposu | Port | Teknoloji Yığını & Sorumluluk |
| :--- | :--- | :---: | :--- |
| **API Gateway** | [`api-gateway`](https://github.com/yusufkayiss/api-gateway) | `8080` | `Java 21`, `Spring Cloud Gateway`, `Redis`, `Resilience4j`<br>Tek giriş noktası, JWT doğrulama, `X-User-Id` enjeksiyonu, Rate Limiting ve Circuit Breaker. |
| **Core Domain API** | [`ecommerce-core-api`](https://github.com/yusufkayiss/ecommerce-core-api) | `8081` | `Java 17`, `Spring Boot 3.2`, `PostgreSQL`, `Redis`, `Elasticsearch`, `RabbitMQ`<br>Auth/RBAC, Katalog, Arama, Sepet, Transactional Outbox ve Saga Stok Orkestratörü. |
| **Notification Service** | [`notification-service`](https://github.com/yusufkayiss/notification-service) | `8082` | `Java 21`, `Spring Boot 4.x`, `RabbitMQ`, `Brave/Zipkin`<br>RabbitMQ üzerinden sipariş/ödeme olaylarını dinleyip asenkron bildirim işleme. |
| **Payment Service** | `payment-service` | `8083` | `Java 21`, `Spring Boot 3.2`, `PostgreSQL`, `Flyway`, `RabbitMQ`, `Redis`<br>Idempotent ödeme işleme, Transactional Outbox ve Saga telafi (compensation) olayları. |

### Olay Güdümlü Saga & Outbox Akışı

```mermaid
graph TD
    CoreAPI["ecommerce-core-api :8081"] -->|"OrderCreatedEvent<br/>(order.exchange)"| OrderQueue["order.created.queue"]
    OrderQueue -.->|"Hata / Poison Pill"| DLX["order.dlx<br/>(Dead-Letter Exchange)"]

    OrderQueue -->|"AMQP Tüketimi"| Listener["OrderEventListener & PaymentService<br/>Idempotency Kontrolü: UNIQUE(order_id)"]

    subgraph Tx["Tek Yerel PostgreSQL ACID Transaction"]
        direction LR
        PayTable[("payments<br/>COMPLETED / FAILED")]
        OutboxTable[("outbox_events<br/>status = PENDING")]
    end

    Listener --> Tx
    OutboxTable -->|"Tarama (status, created_at)"| Relay["OutboxRelayService<br/>(@Scheduled Relay)"]

    Relay -->|"payment.completed"| CompletedQ["payment.completed.queue"]
    Relay -->|"payment.failed"| FailedQ["payment.failed.queue"]

    CompletedQ -->|"Sipariş Onayı"| CoreSync["ecommerce-core-api :8081<br/>Sipariş Durumu & Saga Stok Telafisi"]
    FailedQ -->|"Stok Geri Alımı"| CoreSync

    style Tx fill:#161b22,stroke:#30363d,stroke-width:1.5px,color:#e6edf3
    style DLX fill:#4c1d1d,stroke:#ef4444,color:#fff
    style FailedQ fill:#4a3518,stroke:#f59e0b,color:#fff
    style CompletedQ fill:#143322,stroke:#22c55e,color:#fff
```

### RabbitMQ Mesajlaşma Topolojisi (`RabbitMQConfig`)

| Yön | Exchange & Routing Key | Kuyruk | DLX / Açıklama |
| :--- | :--- | :--- | :--- |
| **Tüketim** | `order.exchange`<br>`order.created.routingKey` | `order.created.queue` | Hatalı mesajları `order.dlx` üzerine (`order.created.dlq.routingKey`) yönlendirir |
| **Yayın** | `payment.exchange`<br>`payment.completed` | `payment.completed.queue` | Ödeme onaylandığında Outbox relay tarafından yayınlanır |
| **Yayın** | `payment.exchange`<br>`payment.failed` | `payment.failed.queue` | `ecommerce-core-api` tarafında Saga stok geri alımını tetikler |

- **Serileştirme & İzleme:** ISO-8601 tarih formatlı `Jackson2JsonMessageConverter` ve Micrometer gözlemlenebilirliği (observation) etkin `RabbitTemplate` kullanılır.

### Veritabanı Şeması (`V1__init_payment_schema.sql`)

| Tablo | Temel Kolonlar | Kısıtlar & İndeksler | Amaç |
| :--- | :--- | :--- | :--- |
| **`payments`** | `order_id`, `user_email`, `amount`, `status`, `provider_reference`, `failure_reason`, zaman damgaları | `order_id BIGINT NOT NULL UNIQUE`, `status` indeksi | Veritabanı seviyesinde idempotency sağlar ve ödeme durumunu tutar |
| **`outbox_events`** | `aggregate_type`, `aggregate_id`, `event_type`, `exchange_name`, `routing_key`, `payload`, `trace_context`, `status`, `retry_count`, `last_error`, `created_at`, `published_at` | `(status, created_at)` bileşik indeksi | Zamanlanmış relay taraması için transaksiyonel olay kayıtlarını tutar |

### Öne Çıkan Mimari Özellikler

- **Transactional Outbox & Scheduled Relay (`OutboxEvent` & `OutboxRelayService`):** Broker kesintilerinde dahi mesaj kaybını önleyen *at-least-once* teslimat garantisi ve hata tekrar (`retry_count`) takibi sağlar.
- **Saga Choreography & Compensation:** Ödeme başarısız olduğunda `PaymentFailedEvent` yayınlayarak `ecommerce-core-api` üzerinde ayrılan stokların otomatik geri alınmasını (rollback) ve siparişin iptal edilmesini tetikler.
- **Idempotent Olay Tüketimi:** Hem uygulama katmanında hem de veritabanı seviyesinde (`UNIQUE(order_id)`) mükerrer mesaj koruması uygulayarak tekrar iletilen RabbitMQ mesajlarının çift tahsilat yapmasını engeller.
- **Flyway & Katı Şema Doğrulaması:** `V1__init_payment_schema.sql` migrasyonları ve `ddl-auto: validate` + `open-in-view: false` yapılandırması ile şema tutarlılığını korur.
- **Gözlemlenebilirlik (Observability):** Micrometer üzerinden Prometheus uyumlu `/actuator/prometheus`, `/actuator/health` ve `/actuator/info` metrikleri ile Brave/Zipkin dağıtık izleme desteği sunar.

### Yapılandırma ve Ortam Değişkenleri

| Değişken | Varsayılan | Açıklama |
| :--- | :---: | :--- |
| `SERVER_PORT` | `8083` | HTTP sunucu portu |
| `DB_USERNAME` | `postgres` | PostgreSQL kullanıcı adı (`jdbc:postgresql://localhost:5432/payment_db`) |
| `DB_PASSWORD` | `postgres` | PostgreSQL parolası |
| `RABBITMQ_HOST` | `localhost` | RabbitMQ sunucu adresi |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP portu |
| `RABBITMQ_USERNAME` | `guest` | RabbitMQ kullanıcı adı |
| `RABBITMQ_PASSWORD` | `guest` | RabbitMQ parolası |
| `REDIS_HOST` | `localhost` | Redis sunucu adresi |
| `REDIS_PORT` | `6379` | Redis portu |

### Kurulum ve Çalıştırma

#### Ön Gereksinimler
- **Java 21+** & **Maven 3.9+**
- **PostgreSQL 15+** (`CREATE DATABASE payment_db;`)
- **RabbitMQ 3.12+** & **Redis 7+**

#### Lokal Ortamda Çalıştırma

```bash
git clone [https://github.com/yusufkayiss/payment-service.git](https://github.com/yusufkayiss/payment-service.git)
cd payment-service

# Derleme ve testler
mvn clean verify

# Servisi 8083 portunda başlatma
mvn spring-boot:run
```
