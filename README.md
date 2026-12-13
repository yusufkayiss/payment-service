# 💳 Payment Microservice (`payment-service`)

[![Java CI with Maven](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml/badge.svg?branch=main)](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml)
![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2.0-brightgreen?logo=springboot)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15+-blue?logo=postgresql)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-Topic%20%26%20DLX-FF6600?logo=rabbitmq)
![Redis](https://img.shields.io/badge/Redis-7+-red?logo=redis)

Event-driven payment processing microservice for the **E-Commerce Microservices Platform**, built with **Java 21**, **Spring Boot 3.2**, **PostgreSQL**, **RabbitMQ**, and **Redis** featuring **Transactional Outbox**, **Saga Compensation**, and **Idempotency** guarantees.

---

## 🌐 English

### 🚀 Overview

`payment-service` handles asynchronous payment execution triggered by order creation events across the distributed e-commerce architecture. To eliminate dual-write inconsistencies between the database and message broker, it persists payment state transitions and outgoing domain events atomically within a single local PostgreSQL transaction using the **Transactional Outbox** pattern, while a scheduled relay reliably publishes events to **RabbitMQ** to drive forward progress or **Saga compensation**.

### 🧩 Microservices Ecosystem

| Service | Repository | Port | Stack | Responsibility |
| :--- | :--- | :---: | :--- | :--- |
| **API Gateway** | [`api-gateway`](https://github.com/yusufkayiss/api-gateway) | `8080` | Java 21, Spring Cloud Gateway, Redis, Resilience4j | Central entry point, JWT validation, Redis rate limiting, circuit breaker |
| **Core Domain API** | [`ecommerce-core-api`](https://github.com/yusufkayiss/ecommerce-core-api) | `8081` | Java 17, Spring Boot 3, PostgreSQL, Elasticsearch, RabbitMQ | Auth/RBAC, Catalog, Search, Cart, Order & Inventory Saga orchestrator |
| **Payment Service** | **`payment-service`** *(this repo)* | **`8083`** | **Java 21, Spring Boot 3.2, PostgreSQL, Flyway, RabbitMQ, Redis** | **Idempotent payment processing, Transactional Outbox, Saga compensation** |
| **Notification Service** | [`notification-service`](https://github.com/yusufkayiss/notification-service) | `8082` | Java 21, Spring Boot, RabbitMQ, Docker | Asynchronous event consumer for order & payment notifications |

### 🔄 Event-Driven Saga & Outbox Flow

```text
[ecommerce-core-api]
        │  publishes OrderCreatedEvent (order.exchange)
        ▼
( order.created.queue ) ──[on failure]──► ( order.dlx )
        │
        ▼
[OrderEventListener] ──► [PaymentService] (Idempotency Check: UNIQUE order_id)
                                │
                    ┌───────────┴───────────┐
                    ▼ (Single DB Tx)        ▼ (Single DB Tx)
             [payments table]        [outbox_events table]
             (COMPLETED/FAILED)      (PENDING status)
                                            │
                                            ▼ (@Scheduled)
                                   [OutboxRelayService]
                                            │
                        ┌───────────────────┴───────────────────┐
                        ▼ (payment.completed)                   ▼ (payment.failed)
            ( payment.completed.queue )              ( payment.failed.queue )
              (Order Confirmed Flow)                 (Saga Stock Compensation)
```

### 🐇 RabbitMQ Messaging Topology (`RabbitMQConfig`)

| Direction | Exchange | Queue | Routing Key | DLX / Notes |
| :--- | :--- | :--- | :--- | :--- |
| **Consume** | `order.exchange` | `order.created.queue` | `order.created.routingKey` | Routes failures to `order.dlx` (`order.created.dlq.routingKey`) |
| **Publish** | `payment.exchange` | `payment.completed.queue` | `payment.completed` | Published via Outbox relay on payment success |
| **Publish** | `payment.exchange` | `payment.failed.queue` | `payment.failed` | Triggers Saga stock rollback in `ecommerce-core-api` |

- **Serialization & Tracing:** Uses `Jackson2JsonMessageConverter` (ISO-8601 timestamps, inferred type precedence) and Micrometer observation-enabled `RabbitTemplate`.

### 🗄️ Database Schema (`V1__init_payment_schema.sql`)

- **`payments`:** Stores `order_id` (`BIGINT NOT NULL UNIQUE` for DB-level idempotency), `user_email`, `amount`, `status`, `provider_reference`, `failure_reason`, and audit timestamps (indexed on `status`).
- **`outbox_events`:** Stores `aggregate_type`, `aggregate_id`, `event_type`, `exchange_name`, `routing_key`, `payload`, `trace_context`, `status`, `retry_count`, `last_error`, `created_at`, and `published_at` (composite index on `(status, created_at)` for fast polling).

### ✨ Key Engineering Highlights

- **Transactional Outbox Pattern (`OutboxEvent` & `OutboxRelayService`):** Guarantees at-least-once event delivery by writing `PaymentCompletedEvent` and `PaymentFailedEvent` into `outbox_events` inside the same ACID transaction as the `Payment` entity, decoupled from broker availability via a `@EnableScheduling` background relay with retry tracking.
- **Saga Choreography & Compensation:** Emits `PaymentFailedEvent` on declined or failed transactions so upstream services (`ecommerce-core-api`) automatically roll back reserved inventory and mark orders as cancelled.
- **Idempotent Event Consumption:** Enforces duplicate protection at both application and database (`UNIQUE(order_id)`) levels so redelivered RabbitMQ messages never double-charge an order.
- **Database Schema Governance:** Managed with **Flyway** (`V1__init_payment_schema.sql`) and strict Hibernate validation (`ddl-auto: validate`, `open-in-view: false`).
- **Production Observability:** Exposes `/actuator/health`, `/actuator/info`, and `/actuator/prometheus` metrics via Micrometer, with configurable Brave/Zipkin distributed tracing.

### ⚙️ Configuration & Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `SERVER_PORT` | `8083` | HTTP server port |
| `DB_USERNAME` | `postgres` | PostgreSQL username (`jdbc:postgresql://localhost:5432/payment_db`) |
| `DB_PASSWORD` | `postgres` | PostgreSQL password |
| `RABBITMQ_HOST` | `localhost` | RabbitMQ broker host |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP port |
| `RABBITMQ_USERNAME` | `guest` | RabbitMQ username |
| `RABBITMQ_PASSWORD` | `guest` | RabbitMQ password |
| `REDIS_HOST` | `localhost` | Redis host |
| `REDIS_PORT` | `6379` | Redis port |

### 🛠️ Getting Started

#### Prerequisites
- **Java 21+** & **Maven 3.9+**
- **PostgreSQL 15+** (`CREATE DATABASE payment_db;`)
- **RabbitMQ 3.12+** & **Redis 7+**

#### Run Locally

```bash
git clone https://github.com/yusufkayiss/payment-service.git
cd payment-service

# Build and run tests
mvn clean verify

# Start the microservice on port 8083
mvn spring-boot:run
```

---

## 📍 Türkçe

### 🚀 Genel Bakış

`payment-service`, dağıtık e-ticaret mikroservis mimarisinde sipariş oluşturma olaylarını (`OrderCreatedEvent`) asenkron olarak dinleyip ödeme süreçlerini yöneten servistir. Veritabanı ile mesaj kuyruğu (RabbitMQ) arasında oluşabilecek veri tutarsızlıklarını (dual-write problemini) önlemek amacıyla **Transactional Outbox** desenini kullanır; ödeme kaydı ve yayınlanacak olay tek bir PostgreSQL ACID transaction'ı içinde yazılır ve zamanlanmış relay mekanizması ile kuyruğa aktarılır.

### 🔄 Olay Güdümlü Saga & Outbox Akışı

1. **Olay Dinleme (`OrderEventListener`):** `ecommerce-core-api` tarafından `order.exchange` üzerine yayınlanan `OrderCreatedEvent` mesajını `order.created.queue` üzerinden tüketir (hatalı mesajlar `order.dlx` dead-letter exchange'ine yönlendirilir).
2. **Idempotency & Ödeme İşleme (`PaymentService`):** `payments` tablosundaki `UNIQUE(order_id)` kısıtı ve uygulama seviyesi kontrollerle mükerrer çekimi engeller; ödeme sonucunu ve outbox kaydını tek ACID transaction içinde yazar.
3. **Güvenilir Yayınlama (`OutboxRelayService`):** `outbox_events` tablosundaki bekleyen kayıtları `(status, created_at)` indeksi üzerinden tarayıp `payment.exchange` üzerine iletir:
   - **Başarılı Ödeme (`payment.completed`):** Sipariş onay akışını tetikler.
   - **Başarısız Ödeme (`payment.failed`):** **Saga Compensation** mekanizmasını devreye alarak ayrılan stokların geri bırakılmasını sağlar.

### 🐇 RabbitMQ Mesajlaşma Topolojisi (`RabbitMQConfig`)

| Yön | Exchange | Kuyruk | Routing Key | DLX / Açıklama |
| :--- | :--- | :--- | :--- | :--- |
| **Tüketim** | `order.exchange` | `order.created.queue` | `order.created.routingKey` | Hatalı mesajları `order.dlx` (`order.created.dlq.routingKey`) kuyruğuna aktarır |
| **Yayın** | `payment.exchange` | `payment.completed.queue` | `payment.completed` | Ödeme onaylandığında Outbox relay tarafından yayınlanır |
| **Yayın** | `payment.exchange` | `payment.failed.queue` | `payment.failed` | `ecommerce-core-api` tarafında Saga stok geri alımını tetikler |

- **Serileştirme & İzleme:** ISO-8601 tarih formatlı `Jackson2JsonMessageConverter` ve Micrometer gözlemlenebilirliği (observation) etkin `RabbitTemplate` kullanılır.

### 🗄️ Veritabanı Şeması (`V1__init_payment_schema.sql`)

- **`payments`:** `order_id` (`BIGINT NOT NULL UNIQUE` — veritabanı seviyesinde idempotency), `user_email`, `amount`, `status`, `provider_reference`, `failure_reason` ve zaman damgalarını tutar (`status` indeksli).
- **`outbox_events`:** `aggregate_type`, `aggregate_id`, `event_type`, `exchange_name`, `routing_key`, `payload`, `trace_context`, `status`, `retry_count`, `last_error`, `created_at` ve `published_at` kolonlarını içerir (`(status, created_at)` bileşik indeksli).

### ✨ Öne Çıkan Mimari Özellikler

- **Transactional Outbox & Scheduled Relay:** Broker kesintilerinde dahi mesaj kaybını önleyen *at-least-once* teslimat garantisi ve hata tekrar (`retry_count`) takibi.
- **Saga Compensation Desteği:** Ödeme başarısız olduğunda dağıtık geri alma (rollback) akışını başlatan telafi olayları.
- **Flyway & Katı Şema Doğrulaması:** `V1__init_payment_schema.sql` migrasyonları ve `ddl-auto: validate` + `open-in-view: false` yapılandırması.
- **Gözlemlenebilirlik (Observability):** Prometheus uyumlu `/actuator/prometheus` metrikleri ve `/actuator/health` sağlık kontrolleri.

### ⚙️ Yapılandırma ve Ortam Değişkenleri

| Değişken | Varsayılan | Açıklama |
| :--- | :--- | :--- |
| `SERVER_PORT` | `8083` | HTTP sunucu portu |
| `DB_USERNAME` | `postgres` | PostgreSQL kullanıcı adı (`jdbc:postgresql://localhost:5432/payment_db`) |
| `DB_PASSWORD` | `postgres` | PostgreSQL parolası |
| `RABBITMQ_HOST` | `localhost` | RabbitMQ sunucu adresi |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP portu |
| `RABBITMQ_USERNAME` | `guest` | RabbitMQ kullanıcı adı |
| `RABBITMQ_PASSWORD` | `guest` | RabbitMQ parolası |
| `REDIS_HOST` | `localhost` | Redis sunucu adresi |
| `REDIS_PORT` | `6379` | Redis portu |

### 🛠️ Kurulum ve Çalıştırma

#### Ön Gereksinimler
- **Java 21+** & **Maven 3.9+**
- **PostgreSQL 15+** (`CREATE DATABASE payment_db;`)
- **RabbitMQ 3.12+** & **Redis 7+**

#### Lokal Ortamda Çalıştırma

```bash
git clone https://github.com/yusufkayiss/payment-service.git
cd payment-service

# Derleme ve testler
mvn clean verify

# Servisi 8083 portunda başlatma
mvn spring-boot:run
```
