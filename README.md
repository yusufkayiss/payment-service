# 💳 Payment Microservice (`payment-service`)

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
        │  publishes OrderCreatedEvent
        ▼
   ( RabbitMQ )
        │
        ▼
[OrderEventListener] ──► [PaymentService] (Idempotency Check)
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
                        ▼                                       ▼
             PaymentCompletedEvent                     PaymentFailedEvent
            (Order Confirmed Flow)                 (Saga Stock Compensation)
```

### ✨ Key Engineering Highlights

* **Transactional Outbox Pattern (`OutboxEvent` & `OutboxRelayService`):** Guarantees at-least-once event delivery by writing `PaymentCompletedEvent` and `PaymentFailedEvent` into `outbox_events` inside the same ACID transaction as the `Payment` entity, decoupled from broker availability via a `@EnableScheduling` background relay.
* **Saga Choreography & Compensation:** Emits `PaymentFailedEvent` on declined or failed transactions so upstream services (`ecommerce-core-api`) can automatically roll back reserved inventory and mark orders as cancelled.
* **Idempotent Event Consumption:** Guards against duplicate RabbitMQ message redeliveries so a single order is never charged twice.
* **Database Schema Governance:** Managed with **Flyway** (`V1__init_payment_schema.sql`) and strict Hibernate schema validation (`ddl-auto: validate`, `open-in-view: false`).
* **Production Observability:** Exposes `/actuator/health`, `/actuator/info`, and `/actuator/prometheus` metrics via Micrometer, with configurable Brave/Zipkin distributed tracing.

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
* **Java 21+** & **Maven 3.9+**
* **PostgreSQL 15+** (with database `payment_db` created)
* **RabbitMQ 3.12+** & **Redis 7+**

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

## 📍 Türkçe

### 🚀 Genel Bakış

`payment-service`, dağıtık e-ticaret mikroservis mimarisinde sipariş oluşturma olaylarını (`OrderCreatedEvent`) asenkron olarak dinleyip ödeme süreçlerini yöneten servistir. Veritabanı ile mesaj kuyruğu (RabbitMQ) arasında oluşabilecek veri tutarsızlıklarını (dual-write problemini) önlemek amacıyla **Transactional Outbox** desenini kullanır; ödeme kaydı ve yayınlanacak olay tek bir PostgreSQL ACID transaction'ı içinde yazılır ve zamanlanmış relay mekanizması ile kuyruğa aktarılır.

### 🔄 Olay Güdümlü Saga & Outbox Akışı

1. **Olay Dinleme (`OrderEventListener`):** `ecommerce-core-api` tarafından yayınlanan `OrderCreatedEvent` mesajını RabbitMQ üzerinden tüketir.
2. **Idempotency & Ödeme İşleme (`PaymentService`):** Aynı sipariş için mükerrer çekim yapılmasını engeller; ödeme sonucuna göre `payments` tablosunu ve `outbox_events` tablosunu tek transaction içinde günceller.
3. **Güvenilir Yayınlama (`OutboxRelayService`):** Bekleyen (`PENDING`) outbox kayıtlarını periyodik olarak tarayıp RabbitMQ'ya iletir:
   * **Başarılı Ödeme (`PaymentCompletedEvent`):** Sipariş onay akışını tetikler.
   * **Başarısız Ödeme (`PaymentFailedEvent`):** **Saga Compensation** mekanizmasını devreye alarak ayrılan stokların geri bırakılmasını sağlar.

### ✨ Öne Çıkan Mimari Özellikler

* **Transactional Outbox & Scheduled Relay:** Broker kesintilerinde dahi mesaj kaybını önleyen *at-least-once* teslimat garantisi.
* **Saga Compensation Desteği:** Ödeme başarısız olduğunda dağıtık geri alma (rollback) akışını başlatan telafi olayları.
* **Flyway & Katı Şema Doğrulaması:** `V1__init_payment_schema.sql` migrasyonları ve `ddl-auto: validate` + `open-in-view: false` yapılandırması.
* **Gözlemlenebilirlik (Observability):** Prometheus uyumlu `/actuator/prometheus` metrikleri ve `/actuator/health` sağlık kontrolleri.

### 🛠️ Kurulum ve Çalıştırma

```bash
git clone [https://github.com/yusufkayiss/payment-service.git](https://github.com/yusufkayiss/payment-service.git)
cd payment-service

# Derleme ve testler
mvn clean verify

# Servisi 8083 portunda başlatma
mvn spring-boot:run
```
