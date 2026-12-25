# Ödeme Mikroservisi (`payment-service`)

**Dil:** [English](README.md) | Türkçe

[![Java CI with Maven](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml/badge.svg?branch=main)](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml)
![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.2.1-brightgreen?logo=springboot)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15%2B-336791?logo=postgresql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-Topic%20%26%20DLX-FF6600?logo=rabbitmq)

**Java 21**, **Spring Boot 4.2.1**, **PostgreSQL** ve **RabbitMQ** ile geliştirilmiş olay güdümlü ödeme mikroservisi.

## Genel Bakış

`payment-service`, dağıtık e-ticaret mikroservis mimarisinde sipariş oluşturma olaylarını (`OrderCreatedEvent`) asenkron olarak dinleyip ödeme süreçlerini yöneten servistir. Veritabanı ile mesaj kuyruğu (RabbitMQ) arasında oluşabilecek veri tutarsızlıklarını (dual-write problemini) önlemek amacıyla **Transactional Outbox** desenini kullanır; ödeme kaydı ve yayınlanacak olay tek bir PostgreSQL ACID transaction'ı içinde yazılır ve zamanlanmış relay mekanizması ile kuyruğa aktarılır.

## Mikroservis Ekosistemi

| Servis | GitHub Deposu | Port | Teknoloji Yığını & Sorumluluk |
| :--- | :--- | :---: | :--- |
| **API Gateway** | [`api-gateway`](https://github.com/yusufkayiss/api-gateway) | `8080` | `Java 21`, `Spring Boot 4.2.1`, `Spring Cloud Gateway 2026.0.1`, `Redis`, `Resilience4j`<br>Tek giriş noktası, JWT doğrulama, `X-User-Id` enjeksiyonu, Rate Limiting ve Circuit Breaker. |
| **Core Domain API** | [`ecommerce-core-api`](https://github.com/yusufkayiss/ecommerce-core-api) | `8081` | `Java 21`, `Spring Boot 4.2.1`, `PostgreSQL`, `Redis`, `Elasticsearch`, `RabbitMQ`<br>Auth/RBAC, Katalog, Arama, Sepet, Transactional Outbox ve Saga Stok Orkestratörü. |
| **Notification Service** | [`notification-service`](https://github.com/yusufkayiss/notification-service) | `8082` | `Java 21`, `Spring Boot 4.2.1`, `RabbitMQ`, `Brave/Zipkin`<br>Sipariş olaylarını dinleyip bildirim loglama ve simüle e-posta akışı. |
| **Payment Service** | [`payment-service`](https://github.com/yusufkayiss/payment-service) | `8083` | `Java 21`, `Spring Boot 4.2.1`, `PostgreSQL`, `Flyway`, `RabbitMQ`<br>Idempotent ödeme işleme, Transactional Outbox ve Saga telafi (compensation) olayları. |

## Olay Güdümlü Saga & Outbox Akışı

```mermaid
graph TD
    CoreAPI["ecommerce-core-api :8081"] -->|"OrderCreatedEvent<br/>(order.exchange)"| OrderQueue["payment.order.created.queue"]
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

## RabbitMQ Mesajlaşma Topolojisi (`RabbitMQConfig`)

| Yön | Exchange & Routing Key | Kuyruk | DLX / Açıklama |
| :--- | :--- | :--- | :--- |
| **Tüketim** | `order.exchange`<br>`order.created.routingKey` | `payment.order.created.queue` | Hatalı mesajları `order.dlx` üzerine (`payment.order.created.dlq.routingKey`) yönlendirir |
| **Yayın** | `payment.exchange`<br>`payment.completed` | `payment.completed.queue` | Ödeme onaylandığında Outbox relay tarafından yayınlanır |
| **Yayın** | `payment.exchange`<br>`payment.failed` | `payment.failed.queue` | `ecommerce-core-api` tarafında Saga stok geri alımını tetikler |

- **Serileştirme & İzleme:** ISO-8601 tarih formatlı `Jackson2JsonMessageConverter` ve Micrometer gözlemlenebilirliği (observation) etkin `RabbitTemplate` kullanılır.

## Veritabanı Şeması (`V1__init_payment_schema.sql`)

| Tablo | Temel Kolonlar | Kısıtlar & İndeksler | Amaç |
| :--- | :--- | :--- | :--- |
| **`payments`** | `order_id`, `user_email`, `amount`, `status`, `provider_reference`, `failure_reason`, zaman damgaları | `order_id BIGINT NOT NULL UNIQUE`, `status` indeksi | Veritabanı seviyesinde idempotency sağlar ve ödeme durumunu tutar |
| **`outbox_events`** | `aggregate_type`, `aggregate_id`, `event_type`, `exchange_name`, `routing_key`, `payload`, `trace_context`, `status`, `retry_count`, `last_error`, `created_at`, `published_at` | `(status, created_at)` bileşik indeksi | Zamanlanmış relay taraması için transaksiyonel olay kayıtlarını tutar |

## Öne Çıkan Mimari Özellikler

- **Transactional Outbox & Scheduled Relay (`OutboxEvent` & `OutboxRelayService`):** Broker kesintilerinde dahi mesaj kaybını önleyen *at-least-once* teslimat garantisi ve hata tekrar (`retry_count`) takibi sağlar.
- **Saga Choreography & Compensation:** Ödeme başarısız olduğunda `PaymentFailedEvent` yayınlayarak `ecommerce-core-api` üzerinde ayrılan stokların otomatik geri alınmasını (rollback) ve siparişin iptal edilmesini tetikler.
- **Idempotent Olay Tüketimi:** Hem uygulama katmanında hem de veritabanı seviyesinde (`UNIQUE(order_id)`) mükerrer mesaj koruması uygulayarak tekrar iletilen RabbitMQ mesajlarının çift tahsilat yapmasını engeller.
- **Flyway & Katı Şema Doğrulaması:** `V1__init_payment_schema.sql` migrasyonları ve `ddl-auto: validate` + `open-in-view: false` yapılandırması ile şema tutarlılığını korur.
- **Gözlemlenebilirlik (Observability):** Micrometer üzerinden Prometheus uyumlu `/actuator/prometheus`, `/actuator/health` ve `/actuator/info` metrikleri ile Brave/Zipkin dağıtık izleme desteği sunar.

## Yapılandırma ve Ortam Değişkenleri

| Değişken | Varsayılan | Açıklama |
| :--- | :---: | :--- |
| `SERVER_PORT` | `8083` | HTTP sunucu portu |
| `DB_USERNAME` | `postgres` | PostgreSQL kullanıcı adı (`jdbc:postgresql://localhost:5432/payment_db`) |
| `DB_PASSWORD` | `postgres` | PostgreSQL parolası |
| `RABBITMQ_HOST` | `localhost` | RabbitMQ sunucu adresi |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP portu |
| `RABBITMQ_USERNAME` | `guest` | RabbitMQ kullanıcı adı |
| `RABBITMQ_PASSWORD` | `guest` | RabbitMQ parolası |

## Kurulum ve Çalıştırma

> **Not:** `payment-service` bir `Dockerfile` içerir ve `ecommerce-core-api/compose.yaml` dosyasına dahildir. Servisi tek başına lokal ortamda çalıştırmak için aşağıdaki adımları izleyebilirsiniz.

### Ön Gereksinimler
- **Java 21+** & **Maven 3.9+**
- **PostgreSQL 15+** (`CREATE DATABASE payment_db;`)
- **RabbitMQ 3.12+**

### Lokal Ortamda Çalıştırma

```bash
git clone https://github.com/yusufkayiss/payment-service.git
cd payment-service

# Derleme ve testler
mvn clean verify

# Servisi 8083 portunda başlatma
mvn spring-boot:run
```
