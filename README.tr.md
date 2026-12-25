# Ödeme Mikroservisi (`payment-service`)

**Dil:** [English](README.md) | Türkçe

[![Java CI with Maven](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml/badge.svg?branch=main)](https://github.com/yusufkayiss/payment-service/actions/workflows/maven.yml)
![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.2.1-brightgreen?logo=springboot)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15%2B-336791?logo=postgresql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-Topic%20%26%20DLX-FF6600?logo=rabbitmq)

**Java 21**, **Spring Boot 4.2.1**, **PostgreSQL** ve **RabbitMQ** ile geliştirilmiş olay güdümlü (event-driven) ödeme işleme mikroservisi.

## Genel Bakış

`payment-service`, dağıtık e-ticaret mimarisinde sipariş oluşturma olaylarıyla tetiklenen asenkron ödeme işlemlerini yürütür. Veritabanı ile mesaj kuyruğu arasındaki çift yazım (dual-write) tutarsızlıklarını ortadan kaldırmak için ödeme durumu güncellemelerini ve dışarı giden domain olaylarını **Transactional Outbox** deseniyle tek bir yerel PostgreSQL transaction'ı içinde atomik olarak kaydeder; zamanlanmış bir relay servisi de bu olayları güvenilir biçimde **RabbitMQ** üzerine yayınlayarak akışın ilerlemesini veya **Saga telafi (compensation)** mekanizmasını tetikler.

## Mikroservis Ekosistemi

| Servis | Depo | Port | Teknoloji Yığını & Sorumluluk |
| :--- | :--- | :---: | :--- |
| **API Gateway** | [`api-gateway`](https://github.com/yusufkayiss/api-gateway) | `8080` | `Java 21`, `Spring Boot 4.2.1`, `Spring Cloud Gateway 2026.0.1`, `Redis`, `Resilience4j`<br>Merkezi giriş noktası, JWT doğrulama, `X-User-Id` iletimi, Rate Limiting ve Circuit Breaker. |
| **Core Domain API** | [`ecommerce-core-api`](https://github.com/yusufkayiss/ecommerce-core-api) | `8081` | `Java 21`, `Spring Boot 4.2.1`, `PostgreSQL`, `Redis`, `Elasticsearch`, `RabbitMQ`<br>Kimlik doğrulama/RBAC, Katalog, Arama, Sepet, Transactional Outbox ve Saga Stok Orkestratörü. |
| **Notification Service** | [`notification-service`](https://github.com/yusufkayiss/notification-service) | `8082` | `Java 21`, `Spring Boot 4.2.1`, `RabbitMQ`, `Brave/Zipkin`<br>Sipariş olaylarını dinleyerek bildirim loglaması ve simüle e-posta gönderimi yapan asenkron consumer. |
| **Payment Service** | [`payment-service`](https://github.com/yusufkayiss/payment-service) | `8083` | `Java 21`, `Spring Boot 4.2.1`, `PostgreSQL`, `Flyway`, `RabbitMQ`<br>İdempotent ödeme işleme, Transactional Outbox ve Saga telafi olayları. |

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
    OutboxTable -->|"Poll (status, created_at)"| Relay["OutboxRelayService<br/>(@Scheduled Relay)"]

    Relay -->|"payment.completed"| CompletedQ["payment.completed.queue"]
    Relay -->|"payment.failed"| FailedQ["payment.failed.queue"]

    CompletedQ -->|"Siparişi Onayla"| CoreSync["ecommerce-core-api :8081<br/>Sipariş Durumu & Saga Rollback"]
    FailedQ -->|"Stok İadesi"| CoreSync

    style Tx fill:#161b22,stroke:#30363d,stroke-width:1.5px,color:#e6edf3
    style DLX fill:#4c1d1d,stroke:#ef4444,color:#fff
    style FailedQ fill:#4a3518,stroke:#f59e0b,color:#fff
    style CompletedQ fill:#143322,stroke:#22c55e,color:#fff
```

## RabbitMQ Mesajlaşma Topolojisi (`RabbitMQConfig`)

| Yön | Exchange & Routing Key | Kuyruk | Notlar |
| :--- | :--- | :--- | :--- |
| **Consume** | `order.exchange`<br>`order.created.routingKey` | `payment.order.created.queue` | Hatalar `order.dlx` (DLQ) üzerine yönlenir |
| **Publish** | `payment.exchange`<br>`payment.completed` | `payment.completed.queue` | Başarılı ödemede Outbox relay ile yayınlanır |
| **Publish** | `payment.exchange`<br>`payment.failed` | `payment.failed.queue` | `ecommerce-core-api` içinde Saga stok geri alımını tetikler |

- **Dead-Letter Yönlendirmesi:** `payment.order.created.queue` kuyruğunda başarısız olan veya bozuk (poison) mesajlar `payment.order.created.dlq.routingKey` routing key'i ile `order.dlx` üzerine yönlendirilir.
- **Serileştirme & İzleme:** `Jackson2JsonMessageConverter` (ISO-8601 zaman damgaları, çıkarsanan tip önceliği) ve Micrometer gözlemlenebilirliği etkin `RabbitTemplate` kullanılır.

## Veritabanı Şeması (`V1__init_payment_schema.sql`)

| Tablo | Temel Sütunlar | Kısıtlar & İndeksler | Amaç |
| :--- | :--- | :--- | :--- |
| **`payments`** | `order_id`, `user_email`, `amount`, `status`, `provider_reference`, `failure_reason`, denetim zaman damgaları | `order_id BIGINT NOT NULL UNIQUE`, `status` indeksi | Veritabanı düzeyinde idempotency sağlar ve ödeme yaşam döngüsünü izler |
| **`outbox_events`** | `aggregate_type`, `aggregate_id`, `event_type`, `exchange_name`, `routing_key`, `payload`, `trace_context`, `status`, `retry_count`, `last_error`, `created_at`, `published_at` | `(status, created_at)` bileşik indeksi | Zamanlanmış relay taraması için transactional domain olaylarını saklar |

## Öne Çıkan Mühendislik Özellikleri

- **Transactional Outbox Deseni (`OutboxEvent` & `OutboxRelayService`):** `PaymentCompletedEvent` ve `PaymentFailedEvent` olaylarını `Payment` kaydıyla aynı ACID transaction içinde `outbox_events` tablosuna yazarak en az bir kez (at-least-once) teslimat garantisi sağlar; `@EnableScheduling` arka plan relay'i ile tekrar deneme (retry) takibi yaparak broker erişilebilirliğinden ayrışır.
- **Saga Koreografisi & Telafi (Compensation):** Reddedilen veya başarısız işlemlerde `PaymentFailedEvent` yayınlayarak `ecommerce-core-api` servisinin ayrılan stoku otomatik geri almasını ve siparişi iptal olarak işaretlemesini sağlar.
- **İdempotent Olay Tüketimi:** Yeniden teslim edilen RabbitMQ mesajlarının bir siparişi iki kez tahsil etmemesi için hem uygulama hem de veritabanı (`UNIQUE(order_id)`) düzeyinde mükerrer işlem koruması uygular.
- **Veritabanı Şema Yönetimi:** Flyway (`V1__init_payment_schema.sql`) ve katı Hibernate şema doğrulaması (`ddl-auto: validate`, `open-in-view: false`) ile yönetilir.
- **Production Gözlemlenebilirliği:** Micrometer üzerinden `/actuator/health`, `/actuator/info` ve `/actuator/prometheus` metriklerini sunar; yapılandırılabilir Brave/Zipkin dağıtık izleme desteği içerir.

## Yapılandırma & Ortam Değişkenleri

| Değişken | Varsayılan | Açıklama |
| :--- | :---: | :--- |
| `SERVER_PORT` | `8083` | HTTP sunucu portu |
| `DB_USERNAME` | `postgres` | PostgreSQL kullanıcı adı (`jdbc:postgresql://localhost:5432/payment_db`) |
| `DB_PASSWORD` | `postgres` | PostgreSQL şifresi |
| `RABBITMQ_HOST` | `localhost` | RabbitMQ broker adresi |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP portu |
| `RABBITMQ_USERNAME` | `guest` | RabbitMQ kullanıcı adı |
| `RABBITMQ_PASSWORD` | `guest` | RabbitMQ şifresi |

## Kurulum & Çalıştırma

> **Not:** `payment-service` bir `Dockerfile` içerir ve `ecommerce-core-api/compose.yaml` içinde orkestre edilir. Yerelde tek başına çalıştırmak için aşağıdaki adımları izleyebilirsiniz.

### Ön Koşullar
- **Java 21+** & **Maven 3.9+**
- **PostgreSQL 15+** (`CREATE DATABASE payment_db;`)
- **RabbitMQ 3.12+**

### Yerelde Çalıştırma

```bash
git clone https://github.com/yusufkayiss/payment-service.git
cd payment-service

# Derleme ve testleri çalıştırma
mvn clean verify

# Mikroservisi 8083 portunda başlatma
mvn spring-boot:run
```
