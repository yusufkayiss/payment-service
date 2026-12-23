package com.ecommerce.payment.service;

import com.ecommerce.payment.entity.OutboxEvent;
import com.ecommerce.payment.entity.OutboxStatus;
import com.ecommerce.payment.repository.OutboxEventRepository;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class OutboxRelayService {

    private static final int MAX_RETRY_COUNT = 5;
    private static final long CONFIRM_TIMEOUT_SECONDS = 5L;

    private final OutboxEventRepository outboxEventRepository;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;
    private final Tracer tracer;
    private final Propagator propagator;

    public OutboxRelayService(
            OutboxEventRepository outboxEventRepository,
            RabbitTemplate rabbitTemplate) {
        this(outboxEventRepository, rabbitTemplate, JsonMapper.builder().build(), null, null);
    }

    @Autowired
    public OutboxRelayService(
            OutboxEventRepository outboxEventRepository,
            RabbitTemplate rabbitTemplate,
            ObjectMapper objectMapper,
            Tracer tracer,
            Propagator propagator) {
        this.outboxEventRepository = outboxEventRepository;
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = (objectMapper != null ? objectMapper : JsonMapper.builder().build());
        this.tracer = tracer;
        this.propagator = propagator;
    }

    @Scheduled(fixedDelay = 2000)
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> pendingEvents = outboxEventRepository
                .findTop50ForUpdateSkipLocked(OutboxStatus.PENDING.name());

        if (pendingEvents.isEmpty()) {
            return;
        }

        for (OutboxEvent event : pendingEvents) {
            relaySingleEvent(event);
        }
    }

    private void relaySingleEvent(OutboxEvent event) {
        Map<String, String> traceHeaders = deserializeTraceHeaders(event.getTraceContext());
        Span relaySpan = startRelaySpan(event, traceHeaders);

        try (Tracer.SpanInScope ignored = (relaySpan != null ? tracer.withSpan(relaySpan) : null)) {
            Message message = MessageBuilder
                    .withBody(event.getPayload().getBytes(StandardCharsets.UTF_8))
                    .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                    .setContentEncoding(StandardCharsets.UTF_8.name())
                    .setHeader("__TypeId__", event.getEventType())
                    .build();

            traceHeaders.forEach((key, value) -> {
                if (key != null && value != null) {
                    message.getMessageProperties().setHeader(key, value);
                }
            });

            if (tracer != null && propagator != null && tracer.currentSpan() != null) {
                propagator.inject(tracer.currentSpan().context(), message.getMessageProperties(),
                        (props, key, value) -> props.setHeader(key, value));
            }

            publishWithConfirm(event.getExchangeName(), event.getRoutingKey(), message);

            event.setStatus(OutboxStatus.PUBLISHED);
            event.setPublishedAt(LocalDateTime.now());
            event.setLastError(null);
            outboxEventRepository.save(event);

            log.info("Outbox event published. id={}, routingKey={}, aggregateId={}",
                    event.getId(), event.getRoutingKey(), event.getAggregateId());

        } catch (Exception ex) {
            if (relaySpan != null) {
                relaySpan.error(ex);
            }
            int nextRetry = (event.getRetryCount() == null ? 0 : event.getRetryCount()) + 1;
            event.setRetryCount(nextRetry);
            event.setLastError(ex.getMessage());

            if (nextRetry >= MAX_RETRY_COUNT) {
                event.setStatus(OutboxStatus.FAILED);
                log.error("Outbox event permanently failed after {} attempts. id={}, routingKey={}",
                        nextRetry, event.getId(), event.getRoutingKey(), ex);
            } else {
                log.warn("Outbox event publish failed (attempt {}/{}). id={}",
                        nextRetry, MAX_RETRY_COUNT, event.getId(), ex);
            }
            outboxEventRepository.save(event);
        } finally {
            if (relaySpan != null) {
                relaySpan.end();
            }
        }
    }

    private void publishWithConfirm(String exchangeName, String routingKey, Message message) {
        CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
        rabbitTemplate.send(exchangeName, routingKey, message, correlationData);

        CorrelationData.Confirm confirm;
        try {
            confirm = correlationData.getFuture().get(CONFIRM_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("RabbitMQ publisher confirm interrupted", e);
        } catch (Exception e) {
            throw new IllegalStateException("RabbitMQ publisher confirm failed: " + e.getMessage(), e);
        }

        if (correlationData.getReturned() != null) {
            ReturnedMessage returned = correlationData.getReturned();
            throw new IllegalStateException(String.format(
                    "RabbitMQ message returned as unroutable. exchange=%s, routingKey=%s, replyCode=%d, replyText=%s",
                    returned.getExchange(), returned.getRoutingKey(), returned.getReplyCode(), returned.getReplyText()
            ));
        }

        if (confirm == null || !confirm.isAck()) {
            throw new IllegalStateException("RabbitMQ broker NACK received. reason=" +
                    (confirm != null ? confirm.getReason() : "null confirm"));
        }
    }

    private Span startRelaySpan(OutboxEvent event, Map<String, String> traceHeaders) {
        if (tracer == null || propagator == null || traceHeaders.isEmpty()) {
            return null;
        }
        Span.Builder spanBuilder = propagator.extract(traceHeaders, Map::get);
        return spanBuilder
                .name("outbox-relay " + event.getEventType())
                .kind(Span.Kind.PRODUCER)
                .tag("outbox.event.id", String.valueOf(event.getId()))
                .tag("outbox.aggregate.id", event.getAggregateId())
                .start();
    }

    @SuppressWarnings("unchecked")
    private Map<String, String> deserializeTraceHeaders(String traceContextJson) {
        if (traceContextJson == null || traceContextJson.isBlank()) {
            return Collections.emptyMap();
        }
        try {
            return objectMapper.readValue(traceContextJson, Map.class);
        } catch (Exception e) {
            log.warn("Outbox traceContext parse failed: {}", e.getMessage());
            return Collections.emptyMap();
        }
    }
}