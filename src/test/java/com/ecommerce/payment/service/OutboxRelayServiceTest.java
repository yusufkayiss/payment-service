package com.ecommerce.payment.service;

import com.ecommerce.payment.entity.OutboxEvent;
import com.ecommerce.payment.entity.OutboxStatus;
import com.ecommerce.payment.repository.OutboxEventRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OutboxRelayServiceTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private RabbitTemplate rabbitTemplate;

    @InjectMocks
    private OutboxRelayService outboxRelayService;

    @Test
    @DisplayName("Should publish pending outbox event to RabbitMQ and mark as PUBLISHED")
    void shouldPublishPendingEventSuccessfully() {
        OutboxEvent event = buildEvent(1L, "500", "payment.completed", 0);

        when(outboxEventRepository.findTop50ForUpdateSkipLocked(OutboxStatus.PENDING.name()))
                .thenReturn(List.of(event));
        doAnswer(invocation -> {
            CorrelationData cd = invocation.getArgument(3);
            cd.getFuture().complete(new CorrelationData.Confirm(true, null));
            return null;
        }).when(rabbitTemplate).send(
                eq("payment.exchange"),
                eq("payment.completed"),
                any(Message.class),
                any(CorrelationData.class)
        );

        outboxRelayService.publishPendingEvents();

        verify(rabbitTemplate).send(
                eq("payment.exchange"),
                eq("payment.completed"),
                any(Message.class),
                any(CorrelationData.class)
        );
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(event.getPublishedAt()).isNotNull();
        assertThat(event.getLastError()).isNull();
        verify(outboxEventRepository).save(event);
    }

    @Test
    @DisplayName("Should mark outbox event as FAILED after reaching max retry attempts")
    void shouldMarkEventFailedAfterMaxRetries() {
        OutboxEvent event = buildEvent(2L, "501", "payment.failed", 4);

        when(outboxEventRepository.findTop50ForUpdateSkipLocked(OutboxStatus.PENDING.name()))
                .thenReturn(List.of(event));
        doThrow(new RuntimeException("RabbitMQ connection refused"))
                .when(rabbitTemplate).send(anyString(), anyString(), any(Message.class), any(CorrelationData.class));

        outboxRelayService.publishPendingEvents();

        assertThat(event.getRetryCount()).isEqualTo(5);
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(event.getLastError()).contains("RabbitMQ connection refused");
        verify(outboxEventRepository).save(event);
    }

    @Test
    @DisplayName("Should send with CorrelationData and wait for broker ACK before marking PUBLISHED")
    void shouldWaitForBrokerAckWithCorrelationData() {
        OutboxEvent event = buildEvent(3L, "502", "payment.completed", 0);

        when(outboxEventRepository.findTop50ForUpdateSkipLocked(OutboxStatus.PENDING.name()))
                .thenReturn(List.of(event));
        doAnswer(invocation -> {
            CorrelationData cd = invocation.getArgument(3);
            cd.getFuture().complete(new CorrelationData.Confirm(true, null));
            return null;
        }).when(rabbitTemplate).send(
                eq("payment.exchange"),
                eq("payment.completed"),
                any(Message.class),
                any(CorrelationData.class)
        );

        outboxRelayService.publishPendingEvents();

        verify(rabbitTemplate).send(
                eq("payment.exchange"),
                eq("payment.completed"),
                any(Message.class),
                any(CorrelationData.class)
        );
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(event.getPublishedAt()).isNotNull();
    }

    @Test
    @DisplayName("Should increment retry count when broker returns NACK")
    void shouldIncrementRetryWhenBrokerNacks() {
        OutboxEvent event = buildEvent(4L, "503", "payment.completed", 0);

        when(outboxEventRepository.findTop50ForUpdateSkipLocked(OutboxStatus.PENDING.name()))
                .thenReturn(List.of(event));
        doAnswer(invocation -> {
            CorrelationData cd = invocation.getArgument(3);
            cd.getFuture().complete(new CorrelationData.Confirm(false, "broker disk full"));
            return null;
        }).when(rabbitTemplate).send(
                eq("payment.exchange"),
                eq("payment.completed"),
                any(Message.class),
                any(CorrelationData.class)
        );

        outboxRelayService.publishPendingEvents();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(1);
        assertThat(event.getLastError()).contains("NACK");
    }

    @Test
    @DisplayName("Should increment retry count when message is returned as unroutable")
    void shouldIncrementRetryWhenMessageReturnedAsUnroutable() {
        OutboxEvent event = buildEvent(5L, "504", "missing.key", 0);

        when(outboxEventRepository.findTop50ForUpdateSkipLocked(OutboxStatus.PENDING.name()))
                .thenReturn(List.of(event));
        doAnswer(invocation -> {
            CorrelationData cd = invocation.getArgument(3);
            ReturnedMessage returned = new ReturnedMessage(
                    new Message(new byte[0], new MessageProperties()),
                    312,
                    "NO_ROUTE",
                    "payment.exchange",
                    "missing.key"
            );
            cd.setReturned(returned);
            cd.getFuture().complete(new CorrelationData.Confirm(true, null));
            return null;
        }).when(rabbitTemplate).send(
                eq("payment.exchange"),
                eq("missing.key"),
                any(Message.class),
                any(CorrelationData.class)
        );

        outboxRelayService.publishPendingEvents();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(1);
        assertThat(event.getLastError()).contains("NO_ROUTE");
    }

    @Test
    @DisplayName("publishPendingEvents must be @Transactional for FOR UPDATE SKIP LOCKED")
    void publishPendingEventsShouldBeTransactional() throws Exception {
        var method = OutboxRelayService.class.getMethod("publishPendingEvents");
        assertThat(method.getAnnotation(Transactional.class)).isNotNull();
    }

    private OutboxEvent buildEvent(Long id, String aggregateId, String routingKey, int retryCount) {
        return OutboxEvent.builder()
                .id(id)
                .aggregateType("Payment")
                .aggregateId(aggregateId)
                .eventType("PaymentCompletedEvent")
                .exchangeName("payment.exchange")
                .routingKey(routingKey)
                .payload("{\"paymentId\":" + aggregateId + "}")
                .status(OutboxStatus.PENDING)
                .retryCount(retryCount)
                .build();
    }
}