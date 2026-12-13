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
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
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
        OutboxEvent event = OutboxEvent.builder()
                .id(1L)
                .aggregateType("Payment")
                .aggregateId("500")
                .eventType("PaymentCompletedEvent")
                .exchangeName("payment.exchange")
                .routingKey("payment.completed")
                .payload("{\"paymentId\":500}")
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .build();

        when(outboxEventRepository.findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING))
                .thenReturn(List.of(event));

        outboxRelayService.publishPendingEvents();

        verify(rabbitTemplate).send(eq("payment.exchange"), eq("payment.completed"), any(Message.class));
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(event.getPublishedAt()).isNotNull();
        assertThat(event.getLastError()).isNull();
        verify(outboxEventRepository).save(event);
    }

    @Test
    @DisplayName("Should mark outbox event as FAILED after reaching max retry attempts")
    void shouldMarkEventFailedAfterMaxRetries() {
        OutboxEvent event = OutboxEvent.builder()
                .id(2L)
                .aggregateType("Payment")
                .aggregateId("501")
                .eventType("PaymentFailedEvent")
                .exchangeName("payment.exchange")
                .routingKey("payment.failed")
                .payload("{\"paymentId\":501}")
                .status(OutboxStatus.PENDING)
                .retryCount(4)
                .build();

        when(outboxEventRepository.findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING))
                .thenReturn(List.of(event));
        doThrow(new RuntimeException("RabbitMQ connection refused"))
                .when(rabbitTemplate).send(anyString(), anyString(), any(Message.class));

        outboxRelayService.publishPendingEvents();

        assertThat(event.getRetryCount()).isEqualTo(5);
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(event.getLastError()).contains("RabbitMQ connection refused");
        verify(outboxEventRepository).save(event);
    }
}