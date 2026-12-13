package com.ecommerce.payment.service;

import com.ecommerce.payment.config.RabbitMQConfig;
import com.ecommerce.payment.dto.event.OrderCreatedEvent;
import com.ecommerce.payment.entity.OutboxEvent;
import com.ecommerce.payment.entity.OutboxStatus;
import com.ecommerce.payment.entity.Payment;
import com.ecommerce.payment.entity.PaymentStatus;
import com.ecommerce.payment.repository.OutboxEventRepository;
import com.ecommerce.payment.repository.PaymentRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private PaymentService paymentService;

    @BeforeEach
    void setUp() {
        objectMapper.registerModule(new JavaTimeModule());
    }

    @Test
    @DisplayName("Should ignore duplicate OrderCreatedEvent for idempotency")
    void shouldIgnoreDuplicateOrderEvent() {
        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .orderId(101L)
                .userEmail("customer@example.com")
                .totalAmount(new BigDecimal("250.00"))
                .createdDate(LocalDateTime.now())
                .build();

        when(paymentRepository.existsByOrderId(101L)).thenReturn(true);

        paymentService.processOrderPayment(event);

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(outboxEventRepository);
    }

    @Test
    @DisplayName("Should complete payment and create PaymentCompletedEvent in outbox when amount is within limit")
    void shouldCompletePaymentAndSaveOutboxEvent() {
        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .orderId(102L)
                .userEmail("customer@example.com")
                .totalAmount(new BigDecimal("1500.00"))
                .createdDate(LocalDateTime.now())
                .build();

        when(paymentRepository.existsByOrderId(102L)).thenReturn(false);
        when(paymentRepository.save(any(Payment.class))).thenAnswer(invocation -> {
            Payment p = invocation.getArgument(0);
            p.setId(500L);
            return p;
        });

        paymentService.processOrderPayment(event);

        ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
        verify(paymentRepository).save(paymentCaptor.capture());
        Payment savedPayment = paymentCaptor.getValue();
        assertThat(savedPayment.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(savedPayment.getProviderReference()).startsWith("PAY-");

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        OutboxEvent savedOutbox = outboxCaptor.getValue();
        assertThat(savedOutbox.getAggregateType()).isEqualTo("Payment");
        assertThat(savedOutbox.getAggregateId()).isEqualTo("500");
        assertThat(savedOutbox.getEventType()).isEqualTo("PaymentCompletedEvent");
        assertThat(savedOutbox.getExchangeName()).isEqualTo(RabbitMQConfig.PAYMENT_EXCHANGE);
        assertThat(savedOutbox.getRoutingKey()).isEqualTo(RabbitMQConfig.PAYMENT_COMPLETED_ROUTING_KEY);
        assertThat(savedOutbox.getStatus()).isEqualTo(OutboxStatus.PENDING);
    }

    @Test
    @DisplayName("Should fail payment and emit compensation outbox event when amount exceeds max limit")
    void shouldFailPaymentWhenLimitExceeded() {
        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .orderId(103L)
                .userEmail("customer@example.com")
                .totalAmount(new BigDecimal("25000.00"))
                .createdDate(LocalDateTime.now())
                .build();

        when(paymentRepository.existsByOrderId(103L)).thenReturn(false);
        when(paymentRepository.save(any(Payment.class))).thenAnswer(invocation -> {
            Payment p = invocation.getArgument(0);
            p.setId(501L);
            return p;
        });

        paymentService.processOrderPayment(event);

        ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
        verify(paymentRepository).save(paymentCaptor.capture());
        Payment savedPayment = paymentCaptor.getValue();
        assertThat(savedPayment.getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(savedPayment.getFailureReason()).contains("limit exceeded");

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        OutboxEvent savedOutbox = outboxCaptor.getValue();
        assertThat(savedOutbox.getEventType()).isEqualTo("PaymentFailedEvent");
        assertThat(savedOutbox.getRoutingKey()).isEqualTo(RabbitMQConfig.PAYMENT_FAILED_ROUTING_KEY);
        assertThat(savedOutbox.getStatus()).isEqualTo(OutboxStatus.PENDING);
    }
}