package com.ecommerce.payment.listener;
import java.util.Map;
import java.util.Locale;
import java.util.HashMap;
import java.util.Collections;
import java.nio.charset.StandardCharsets;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.handler.annotation.Headers;
import org.springframework.beans.factory.annotation.Autowired;
import io.micrometer.tracing.propagation.Propagator;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.Span;

import com.ecommerce.payment.config.RabbitMQConfig;
import com.ecommerce.payment.dto.event.OrderCreatedEvent;
import com.ecommerce.payment.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class OrderEventListener {

    private final PaymentService paymentService;
    private final Tracer tracer;
    private final Propagator propagator;

    public OrderEventListener(PaymentService paymentService) {
        this(paymentService, null, null);
    }

    @Autowired
    public OrderEventListener(PaymentService paymentService, Tracer tracer, Propagator propagator) {
        this.paymentService = paymentService;
        this.tracer = tracer;
        this.propagator = propagator;
    }

    public void handleOrderCreated(OrderCreatedEvent event) {
        handleOrderCreated(event, Collections.emptyMap());
    }

    @RabbitListener(queues = RabbitMQConfig.ORDER_CREATED_QUEUE)
    public void handleOrderCreated(
            @Payload OrderCreatedEvent event,
            @Headers Map<String, Object> headers) {
        Span consumerSpan = startConsumerSpan(headers);

        try (Tracer.SpanInScope ignored = (consumerSpan != null ? tracer.withSpan(consumerSpan) : null)) {
            log.info("Received OrderCreatedEvent from queue '{}': orderId={}, amount={}",
                    RabbitMQConfig.ORDER_CREATED_QUEUE, event.getOrderId(), event.getTotalAmount());

            paymentService.processOrderPayment(event);
        } catch (Exception ex) {
            if (consumerSpan != null) {
                consumerSpan.error(ex);
            }
            throw ex;
        } finally {
            if (consumerSpan != null) {
                consumerSpan.end();
            }
        }
    }

    private Span startConsumerSpan(Map<String, Object> headers) {
        if (tracer == null || propagator == null) {
            return null;
        }
        Map<String, String> carrier = extractHeaders(headers);
        boolean hasTraceHeader = carrier.containsKey("traceparent")
                || carrier.containsKey("b3")
                || carrier.containsKey("x-b3-traceid");
        Span.Builder spanBuilder = hasTraceHeader
                ? propagator.extract(carrier, Map::get)
                : tracer.spanBuilder();

        return spanBuilder
                .name("consume " + RabbitMQConfig.ORDER_CREATED_QUEUE)
                .kind(Span.Kind.CONSUMER)
                .tag("messaging.system", "rabbitmq")
                .tag("messaging.destination", RabbitMQConfig.ORDER_CREATED_QUEUE)
                .start();
    }

    private Map<String, String> extractHeaders(Map<String, Object> headers) {
        if (headers == null || headers.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> carrier = new HashMap<>();
        headers.forEach((key, value) -> {
            if (key != null && value != null) {
                String strValue = (value instanceof byte[] bytes)
                        ? new String(bytes, StandardCharsets.UTF_8)
                        : value.toString();
                carrier.put(key.toLowerCase(Locale.ROOT), strValue);
            }
        });
        return carrier;
    }
}