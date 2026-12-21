package com.ecommerce.payment.repository;

import com.ecommerce.payment.entity.OutboxEvent;
import com.ecommerce.payment.entity.OutboxStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    List<OutboxEvent> findTop50ByStatusOrderByCreatedAtAsc(OutboxStatus status);

    @Query(value = """
            SELECT * FROM outbox_events
            WHERE status = :status
            ORDER BY created_at ASC
            LIMIT 50
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> findTop50ForUpdateSkipLocked(@Param("status") String status);
}