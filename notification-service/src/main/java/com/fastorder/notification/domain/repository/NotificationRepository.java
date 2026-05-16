package com.fastorder.notification.domain.repository;

import com.fastorder.notification.domain.model.Notification;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface NotificationRepository extends JpaRepository<Notification, UUID> {

    Optional<Notification> findByIdempotencyKey(String idempotencyKey);

    boolean existsByIdempotencyKey(String idempotencyKey);

    List<Notification> findByOrderIdOrderBySentAtDesc(UUID orderId);

    List<Notification> findByCustomerIdOrderBySentAtDesc(UUID customerId);
}
