package com.fastorder.notification.application.service;

import com.fastorder.notification.domain.model.Notification;
import com.fastorder.notification.domain.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional(readOnly = true)
public class NotificationService {

    private final NotificationRepository notificationRepository;

    @Autowired(required = false)
    private EmailService emailService;

    /**
     * Envía una notificación de forma idempotente.
     * Si idempotencyKey ya existe, el INSERT viola la constraint y la notificación
     * no se duplica. El caller debe manejar DataIntegrityViolationException.
     */
    @Transactional
    public void send(UUID orderId, UUID customerId, String eventType,
                     String eventId, String content) {
        String idempotencyKey = eventId + ":LOG";

        if (notificationRepository.existsByIdempotencyKey(idempotencyKey)) {
            log.debug("Notificación duplicada ignorada: idempotencyKey={}", idempotencyKey);
            return;
        }

        Notification notification = Notification.builder()
                .idempotencyKey(idempotencyKey)
                .orderId(orderId)
                .customerId(customerId)
                .eventType(eventType)
                .channel("LOG")
                .content(content)
                .build();

        notificationRepository.save(notification);

        log.info("NOTIFICACION [{}] customerId={} orderId={} msg={}",
                eventType, customerId, orderId, content);

        if (emailService != null) {
            emailService.send(customerId, orderId, eventType, content);
        }
    }

    public List<Notification> findByOrderId(UUID orderId) {
        return notificationRepository.findByOrderIdOrderBySentAtDesc(orderId);
    }

    public List<Notification> findByCustomerId(UUID customerId) {
        return notificationRepository.findByCustomerIdOrderBySentAtDesc(customerId);
    }
}
