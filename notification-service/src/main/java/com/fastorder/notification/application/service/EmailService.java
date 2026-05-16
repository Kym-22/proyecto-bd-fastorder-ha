package com.fastorder.notification.application.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Envío de notificaciones por email vía SMTP.
 * Solo activo cuando {@code spring.mail.host} está configurado.
 *
 * En desarrollo local / Docker usa Mailhog (puerto 1025) como servidor SMTP fake.
 * UI de Mailhog disponible en http://localhost:8025.
 *
 * El destinatario usa el formato {@code customer-{customerId}@fastorder.local}
 * para que Mailhog muestre un buzón separado por cliente.
 */
@Service
@ConditionalOnProperty(name = "spring.mail.host")
@RequiredArgsConstructor
@Slf4j
public class EmailService {

    private final JavaMailSender mailSender;

    @Value("${notification.mail.from:no-reply@fastorder.local}")
    private String from;

    public void send(UUID customerId, UUID orderId, String eventType, String content) {
        String to = "customer-" + customerId + "@fastorder.local";
        try {
            SimpleMailMessage msg = new SimpleMailMessage();
            msg.setFrom(from);
            msg.setTo(to);
            msg.setSubject("[FastOrder] " + subjectFor(eventType));
            msg.setText(buildBody(orderId, content));
            mailSender.send(msg);
            log.info("Email enviado: to={} eventType={} orderId={}", to, eventType, orderId);
        } catch (Exception e) {
            log.warn("Fallo al enviar email (no bloqueante): to={} error={}", to, e.getMessage());
        }
    }

    private String subjectFor(String eventType) {
        return switch (eventType) {
            case "order.created"          -> "Pedido recibido";
            case "order.confirmed"        -> "Pedido confirmado ✓";
            case "order.cancelled"        -> "Pedido cancelado";
            case "order.ready"            -> "¡Tu pedido está listo!";
            case "kitchen.ticket.created" -> "Tu pedido está en preparación";
            case "kitchen.rejected"       -> "Pedido rechazado por cocina";
            default                       -> "Actualización de tu pedido";
        };
    }

    private String buildBody(UUID orderId, String content) {
        return """
                Hola,

                %s

                ID de pedido: %s

                Gracias por usar FastOrder.
                El equipo FastOrder
                """.formatted(content, orderId);
    }
}
