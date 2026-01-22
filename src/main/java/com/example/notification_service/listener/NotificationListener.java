package com.example.notification_service.listener;

import com.example.events_contract.events.DelicacyAnalyzedEvent;
import com.example.notification_service.websocket.NotificationHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.Exchange;
import org.springframework.amqp.rabbit.annotation.Queue;
import org.springframework.amqp.rabbit.annotation.QueueBinding;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);
    private final NotificationHandler notificationHandler;

    public NotificationListener(NotificationHandler notificationHandler) {
        this.notificationHandler = notificationHandler;
    }

    @RabbitListener(
            bindings = @QueueBinding(
                    value = @Queue(name = "q.notifications.browser", durable = "true"),
                    exchange = @Exchange(name = "delicacy-analytics-fanout", type = "fanout")
            )
    )
    public void handleUserRatedEvent(DelicacyAnalyzedEvent event) {
        log.info("Received event from RabbitMQ: {}", event);

        // Формируем сообщение для пользователя

        String userMessage = String.format(
                "{\"type\": \"ANALYTICS\", \"delicacyId\": %d, \"score\": %d, \"verdict\": \"%s\"}",
                event.delicacyId(), event.score(), event.verdict()
        );

        // Отправляем в браузер
        notificationHandler.broadcast(userMessage);
    }
}
