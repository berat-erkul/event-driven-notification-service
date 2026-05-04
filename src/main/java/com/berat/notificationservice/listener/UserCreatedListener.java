package com.berat.notificationservice.listener;

import com.berat.notificationservice.event.UserCreatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class UserCreatedListener {

    /**
     * @KafkaListener Spring'in arka planda bir consumer thread'i ayağa kaldırmasını sağlar.
     * topics: hangi topic(ler)i dinleyeceğiz.
     * groupId: application.yml'daki group-id'yi override edebilir; burada yml'dakini kullanıyoruz.
     *
     * İmza şu üç parametreyi alıyor:
     *  - ConsumerRecord: ham mesajın TÜM metadata'sı (partition, offset, key, value, timestamp, headers)
     *  - Acknowledgment: manuel commit için. acknowledge() çağırmadan offset commit OLMAZ.
     *
     * Spring isterse sadece value alıp da çağırabilir (ConsumerRecord<String, UserCreatedEvent> yerine
     * direkt UserCreatedEvent), ama production'da metadata'ya erişmek için ConsumerRecord tercih edilir
     * (debug, partition-aware logging, idempotency için offset key'i, vs).
     */
    @KafkaListener(topics = "${app.kafka.topics.user-created}")
    public void onUserCreated(ConsumerRecord<String, UserCreatedEvent> record, Acknowledgment ack) {
        UserCreatedEvent event = record.value();

        try {
            log.info("[NOTIFY] received → partition={} offset={} key={} userId={} email={}",
                    record.partition(), record.offset(), record.key(),
                    event.userId(), event.email());

            // Burada gerçek bir mail gönderme servisi çağrılır (SES, Sendgrid, vs).
            // Şimdilik sadece simülasyon — Kafka mekaniğine odaklanıyoruz.
            // DLQ simülasyonu: email "fail" içeriyorsa hata at → 3 retry → DLT.
            if (event.email() != null && event.email().contains("fail")) {
                throw new RuntimeException("simulated downstream failure");
            }

            sendWelcomeEmail(event);

            // Mesajı başarıyla işledik → offset'i commit et.
            // Bu satır çağrılmadan önce crash olursa: rebalance'tan sonra aynı mesaj tekrar gelir
            // (at-least-once). Bu yüzden sendWelcomeEmail idempotent olmalı (Cumartesi konusu).
            ack.acknowledge();

        } catch (Exception e) {
            // ack.acknowledge() ÇAĞIRMIYORUZ → offset commit olmaz → mesaj rebalance/restart sonrası
            // tekrar gelir. Bu naive bir retry; production'da DefaultErrorHandler + DLQ kullanırız (Cmt).
            log.error("[NOTIFY] handler failed for offset={}: {}", record.offset(), e.getMessage(), e);
            throw e;  // Spring container hata olarak görsün, default error handler'a gitsin.
        }
    }

    private void sendWelcomeEmail(UserCreatedEvent event) {
        log.info("[NOTIFY] ✉  Welcome email sent to {} ({})", event.email(), event.fullName());
    }
}
