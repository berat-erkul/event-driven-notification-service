package com.berat.notificationservice.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
@Slf4j
public class KafkaConsumerConfig {

    /**
     * Retry tükenince mesajı <topic>.DLT'ye yollar. Aynı partition'a gönderiyoruz ki
     * key sırası DLT tarafında da korunsun (debug için kritik).
     */
    @Bean
    public DefaultErrorHandler errorHandler(KafkaOperations<String, Object> template) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                template,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition())
        );

        // 1s, 2s, 4s — sonra DLT. 3 deneme yeterli; transient hatayı atlatır, kalıcıyı tıkamaz.
        ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
        backOff.setMaxElapsedTime(10_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        // MANUAL_IMMEDIATE ack ile birlikte ŞART: DLT'ye yolladıktan sonra offset'i commit et,
        // yoksa rebalance/restart'ta aynı mesaj DLT'ye tekrar tekrar düşer.
        handler.setCommitRecovered(true);

        handler.setRetryListeners((rec, ex, attempt) ->
                log.warn("[NOTIFY] retry #{} for offset={} key={} cause={}",
                        attempt, rec.offset(), rec.key(), ex.getMessage()));

        return handler;
    }
}
