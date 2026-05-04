package com.berat.notificationservice.event;

import java.time.Instant;

/**
 * Producer (user-service) tarafındaki record ile ALAN İSİMLERİ ve TİPLERİ aynı olmalı.
 * Paket farklı — bu yüzden application.yml'da spring.json.type.mapping kullandık.
 *
 * Production'da bu tür DTO'lar genelde paylaşılan "contracts" / "events" modülünde durur
 * (multi-module Maven projesi veya ayrı git repo + JitPack). Kopyalamak hızlı ama tehlikeli;
 * Cuma günü ticketing-project'e geçince paylaşılan modülü konuşacağız.
 */
public record UserCreatedEvent(
        Long userId,
        String fullName,
        String email,
        Instant occurredAt
) {}
