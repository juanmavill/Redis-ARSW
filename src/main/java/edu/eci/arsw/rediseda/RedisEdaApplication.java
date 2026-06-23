package edu.eci.arsw.rediseda;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessagesSummary;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;

@SpringBootApplication
public class RedisEdaApplication {

    private static final String AUDIT_GROUP = "auditoria-group";

    public static void main(String[] args) {
        System.setProperty("debug", "false");
        System.setProperty("spring.main.log-startup-info", "false");
        SpringApplication.run(RedisEdaApplication.class, args);
    }

    @Bean
    CommandLineRunner demo(
            StringRedisTemplate redis,
            @Value("${app.stream-key}") String streamKey,
            @Value("${app.audit-file}") String auditFile) {
        return args -> {
            System.out.println("Mini aplicacion: Redis Streams + eventos");

            prepararDemo(redis, streamKey, auditFile);

            publicarTransferencia(redis, streamKey, "evt-1001", "tr-987", "150000");
            consumirAuditoriaConAck(redis, streamKey, auditFile, "auditor-1");

            publicarTransferencia(redis, streamKey, "evt-1002", "tr-988", "250000");
            simularCaidaAntesDelAck(redis, streamKey, auditFile, "auditor-caido");

            mostrarPendientes(redis, streamKey);
            System.out.println("Fin de la simulacion.");
        };
    }

    private void prepararDemo(StringRedisTemplate redis, String streamKey, String auditFile) throws IOException {
        redis.delete(streamKey);
        Files.deleteIfExists(Path.of(auditFile));

        redis.opsForStream().add(streamKey, Map.of("tipo", "inicio"));
        redis.opsForStream().createGroup(streamKey, ReadOffset.latest(), "fraude-group");
        redis.opsForStream().createGroup(streamKey, ReadOffset.latest(), "notif-group");
        redis.opsForStream().createGroup(streamKey, ReadOffset.latest(), AUDIT_GROUP);

        System.out.println("Stream y grupos creados.");
    }

    private void publicarTransferencia(
            StringRedisTemplate redis,
            String streamKey,
            String eventId,
            String transferId,
            String amount) {
        Map<String, String> event = new LinkedHashMap<>();
        event.put("eventType", "TransferenciaCreada.v1");
        event.put("eventId", eventId);
        event.put("transferId", transferId);
        event.put("from", "cta-101");
        event.put("to", "cta-202");
        event.put("amount", amount);
        event.put("currency", "COP");
        event.put("createdAt", Instant.now().toString());

        var redisId = redis.opsForStream().add(streamKey, event);
        System.out.println("Publicado TransferenciaCreada: " + eventId + " redisId=" + redisId);
    }

    private void consumirAuditoriaConAck(
            StringRedisTemplate redis,
            String streamKey,
            String auditFile,
            String consumerName) throws IOException {
        List<MapRecord<String, Object, Object>> events = leerEvento(redis, streamKey, consumerName);
        if (events.isEmpty()) {
            System.out.println("Auditoria no encontro eventos nuevos.");
            return;
        }

        MapRecord<String, Object, Object> event = events.get(0);
        guardarAuditoria(auditFile, event);
        redis.opsForStream().acknowledge(streamKey, AUDIT_GROUP, event.getId());
        System.out.println("Auditoria guardo y confirmo con XACK: " + event.getId());
    }

    private void simularCaidaAntesDelAck(
            StringRedisTemplate redis,
            String streamKey,
            String auditFile,
            String consumerName) throws IOException {
        List<MapRecord<String, Object, Object>> events = leerEvento(redis, streamKey, consumerName);
        if (events.isEmpty()) {
            System.out.println("No hay evento para simular caida.");
            return;
        }

        MapRecord<String, Object, Object> event = events.get(0);
        guardarAuditoria(auditFile, event);
        System.out.println("Auditoria guardo el evento, pero el consumidor cae antes del XACK: " + event.getId());
    }

    private List<MapRecord<String, Object, Object>> leerEvento(
            StringRedisTemplate redis,
            String streamKey,
            String consumerName) {
        return redis.opsForStream().read(
                Consumer.from(AUDIT_GROUP, consumerName),
                StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                StreamOffset.create(streamKey, ReadOffset.lastConsumed()));
    }

    private void guardarAuditoria(String auditFile, MapRecord<String, Object, Object> event) throws IOException {
        Map<Object, Object> data = event.getValue();
        String line = "redisId=%s eventId=%s transferId=%s amount=%s%n".formatted(
                event.getId(),
                data.get("eventId"),
                data.get("transferId"),
                data.get("amount"));

        Path path = Path.of(auditFile);
        Files.createDirectories(path.toAbsolutePath().getParent());
        Files.writeString(path, line, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private void mostrarPendientes(StringRedisTemplate redis, String streamKey) {
        PendingMessagesSummary pending = redis.opsForStream().pending(streamKey, AUDIT_GROUP);
        System.out.println("Pendientes en auditoria-group: " + pending.getTotalPendingMessages());
    }
}
