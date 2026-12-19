package arena.risk;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.web.server.ResponseStatusException;

@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "risk.async", havingValue = "true", matchIfMissing = true)
class Messaging {
    static final String WORK = "risk.evaluate";
    static final String DEAD = "risk.failed";

    record Event(UUID id, int attempt, int maxAttempt) {}

    @Bean
    @ConditionalOnProperty(name = "risk.readiness-url")
    HealthIndicator riskEndpoint(RiskClient client, @Value("${risk.readiness-url}") String url) {
        return () -> client.isReady(url) ? Health.up().build() : Health.down().build();
    }

    @Bean
    NewTopic evaluationTopic(@Value("${risk.partitions:1}") int partitions) {
        return TopicBuilder.name(WORK).partitions(partitions).replicas(1).build();
    }

    @Bean
    DefaultErrorHandler retryInterruptedDecisions() {
        // Never advance the offset on an infrastructure failure, even after a long database outage.
        var handler = new DefaultErrorHandler(new FixedBackOff(1000, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.addNotRetryableExceptions(JsonProcessingException.class, ResponseStatusException.class);
        return handler;
    }

    @Bean
    NewTopic failedTopic() {
        return TopicBuilder.name(DEAD).partitions(1).replicas(1).build();
    }

    @Component
    @ConditionalOnProperty(name = "risk.async", havingValue = "true", matchIfMissing = true)
    static class Relay {
        private static final Logger LOG = LoggerFactory.getLogger(Relay.class);
        private final JdbcTemplate db;
        private final TransactionTemplate tx;
        private final KafkaTemplate<String, String> kafka;
        private final ObjectMapper json;
        private final int batchSize;
        private final NamedParameterJdbcTemplate named;
        private final MeterRegistry metrics;

        Relay(JdbcTemplate db, TransactionTemplate tx, KafkaTemplate<String, String> kafka, ObjectMapper json,
              @Value("${risk.outbox-batch-size:128}") int batchSize, MeterRegistry metrics) {
            if (batchSize < 1 || batchSize > 1000) {
                throw new IllegalArgumentException("Outbox batch size must be in [1, 1000]");
            }
            this.batchSize = batchSize;
            this.named = new NamedParameterJdbcTemplate(db);
            this.metrics = metrics;
            Gauge.builder("risk.outbox.depth", db,
                    jdbc -> jdbc.queryForObject("SELECT count(*) FROM risk_outbox", Long.class)).register(metrics);
            this.db = db;
            this.tx = tx;
            this.kafka = kafka;
            this.json = json;
        }

        @Scheduled(fixedDelayString = "${risk.outbox-interval-ms:15}")
        void publishReady() {
            try {
                for (int batch = 0; batch < 20; batch++) {
                    int sent = tx.execute(status -> publishBatch());
                    if (sent == 0) break;
                    metrics.counter("risk.outbox.published").increment(sent);
                    if (sent < batchSize) break;
                }
            } catch (IllegalStateException | DataAccessException | TransactionException error) {
                metrics.counter("risk.outbox.deferred").increment();
                LOG.warn("Outbox publication deferred: {}", error.getMessage());
            }
        }

        private int publishBatch() {
            var rows = db.query("""
                    SELECT seq, topic, transaction_id, attempt, max_attempt FROM risk_outbox
                    WHERE available_at <= now()
                    ORDER BY available_at, seq LIMIT ? FOR UPDATE SKIP LOCKED
                    """, (rs, row) -> new Message(rs.getLong(1), rs.getString(2),
                    new Event(rs.getObject(3, UUID.class), rs.getInt(4), rs.getInt(5))), batchSize);
            if (rows.isEmpty()) return 0;

            // On timeout or partial delivery, retain the entire batch. Acknowledged records
            // may be redelivered, so the consumer still guards each transaction and attempt.
            var pending = new ArrayList<CompletableFuture<?>>(rows.size());
            try {
                for (var message : rows) {
                    pending.add(kafka.send(message.topic(), message.event().id().toString(),
                            json.writeValueAsString(message.event())));
                }
                CompletableFuture.allOf(pending.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Publication interrupted", error);
            } catch (Exception error) {
                throw new IllegalStateException("Broker did not acknowledge publication", error);
            }
            var ids = rows.stream().map(Message::seq).toList();
            return named.update("DELETE FROM risk_outbox WHERE seq IN (:ids)", Map.of("ids", ids));
        }

        private record Message(long seq, String topic, Event event) {}
    }

    @Component
    @ConditionalOnProperty(name = "risk.async", havingValue = "true", matchIfMissing = true)
    static class Consumer {
        private final ObjectMapper json;
        private final Transactions transactions;

        Consumer(ObjectMapper json, Transactions transactions) {
            this.json = json;
            this.transactions = transactions;
        }

        @KafkaListener(id = "risk-worker", topics = WORK, concurrency = "${risk.workers:1}")
        void receive(String payload) throws JsonProcessingException {
            transactions.consume(json.readValue(payload, Event.class));
        }
    }
}

