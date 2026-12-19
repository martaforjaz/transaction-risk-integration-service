package arena.risk;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Durable concurrency permits. Caller owns the transaction and the transaction UUID's row lock. */
@Component
class Admission {
    private final JdbcTemplate db;
    private final int limit;
    private final MeterRegistry metrics;

    Admission(JdbcTemplate db, @Value("${risk.max-pending:0}") int limit, MeterRegistry metrics) {
        if (limit < 0 || limit > 4096) {
            throw new IllegalArgumentException("risk.max-pending must be between 0 and 4096");
        }
        this.db = db;
        this.limit = limit;
        this.metrics = metrics;
        if (limit > 0) {
            Gauge.builder("risk.admission.inflight", db, jdbc -> jdbc.queryForObject(
                    "SELECT count(*) FROM risk_slots WHERE transaction_id IS NOT NULL", Long.class))
                    .register(metrics);
            Gauge.builder("risk.admission.limit", this, admission -> admission.limit).register(metrics);
        }
    }

    void claim(UUID id) {
        if (limit == 0) return;
        int acquired = db.update("""
                UPDATE risk_slots SET transaction_id = ?
                WHERE slot = (
                  SELECT slot FROM risk_slots WHERE slot <= ? AND transaction_id IS NULL
                  ORDER BY slot LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                """, id, limit);
        if (acquired == 0) {
            metrics.counter("risk.admission.rejected").increment();
            throw new Full();
        }
    }

    boolean holds(UUID id) {
        return limit > 0 && Boolean.TRUE.equals(db.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM risk_slots WHERE transaction_id = ?)", Boolean.class, id));
    }

    void release(UUID id) {
        if (limit > 0) {
            db.update("UPDATE risk_slots SET transaction_id = NULL WHERE transaction_id = ?", id);
        }
    }

    static final class Full extends RuntimeException {
        Full() {
            super("No evaluation slots available", null, false, false);
        }
    }
}
