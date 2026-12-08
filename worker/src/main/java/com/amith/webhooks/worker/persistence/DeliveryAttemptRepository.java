package com.amith.webhooks.worker.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * Spring Data JPA repository for the append-only {@code delivery_attempts} audit table.
 */
@Repository
public interface DeliveryAttemptRepository extends JpaRepository<DeliveryAttempt, Long> {

    /** Full delivery history for one event, ordered by attempt number. */
    List<DeliveryAttempt> findByEventIdOrderByAttemptNumberAsc(String eventId);

    /** Counts failed attempts via the explicit boolean column (including NULL status_code timeouts). */
    long countBySuccessFalse();
}
