package com.amith.webhooks.worker.persistence;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;

/**
 * Fails worker startup immediately if PostgreSQL is unreachable or invalid, rather than
 * accepting work and failing on the first delivery log insert.
 */
@Component
public class DatabaseStartupCheck {

    private static final Logger log = LoggerFactory.getLogger(DatabaseStartupCheck.class);

    private final DataSource dataSource;

    public DatabaseStartupCheck(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @PostConstruct
    void verifyConnection() {
        try (Connection connection = dataSource.getConnection()) {
            if (!connection.isValid(2)) {
                throw new IllegalStateException("Obtained a database connection, but it is not valid");
            }
            DatabaseMetaData meta = connection.getMetaData();
            log.info("Database reachable: {} {} at {}",
                    meta.getDatabaseProductName(),
                    meta.getDatabaseProductVersion(),
                    meta.getURL());
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Cannot reach the delivery-log database — refusing to start. Check "
                            + "POSTGRES_URL / POSTGRES_USER / POSTGRES_PASSWORD and that Postgres is running.",
                    e);
        }
    }
}
