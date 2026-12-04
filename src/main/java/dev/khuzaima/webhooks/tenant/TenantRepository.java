package dev.khuzaima.webhooks.tenant;

import dev.khuzaima.webhooks.common.Rows;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class TenantRepository {

    private final JdbcClient jdbc;

    public TenantRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Tenant insert(UUID id, String name, String apiKeyHash) {
        return jdbc.sql("""
                        INSERT INTO tenants (id, name, api_key_hash)
                        VALUES (:id, :name, :apiKeyHash)
                        RETURNING id, name, created_at
                        """)
                .param("id", id)
                .param("name", name)
                .param("apiKeyHash", apiKeyHash)
                .query(TenantRepository::map)
                .single();
    }

    public Optional<Tenant> findByApiKeyHash(String apiKeyHash) {
        return jdbc.sql("SELECT id, name, created_at FROM tenants WHERE api_key_hash = :apiKeyHash")
                .param("apiKeyHash", apiKeyHash)
                .query(TenantRepository::map)
                .optional();
    }

    private static Tenant map(ResultSet rs, int rowNum) throws SQLException {
        return new Tenant(Rows.uuid(rs, "id"), rs.getString("name"), Rows.instant(rs, "created_at"));
    }
}
