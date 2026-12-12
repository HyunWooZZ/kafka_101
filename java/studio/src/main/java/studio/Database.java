package studio;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/** The lab database. */
public final class Database {
    private Database() {}

    /**
     * Connects to the lab database with a small connection pool. Every quest
     * run starts with an empty schema that contains only the tables the quest
     * describes, so create any extra tables you need at startup with
     * {@link #ensureSchema}.
     *
     * @param dsn a URL like {@link Lab#DSN}: postgres://user:password@host:port/database
     */
    public static HikariDataSource open(String dsn) {
        return new HikariDataSource(config(dsn));
    }

    static HikariConfig config(String dsn) {
        URI uri = URI.create(dsn);
        String[] user = uri.getUserInfo() == null ? new String[] {"", ""} : uri.getUserInfo().split(":", 2);
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://" + uri.getHost() + ":" + uri.getPort() + uri.getPath());
        config.setUsername(user[0]);
        config.setPassword(user.length > 1 ? user[1] : "");
        // Several instances share one PostgreSQL; keep each one's share small.
        config.setMaximumPoolSize(8);
        return config;
    }

    /**
     * Runs CREATE ... IF NOT EXISTS statements safely when several instances
     * start at the same moment. PostgreSQL can fail concurrent CREATE TABLE IF
     * NOT EXISTS with a unique violation on its own catalog, so the statements
     * run under an advisory lock, one instance at a time.
     */
    public static void ensureSchema(javax.sql.DataSource db, String... statements) throws SQLException {
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try (Statement st = c.createStatement()) {
                st.execute("SELECT pg_advisory_xact_lock(4242)");
                for (String sql : statements) {
                    st.execute(sql);
                }
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }
}
