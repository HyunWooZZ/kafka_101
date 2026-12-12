package studio;

/** Addresses of the lab's services, as seen from the Codespace. */
public final class Lab {
    /** The lab's PostgreSQL database (see k8s/postgres.yaml). quest passes it as -db. */
    public static final String DSN = "postgres://studio:studio@localhost:30432/studio";

    /** The lab's Schema Registry (see k8s/schema-registry.yaml). */
    public static final String REGISTRY_URL = "http://localhost:30081";

    private Lab() {}
}
