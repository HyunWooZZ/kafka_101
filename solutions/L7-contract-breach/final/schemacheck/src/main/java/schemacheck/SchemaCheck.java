// Reference solution for L7-2 (Catch it before merge). Learners see this
// only after passing, to compare approaches; there is more than one correct
// answer.
package schemacheck;

import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import studio.Flags;
import studio.Lab;

public class SchemaCheck {
    static final String VERSION = null;

    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        String registry = flags.string("registry", Lab.REGISTRY_URL);
        String subject = flags.string("subject", "game.events-value"); // the subject the schema would be registered under
        String file = flags.string("schema", ""); // path to the proposed .avsc file

        String text = Files.readString(Path.of(file));

        RegisterSchemaRequest request = new RegisterSchemaRequest();
        request.setSchema(text);
        List<String> problems;
        try (RestService rest = new RestService(registry)) {
            // Version null is POST /compatibility/subjects/{s}/versions: the
            // registry checks every version the subject's compatibility covers
            // (all of them for a transitive mode). "latest" would check one.
            problems = rest.testCompatibility(request, subject, VERSION, false, true);
        } catch (RestClientException e) {
            if (e.getStatus() == 404) {
                // A new subject: there is nothing to be compatible with. The
                // registry would still refuse an invalid schema at registration,
                // so parse it here instead of passing blindly.
                try {
                    new Schema.Parser().parse(text);
                } catch (SchemaParseException pe) {
                    System.err.printf("%s: not a valid Avro schema: %s%n", file, pe.getMessage());
                    System.exit(1);
                }
                System.err.printf("%s: new subject %s, nothing to break%n", file, subject);
                return;
            }
            // An invalid schema (422) or anything else: the check did not say
            // yes, so the build must not pass.
            System.err.printf("%s: cannot check: %s%n", file, e.getMessage());
            System.exit(1);
            return;
        } catch (IOException e) {
            System.err.printf("%s: cannot reach the registry: %s%n", file, e.getMessage());
            System.exit(1);
            return;
        }
        if (!problems.isEmpty()) {
            System.err.printf("%s: incompatible with %s:%n", file, subject);
            problems.forEach(p -> System.err.println("  " + p));
            System.exit(1);
        }
        System.err.printf("%s: compatible with %s%n", file, subject);
    }
}
