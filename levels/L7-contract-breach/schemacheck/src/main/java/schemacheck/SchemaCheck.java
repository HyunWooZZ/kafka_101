// SchemaCheck tells a CI job whether a proposed schema may merge: it asks
// Schema Registry whether the schema would be accepted under the subject's
// compatibility, without registering it.
//
//   schemacheck -subject game.events-value -schema proposals/p1-add-platform.avsc
//
// Exit code 0: the registry would accept it. Anything else: the build fails.
// `quest check L7-2` runs it against five cases.
//
// Rules: keep the flag names.
package schemacheck;

import java.nio.file.Files;
import java.nio.file.Path;
import studio.Flags;
import studio.Lab;

public class SchemaCheck {
    public static void main(String[] args) throws Exception {
        Flags flags = Flags.parse(args);
        String registry = flags.string("registry", Lab.REGISTRY_URL);
        String subject = flags.string("subject", "game.events-value"); // the subject the schema would be registered under
        String file = flags.string("schema", ""); // path to the proposed .avsc file

        String text = Files.readString(Path.of(file));

        // TODO(L7-2): Ask the registry whether it would accept text under subject.
        // Questions: against which versions must it be checked: the latest, or
        // all that the subject's compatibility covers? What does the registry
        // answer for a subject that does not exist yet, and for a file that is
        // not a valid schema? Which of those may pass the build?
        // Tools: the REST API (https://docs.confluent.io/platform/current/schema-registry/develop/api.html#compatibility),
        // for example through io.confluent.kafka.schemaregistry.client.rest.RestService.
        System.err.printf("%s: looks fine (%d bytes, registry %s, subject %s)%n", file, text.length(), registry, subject);
    }
}
