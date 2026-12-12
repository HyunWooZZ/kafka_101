// schemacheck tells a CI job whether a proposed schema may merge: it asks
// Schema Registry whether the schema would be accepted under the subject's
// compatibility, without registering it.
//
//	schemacheck -subject game.events-value -schema proposals/p1-add-platform.avsc
//
// Exit code 0: the registry would accept it. Anything else: the build fails.
// `quest check L7-2` runs it against five cases.
//
// Rules: keep the flag names.
package main

import (
	"flag"
	"log"
	"os"

	"kafka101/pkg/studio"
)

func main() {
	var (
		registry = flag.String("registry", studio.RegistryURL, "Schema Registry URL")
		subject  = flag.String("subject", "game.events-value", "subject the schema would be registered under")
		file     = flag.String("schema", "", "path to the proposed .avsc file")
	)
	flag.Parse()
	log.SetFlags(0)

	text, err := os.ReadFile(*file)
	if err != nil {
		log.Fatal(err)
	}

	// TODO(L7-2): Ask the registry whether it would accept text under subject.
	// Questions: against which versions must it be checked: the latest, or
	// all that the subject's compatibility covers? What does the registry
	// answer for a subject that does not exist yet, and for a file that is
	// not a valid schema? Which of those may pass the build?
	// Tools: github.com/twmb/franz-go/pkg/sr (Client.CheckCompatibility).
	_, _, _ = registry, subject, text

	log.Printf("%s: looks fine", *file)
}
