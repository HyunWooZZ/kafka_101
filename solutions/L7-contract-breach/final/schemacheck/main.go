// Reference solution for L7-2 (Catch it before merge). Learners see this
// only after passing, to compare approaches; there is more than one correct
// answer.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/sr"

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
	reg, err := sr.NewClient(sr.URLs(*registry))
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Version -2 is POST /compatibility/subjects/{s}/versions: the registry
	// checks every version the subject's compatibility covers (all of them
	// for a transitive mode). "latest" would check one version only.
	res, err := reg.CheckCompatibility(sr.WithParams(ctx, sr.Verbose), *subject, -2,
		sr.Schema{Schema: string(text), Type: sr.TypeAvro})
	var re *sr.ResponseError
	switch {
	case errors.As(err, &re) && re.StatusCode == http.StatusNotFound:
		// A new subject: there is nothing to be compatible with. The
		// registry would still refuse an invalid schema at registration, so
		// parse it here instead of passing blindly.
		if _, err := avro.Parse(string(text)); err != nil {
			log.Fatalf("%s: not a valid Avro schema: %v", *file, err)
		}
		log.Printf("%s: new subject %s, nothing to break", *file, *subject)
		return
	case err != nil:
		// An invalid schema (422), the registry down, anything else: the
		// check did not say yes, so the build must not pass.
		log.Fatalf("%s: cannot check: %v", *file, err)
	case !res.Is:
		log.Printf("%s: incompatible with %s:", *file, *subject)
		for _, m := range res.Messages {
			log.Printf("  %s", m)
		}
		os.Exit(1)
	}
	log.Printf("%s: compatible with %s", *file, *subject)
}
