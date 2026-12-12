// loggen generates game events into Kafka, records every acknowledged record
// in a ledger, and exposes chaos dials over HTTP.
//
//	GET   /dials   current dials
//	PATCH /dials   merge a partial JSON object, e.g. {"hot_key_ratio": 0.8}
//	GET   /stats   generated / acked / failed / late_held counters
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"kafka101/internal/act2/schema"
	"kafka101/internal/chaos"
	"kafka101/internal/gen"
	"kafka101/internal/ledger"
	"kafka101/internal/sim"
	"kafka101/internal/sink"
)

func main() {
	var (
		brokers  = flag.String("brokers", "localhost:9092", "comma-separated bootstrap brokers")
		topic    = flag.String("topic", "game-events", "topic to produce to")
		sinkName = flag.String("sink", "kafka", "kafka | stdout | null")
		seed     = flag.Int64("seed", 42, "world seed")
		players  = flag.Int("players", 10000, "number of simulated players")
		servers  = flag.Int("servers", 8, "number of game servers")
		limit    = flag.Int64("limit", 0, "stop after this many events (0 = run until interrupted)")
		ledgerP  = flag.String("ledger", "ledger.csv", "ledger output path")
		httpAddr = flag.String("http", ":8090", "control API address (empty = disabled)")
		dialsArg = flag.String("dials", `{"rate":100,"schema_version":1}`, "initial dials as JSON")
		format   = flag.String("format", "json", "json | avro (Confluent wire format, schemas registered under <topic>-value)")
		registry = flag.String("registry", "http://localhost:30081", "Schema Registry URL, for -format avro")
	)
	flag.Parse()
	log.SetOutput(os.Stderr)

	var d chaos.Dials
	if err := json.Unmarshal([]byte(*dialsArg), &d); err != nil {
		log.Fatalf("parse -dials: %v", err)
	}
	board, err := chaos.NewBoard(d)
	if err != nil {
		log.Fatalf("invalid -dials: %v", err)
	}

	var s sink.Sink
	switch *sinkName {
	case "kafka":
		k, err := sink.NewKafka(strings.Split(*brokers, ","), *topic)
		if err != nil {
			log.Fatal(err)
		}
		s = k
	case "stdout":
		s = sink.NewStdout()
	case "null":
		s = &sink.Null{}
	default:
		log.Fatalf("unknown -sink %q", *sinkName)
	}

	lw, err := ledger.Open(*ledgerP)
	if err != nil {
		log.Fatal(err)
	}

	g := gen.New(sim.NewWorld(*seed, *players, *servers), board, s, lw)
	switch *format {
	case "json":
	case "avro":
		enc, err := schema.NewEncoder(*registry, schema.Subject(*topic))
		if err != nil {
			log.Fatal(err)
		}
		g.Encoding = enc
	default:
		log.Fatalf("unknown -format %q", *format)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var srv *http.Server
	if *httpAddr != "" {
		srv = &http.Server{Addr: *httpAddr, Handler: controlAPI(board, g)}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatalf("control API: %v", err)
			}
		}()
	}

	log.Printf("loggen: sink=%s seed=%d dials=%s", *sinkName, *seed, *dialsArg)
	start := time.Now()
	g.Run(ctx, *limit)

	if srv != nil {
		srv.Shutdown(context.Background())
	}
	if err := s.Close(); err != nil {
		log.Printf("sink close: %v", err)
	}
	if err := lw.Close(); err != nil {
		log.Printf("ledger close: %v", err)
	}
	st := g.Stats.View()
	log.Printf("loggen: done in %s generated=%d acked=%d failed=%d dropped_late=%d",
		time.Since(start).Round(time.Millisecond), st.Generated, st.Acked, st.Failed, st.LateHeld)
}

func controlAPI(board *chaos.Board, g *gen.Generator) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /dials", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, board.Get())
	})
	mux.HandleFunc("PATCH /dials", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		d, err := board.Patch(body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		log.Printf("dials changed: %s", body)
		writeJSON(w, http.StatusOK, d)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, g.Stats.View())
	})
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
