package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/Khalid6468/nebulastore/internal/engine"
)

func main() {
	data := flag.String("data", "./data", "server data root")
	pool := flag.Int("pool", 128, "buffer pool size")
	flag.Parse()

	srv, err := engine.OpenServer(*data, *pool)
	if err != nil {
		fmt.Fprintf(os.Stderr, "NebulaStore failed to open: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("NebulaStore online — root=%s db=%s pool=%d\n", *data, srv.CurrentName, *pool)
	fmt.Println("Use cmd/nebulasql for the SQL REPL.")

	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
	fmt.Println("shutting down...")
	if err := srv.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close: %v\n", err)
		os.Exit(1)
	}
}
