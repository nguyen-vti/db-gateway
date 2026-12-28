package main

import (
	"context"
	"flag"
	"github.com/nguyen-vti/db-gateway/internal/control"
	"github.com/nguyen-vti/db-gateway/internal/gateway"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("listen", "127.0.0.1:8080", "admin HTTP listen address")
	db := flag.String("db", "gateway.db", "SQLite config database")
	cert := flag.String("tls-cert", "", "optional admin TLS certificate")
	key := flag.String("tls-key", "", "optional admin TLS key")
	flag.Parse()
	token := os.Getenv("DB_GATEWAY_ADMIN_TOKEN")
	if len(token) < 16 {
		log.Fatal("Set DB_GATEWAY_ADMIN_TOKEN to at least 16 random characters")
	}
	if (*cert == "") != (*key == "") {
		log.Fatal("both TLS cert and key required")
	}
	g, e := gateway.OpenGateway(*db)
	if e != nil {
		log.Fatal(e)
	}
	defer g.Close()
	server := &http.Server{Addr: *addr, Handler: control.NewHandler(g, token), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 165 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(c)
	}()
	log.Printf("DB Gateway admin listening on %s", *addr)
	if *cert != "" {
		e = server.ListenAndServeTLS(*cert, *key)
	} else {
		e = server.ListenAndServe()
	}
	if e != nil && e != http.ErrServerClosed {
		log.Fatal(e)
	}
}
