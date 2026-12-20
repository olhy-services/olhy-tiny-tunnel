package client

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

// Concurrent publishers must reuse pooled connections instead of opening one
// per request (net/http keeps only 2 idle connections per host by default).
func TestDefaultClientReusesConnectionsUnderConcurrency(t *testing.T) {
	var opened atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"published":[{"partition":0,"offset":0,"deduped":false}]}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	c, err := New(Options{Address: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	const workers, perWorker = 16, 50
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < perWorker; k++ {
				if _, err := c.Publish(context.Background(), "t", PublishMessage{Value: []byte("x")}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()

	// Each worker may open its own connection; anything far above that means
	// connections are being thrown away after each request.
	if got := opened.Load(); got > 2*workers {
		t.Fatalf("opened %d connections for %d requests from %d workers; want at most %d", got, workers*perWorker, workers, 2*workers)
	}
}
