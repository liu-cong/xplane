package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/liu-cong/xplane/pkg/protocol"
)

func TestGracefulShutdown_Readyz503AndCallbackDrain(t *testing.T) {
	t.Parallel()

	callbackCh := make(chan protocol.AsyncInferRequest, 1)
	inferSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req protocol.AsyncInferRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"accepted": true})
		callbackCh <- req
	}))
	defer inferSrv.Close()

	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer toolSrv.Close()

	cfg, err := parseFlags([]string{
		"--addr=127.0.0.1:0",
		"--admin-addr=127.0.0.1:0",
		"--infer-url=" + inferSrv.URL,
		"--tool-url=" + toolSrv.URL,
		"--shutdown-grace=3s",
	}, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}

	type addrs struct {
		data  string
		admin string
	}
	readyCh := make(chan addrs, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Note: we pass self-url dynamically after bind by wrapping a quick helper
	// using a pre-known local port? Even simpler: bind using the actual listener
	// address by posting the callback directly to http://<dataAddr>/internal/...
	// with self-url set to http://placeholder (which gets replaced by dataAddr below).
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- run(ctx, cfg, io.Discard, func(d, a string) {
			readyCh <- addrs{data: d, admin: a}
		})
	}()

	bound := <-readyCh
	dataBase := "http://" + bound.data
	adminBase := "http://" + bound.admin

	// 1. /readyz starts 200 OK.
	r0, err := http.Get(adminBase + "/readyz")
	if err != nil || r0.StatusCode != http.StatusOK {
		t.Fatalf("initial /readyz = %v, %v; want 200", r0, err)
	}
	_ = r0.Body.Close()

	// 2. Start an in-flight sync bridged request.
	syncDone := make(chan int, 1)
	syncBody := make(chan string, 1)
	go func() {
		resp, err := http.Post(dataBase+"/v1/chat/completions", "application/json", strings.NewReader(`{"session_id":"s-drain","model":"m","messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			syncDone <- 0
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		syncBody <- string(b)
		syncDone <- resp.StatusCode
	}()

	admitted := <-callbackCh

	// 3. Trigger graceful shutdown (simulating SIGTERM).
	cancel()

	// 4. /readyz must flip to 503 immediately while the server stays alive for callbacks.
	deadline := time.Now().Add(time.Second)
	for {
		r, err := http.Get(adminBase + "/readyz")
		if err == nil {
			code := r.StatusCode
			_ = r.Body.Close()
			if code == http.StatusServiceUnavailable {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("/readyz did not flip to 503 during drain")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 5. New client intake must be rejected with 503 while draining.
	rNew, err := http.Post(dataBase+"/v1/chat/completions", "application/json", strings.NewReader(`{"session_id":"s-new","messages":[]}`))
	if err != nil {
		t.Fatalf("intake during drain failed: %v", err)
	}
	_ = rNew.Body.Close()
	if rNew.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("new intake during drain status = %d, want 503", rNew.StatusCode)
	}

	// 6. Deliver the in-flight completion callback -> must succeed (200) and unblock the sync client!
	cbURL := strings.Replace(admitted.CallbackURL, "http://127.0.0.1:8080", dataBase, 1)
	wire := protocol.ResultMessage{
		ID:              admitted.RequestID,
		StatusCode:      http.StatusOK,
		Payload:         `{"id":"chatcmpl-1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"drained cleanly"},"finish_reason":"stop"}]}`,
		PayloadEncoding: "utf-8",
		ContentType:     "application/json",
	}
	wireBytes, _ := json.Marshal(wire)
	pushBytes, _ := json.Marshal(protocol.PubSubPushEnvelope{
		Message: protocol.PubSubPushMessage{Data: base64.StdEncoding.EncodeToString(wireBytes)},
	})
	cbResp, err := http.Post(cbURL, "application/json", bytes.NewReader(pushBytes))
	if err != nil || cbResp.StatusCode != http.StatusOK {
		t.Fatalf("callback during drain failed: err=%v resp=%v", err, cbResp)
	}
	_ = cbResp.Body.Close()

	if code := <-syncDone; code != http.StatusOK {
		t.Fatalf("in-flight sync request status = %d, want 200", code)
	}
	if body := <-syncBody; !strings.Contains(body, "drained cleanly") {
		t.Fatalf("in-flight sync body = %q, want drained cleanly", body)
	}

	// 7. Process must exit cleanly right after drain (well before shutdown-grace=3s).
	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("run() returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("run() did not exit promptly after waiters drained")
	}
}
