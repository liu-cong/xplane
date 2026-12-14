// Command xplane runs the Cross-Plane Orchestrator bridging asynchronous LLM
// inference gateways and asynchronous tool execution planes.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/liu-cong/xplane/pkg/cpo"
	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

type cliConfig struct {
	addr                 string
	adminAddr            string
	inferURL             string
	toolURL              string
	selfURL              string
	atespaces            string
	actorDomain          string
	callbackAllowlist    string
	callbackAllowCIDR    string
	callbackSecret       string
	maxBodyBytes         int64
	maxSessions          int
	idleTimeout          time.Duration
	idleRetention        time.Duration
	stopGrace            time.Duration
	callbackTTL          time.Duration
	reconcileInterval    time.Duration
	controlTimeout       time.Duration
	syncTimeout          time.Duration
	drainDelay           time.Duration
	shutdownGrace        time.Duration
	suspendThresholdMs   float64
	kvOffloadThresholdMs float64
	o1                   bool
	o2                   bool
	o3                   bool
	o4                   bool
	o5                   bool
	o6                   bool
}

func parseFlags(args []string, stderr io.Writer) (cliConfig, error) {
	fs := flag.NewFlagSet("xplane", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var cfg cliConfig
	fs.StringVar(&cfg.addr, "addr", ":8080", "Data-plane HTTP listen address")
	fs.StringVar(&cfg.adminAddr, "admin-addr", ":9090", "Admin-plane HTTP listen address (/healthz, /readyz, /v1alpha/*)")
	fs.StringVar(&cfg.inferURL, "infer-url", "http://127.0.0.1:8081", "Upstream async inference gateway base URL")
	fs.StringVar(&cfg.toolURL, "tool-url", "http://127.0.0.1:8082", "Upstream async tool executor base URL")
	fs.StringVar(&cfg.selfURL, "self-url", "http://127.0.0.1:8080", "Externally reachable base URL for xplane callbacks")
	fs.StringVar(&cfg.atespaces, "atespaces", "", "Comma-separated DNS-1123 allowlisted atespaces (empty disables allowlist)")
	fs.StringVar(&cfg.actorDomain, "actor-domain", "", "Optional Host subdomain suffix for <actor>.<atespace>.<actor-domain> fallback (empty disables Host fallback)")
	fs.StringVar(&cfg.callbackAllowlist, "callback-allowlist", "", "Comma-separated allowlisted callback host, host:port, or *.domain entries")
	fs.StringVar(&cfg.callbackAllowCIDR, "callback-allow-cidr", "", "Comma-separated IP CIDRs permitted for callback delivery at dial time (e.g. 10.0.0.0/8,172.16.0.0/12,192.168.0.0/16)")
	fs.StringVar(&cfg.callbackSecret, "callback-secret", "", "Shared secret authenticating fixed POST /v1/callbacks/pubsub-push requests (empty disables endpoint)")
	fs.Int64Var(&cfg.maxBodyBytes, "max-body-bytes", 4<<20, "Maximum HTTP request and upstream response body size in bytes")
	fs.IntVar(&cfg.maxSessions, "max-sessions", policy.DefaultMaxSessions, "Maximum tracked in-memory sessions (live traffic fails open untracked when full)")
	fs.DurationVar(&cfg.idleTimeout, "idle-timeout", 10*time.Minute, "Inactivity window before background idle sweep suspends actors and offloads KV to G3")
	fs.DurationVar(&cfg.idleRetention, "idle-retention", 1*time.Hour, "Retention period for idle/archived sessions before garbage collection")
	fs.DurationVar(&cfg.stopGrace, "stop-grace", 2*time.Second, "Dwell window after finish_reason=stop before suspending tool-executor actors")
	fs.DurationVar(&cfg.callbackTTL, "callback-ttl", 1*time.Hour, "TTL before evicting undelivered callback routes")
	fs.DurationVar(&cfg.reconcileInterval, "reconcile-interval", 5*time.Second, "Periodic interval for idle sweep, callback TTL eviction, and session GC")
	fs.DurationVar(&cfg.controlTimeout, "control-timeout", 2*time.Second, "Timeout for advisory cross-plane control RPCs (suspend, prewarm, KV offload/prefetch)")
	fs.DurationVar(&cfg.syncTimeout, "sync-timeout", 5*time.Minute, "Maximum wait duration for bridged synchronous requests")
	fs.DurationVar(&cfg.drainDelay, "drain-delay", 0, "Delay after marking /readyz 503 to let load balancers stop routing new traffic")
	fs.DurationVar(&cfg.shutdownGrace, "shutdown-grace", 25*time.Second, "Maximum time to drain in-flight sync waiters while keeping callbacks open before shutdown")
	fs.Float64Var(&cfg.suspendThresholdMs, "suspend-threshold-ms", protocol.DefaultSuspendThresholdMs, "Minimum 202 X-LLM-Wait-Estimate-Ms to trigger O1 actor suspend")
	fs.Float64Var(&cfg.kvOffloadThresholdMs, "kv-offload-threshold-ms", protocol.DefaultKVOffloadThresholdMs, "Minimum 202 X-Tool-Wait-Estimate-Ms to trigger O4 KV offload")
	fs.BoolVar(&cfg.o1, "o1-actor-suspend", true, "Enable O1: suspend stateful tool-executor actor on long LLM wait")
	fs.BoolVar(&cfg.o2, "o2-frame1-prewarm", true, "Enable O2: overlap actor wake via Frame-1 tool_call callback")
	fs.BoolVar(&cfg.o3, "o3-stateless-routing", true, "Enable O3: skip actor pre-warm when Frame-1 indicates a stateless tool")
	fs.BoolVar(&cfg.o4, "o4-kv-offload", true, "Enable O4: offload KV cache on long tool wait with proactive prefetch")
	fs.BoolVar(&cfg.o5, "o5-session-idle", true, "Enable O5: background idle sleep (suspend actor + offload KV to G3)")
	fs.BoolVar(&cfg.o6, "o6-session-kv-prewarm", true, "Enable O6: prefetch KV back to HBM on session reopen")

	if err := fs.Parse(args); err != nil {
		return cliConfig{}, err
	}
	return cfg, nil
}

func buildOrchestrator(cfg cliConfig) (*cpo.CrossPlaneOrchestrator, error) {
	var allowlist *protocol.AtespaceAllowlist
	if strings.TrimSpace(cfg.atespaces) != "" {
		var err error
		allowlist, err = protocol.NewAtespaceAllowlist(strings.Split(cfg.atespaces, ",")...)
		if err != nil {
			return nil, fmt.Errorf("invalid --atespaces: %w", err)
		}
	}

	var cbEntries []string
	if strings.TrimSpace(cfg.callbackAllowlist) != "" {
		cbEntries = strings.Split(cfg.callbackAllowlist, ",")
	}
	var cbCIDRs []string
	if strings.TrimSpace(cfg.callbackAllowCIDR) != "" {
		cbCIDRs = strings.Split(cfg.callbackAllowCIDR, ",")
	}
	cbPolicy, err := protocol.NewCallbackPolicyWithCIDRs(cbEntries, cbCIDRs, false)
	if err != nil {
		return nil, fmt.Errorf("invalid --callback-allowlist / --callback-allow-cidr: %w", err)
	}

	flags := policy.DefaultOptimizationFlags()
	flags.ActorSuspendOnLLMWait = cfg.o1
	flags.Frame1ToolPrewarm = cfg.o2
	flags.StatelessToolRouting = cfg.o3
	flags.KVOffloadOnToolWait = cfg.o4
	flags.SessionIdleSleep = cfg.o5
	flags.SessionInvokeKVPrewarm = cfg.o6
	flags.SuspendThresholdMs = cfg.suspendThresholdMs
	flags.KVOffloadThresholdMs = cfg.kvOffloadThresholdMs

	return cpo.New(cpo.Config{
		InferGatewayURL:   cfg.inferURL,
		ToolExecutorURL:   cfg.toolURL,
		SelfBaseURL:       cfg.selfURL,
		CallbackSecret:    cfg.callbackSecret,
		CallbackPolicy:    cbPolicy,
		ActorDomain:       cfg.actorDomain,
		MaxBodyBytes:      cfg.maxBodyBytes,
		Flags:             flags,
		Allowlist:         allowlist,
		MaxSessions:       cfg.maxSessions,
		StopGraceWindow:   cfg.stopGrace,
		IdleTimeout:       cfg.idleTimeout,
		IdleRetention:     cfg.idleRetention,
		CallbackTTL:       cfg.callbackTTL,
		ReconcileInterval: cfg.reconcileInterval,
		ControlTimeout:    cfg.controlTimeout,
		SyncTimeout:       cfg.syncTimeout,
	})
}

// newConnTracker tracks TCP connections in http.StateNew (accepted by the
// kernel/listener but not yet sent an HTTP request) so graceful shutdown can
// close unused connections immediately rather than blocking http.Server.Shutdown
// until its timeout expires.
type newConnTracker struct {
	mu       sync.Mutex
	closing  bool
	newConns map[net.Conn]struct{}
}

func newStateNewTracker() *newConnTracker {
	return &newConnTracker{newConns: make(map[net.Conn]struct{})}
}

func (t *newConnTracker) onConnState(c net.Conn, st http.ConnState) {
	t.mu.Lock()
	switch st {
	case http.StateNew:
		if t.closing {
			t.mu.Unlock()
			_ = c.Close()
			return
		}
		t.newConns[c] = struct{}{}
	default:
		delete(t.newConns, c)
	}
	t.mu.Unlock()
}

func (t *newConnTracker) closeUnused() {
	t.mu.Lock()
	t.closing = true
	toClose := make([]net.Conn, 0, len(t.newConns))
	for c := range t.newConns {
		toClose = append(toClose, c)
		delete(t.newConns, c)
	}
	t.mu.Unlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}

func run(ctx context.Context, cfg cliConfig, stdout io.Writer, onReady func(dataAddr, adminAddr string)) error {
	orch, err := buildOrchestrator(cfg)
	if err != nil {
		return err
	}
	defer orch.Close()

	dataLn, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return fmt.Errorf("listen data %s: %w", cfg.addr, err)
	}
	writeTimeout := cfg.syncTimeout + 30*time.Second
	if writeTimeout < 30*time.Second {
		writeTimeout = 30 * time.Second
	}
	dataConnTracker := newStateNewTracker()
	dataSrv := &http.Server{
		Handler:           orch.DataHandler(),
		ConnState:         dataConnTracker.onConnState,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       120 * time.Second,
	}

	var adminLn net.Listener
	var adminSrv *http.Server
	var adminConnTracker *newConnTracker
	adminBoundAddr := ""
	if strings.TrimSpace(cfg.adminAddr) != "" {
		adminLn, err = net.Listen("tcp", cfg.adminAddr)
		if err != nil {
			_ = dataLn.Close()
			return fmt.Errorf("listen admin %s: %w", cfg.adminAddr, err)
		}
		adminBoundAddr = adminLn.Addr().String()
		adminConnTracker = newStateNewTracker()
		adminSrv = &http.Server{
			Handler:           orch.AdminHandler(),
			ConnState:         adminConnTracker.onConnState,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
	}

	if onReady != nil {
		onReady(dataLn.Addr().String(), adminBoundAddr)
	}

	errCh := make(chan error, 2)
	go func() {
		fmt.Fprintf(stdout, "xplane data plane listening on %s (infer=%s tool=%s self=%s)\n", dataLn.Addr(), cfg.inferURL, cfg.toolURL, cfg.selfURL)
		if err := dataSrv.Serve(dataLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("data server: %w", err)
		}
	}()
	if adminSrv != nil {
		go func() {
			fmt.Fprintf(stdout, "xplane admin plane listening on %s\n", adminLn.Addr())
			if err := adminSrv.Serve(adminLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- fmt.Errorf("admin server: %w", err)
			}
		}()
	}

	select {
	case <-ctx.Done():
		fmt.Fprintln(stdout, "xplane draining: /readyz -> 503, rejecting new intake while callbacks stay open...")
	case srvErr := <-errCh:
		return srvErr
	}

	// Graceful shutdown sequence:
	// 1. Flip /readyz to 503 and reject new client intake while keeping
	//    callback endpoints open so in-flight sync waiters can complete.
	orch.BeginDrain()

	// 2. Optional propagation delay for kube-proxy / EndpointSlice updates.
	if cfg.drainDelay > 0 {
		time.Sleep(cfg.drainDelay)
	}

	// 3. Wait for in-flight sync waiters to finish (up to shutdownGrace) while
	//    the HTTP listener stays open for callbacks.
	grace := cfg.shutdownGrace
	if grace <= 0 {
		grace = 5 * time.Second
	}
	drainCtx, drainCancel := context.WithTimeout(context.Background(), grace)
	_ = orch.WaitSyncWaiters(drainCtx)
	drainCancel()

	// 4. Close any unused StateNew TCP connections so Shutdown returns promptly,
	//    then shut down HTTP servers and drain background goroutines cleanly.
	dataConnTracker.closeUnused()
	if adminConnTracker != nil {
		adminConnTracker.closeUnused()
	}
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = dataSrv.Shutdown(shutCtx)
	if adminSrv != nil {
		_ = adminSrv.Shutdown(shutCtx)
	}
	orch.Close()
	return nil
}

func main() {
	cfg, err := parseFlags(os.Args[1:], os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, os.Stdout, nil); err != nil {
		fmt.Fprintf(os.Stderr, "xplane fatal error: %v\n", err)
		os.Exit(1)
	}
}
