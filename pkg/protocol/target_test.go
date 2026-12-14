package protocol

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestParseTargetActorSpec_ValidAndAntiSmuggling(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		raw       string
		wantRef   ActorRef
		wantPort  int
		wantErrIs error
	}{
		{
			name:    "canonical atespace/actor",
			raw:     "team-a/sandbox-01",
			wantRef: ActorRef{Atespace: "team-a", Actor: "sandbox-01"},
		},
		{
			name:     "atespace/actor with port",
			raw:      "default/worker-9:8080",
			wantRef:  ActorRef{Atespace: "default", Actor: "worker-9"},
			wantPort: 8080,
		},
		{
			name:      "empty rejected",
			raw:       "   ",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "comma-joined smuggling rejected",
			raw:       "team-a/actor-1,team-b/actor-2",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "extra slash rejected",
			raw:       "team-a/actor-1/extra",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "uppercase DNS label rejected",
			raw:       "TeamA/actor-1",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "leading hyphen rejected",
			raw:       "-bad/actor-1",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "port zero rejected",
			raw:       "team-a/actor-1:0",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "port overflow rejected",
			raw:       "team-a/actor-1:70000",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "non-numeric port rejected",
			raw:       "team-a/actor-1:http",
			wantErrIs: ErrInvalidTargetActor,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseTargetActorSpec(tc.raw)
			if tc.wantErrIs != nil {
				if !errors.Is(err, tc.wantErrIs) {
					t.Fatalf("ParseTargetActorSpec(%q) error = %v, want errors.Is(_, %v)", tc.raw, err, tc.wantErrIs)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseTargetActorSpec(%q) unexpected error: %v", tc.raw, err)
			}
			if got.Ref != tc.wantRef || got.Port != tc.wantPort {
				t.Fatalf("ParseTargetActorSpec(%q) = %+v, want Ref=%+v Port=%d", tc.raw, got, tc.wantRef, tc.wantPort)
			}
		})
	}
}

func TestParseHostTargetActor_RejectsIPAndK8sSvc(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		host      string
		wantRef   ActorRef
		wantPort  int
		wantErrIs error
	}{
		{
			name:     "valid actor subdomain with port",
			host:     "actor-1.team-a.actors.resources.substrate.ate.dev:9090",
			wantRef:  ActorRef{Atespace: "team-a", Actor: "actor-1"},
			wantPort: 9090,
		},
		{
			name:    "valid short domain",
			host:    "box-2.default.actor.local",
			wantRef: ActorRef{Atespace: "default", Actor: "box-2"},
		},
		{
			name:      "ipv4 literal rejected",
			host:      "10.0.0.1:8080",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "ipv6 literal rejected",
			host:      "[::1]:8080",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "kubernetes svc short fqdn rejected",
			host:      "atenet-router.ate-system.svc:443",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "kubernetes svc.cluster.local rejected",
			host:      "xplane.xplane-system.svc.cluster.local:8080",
			wantErrIs: ErrInvalidTargetActor,
		},
		{
			name:      "too few labels rejected",
			host:      "actor.local",
			wantErrIs: ErrInvalidTargetActor,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseHostTargetActor(tc.host)
			if tc.wantErrIs != nil {
				if !errors.Is(err, tc.wantErrIs) {
					t.Fatalf("ParseHostTargetActor(%q) error = %v, want %v", tc.host, err, tc.wantErrIs)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseHostTargetActor(%q) unexpected error: %v", tc.host, err)
			}
			if got.Ref != tc.wantRef || got.Port != tc.wantPort {
				t.Fatalf("ParseHostTargetActor(%q) = %+v, want Ref=%+v Port=%d", tc.host, got, tc.wantRef, tc.wantPort)
			}
		})
	}
}

func TestResolveTargetActor_DuplicateHeaderSmuggling(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequest(http.MethodPost, "http://xplane.local/v1/tools/execute", nil)
	req.Header.Add(HeaderTargetActor, "team-a/actor-1")
	req.Header.Add(HeaderTargetActor, "team-b/actor-2")

	if _, err := ResolveTargetActor(req); !errors.Is(err, ErrDuplicateTargetActor) {
		t.Fatalf("ResolveTargetActor(duplicate headers) error = %v, want %v", err, ErrDuplicateTargetActor)
	}
}

func TestAtespaceAllowlist(t *testing.T) {
	t.Parallel()

	if _, err := NewAtespaceAllowlist(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty allowlist error = %v, want %v", err, ErrInvalidConfig)
	}
	if _, err := NewAtespaceAllowlist("INVALID_SPACE"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid label allowlist error = %v, want %v", err, ErrInvalidConfig)
	}

	al, err := NewAtespaceAllowlist("team-b", "team-a", "team-a")
	if err != nil {
		t.Fatalf("NewAtespaceAllowlist unexpected error: %v", err)
	}
	if got := al.Atespaces(); len(got) != 2 || got[0] != "team-a" || got[1] != "team-b" {
		t.Fatalf("Atespaces() = %v, want [team-a team-b]", got)
	}

	if err := al.CheckTarget(TargetActor{Ref: ActorRef{Atespace: "team-a", Actor: "box-1"}}); err != nil {
		t.Fatalf("CheckTarget allowed target failed: %v", err)
	}
	if err := al.CheckTarget(TargetActor{Ref: ActorRef{Atespace: "team-c", Actor: "box-1"}}); !errors.Is(err, ErrAtespaceDenied) {
		t.Fatalf("CheckTarget denied target error = %v, want %v", err, ErrAtespaceDenied)
	}
}

func TestCallbackPolicy_AntiSSRFAndAllowlist(t *testing.T) {
	t.Parallel()

	defaultPol, err := NewCallbackPolicy(nil, false)
	if err != nil {
		t.Fatalf("NewCallbackPolicy default: %v", err)
	}
	blocked := []string{
		"http://127.0.0.1:9090/v1alpha/sessions/v/bind",
		"http://localhost:9090/v1alpha/metrics",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.5:8080/cb",
		"http://[::1]:9090/cb",
	}
	for _, raw := range blocked {
		if _, err := defaultPol.ValidateURL(raw); !errors.Is(err, ErrCallbackDenied) {
			t.Fatalf("ValidateURL(%q) error = %v, want ErrCallbackDenied", raw, err)
		}
	}
	if _, err := defaultPol.ValidateURL("http://user:pass@callbacks.example.com/cb"); !errors.Is(err, ErrInvalidCallbackURL) {
		t.Fatalf("userinfo URL error = %v, want ErrInvalidCallbackURL", err)
	}
	if _, err := defaultPol.ValidateURL("https://callbacks.example.com/hook"); err != nil {
		t.Fatalf("public callback URL rejected: %v", err)
	}

	// Explicit allowlist allows exact host:port while rejecting other ports on loopback.
	scopedPol, err := NewCallbackPolicy([]string{"127.0.0.1:9999", "*.agents.internal"}, false)
	if err != nil {
		t.Fatalf("NewCallbackPolicy scoped: %v", err)
	}
	if _, err := scopedPol.ValidateURL("http://127.0.0.1:9999/done"); err != nil {
		t.Fatalf("allowlisted host:port rejected: %v", err)
	}
	if _, err := scopedPol.ValidateURL("http://127.0.0.1:9090/v1alpha/sessions/v/bind"); !errors.Is(err, ErrCallbackDenied) {
		t.Fatalf("non-allowlisted loopback port error = %v, want ErrCallbackDenied", err)
	}
	if _, err := scopedPol.ValidateURL("https://worker-1.agents.internal/cb"); err != nil {
		t.Fatalf("wildcard allowlisted host rejected: %v", err)
	}

	// N2: Host-only private IP allowlist entry (without port) is admitted at ValidateURL
	// matching Control, while loopback remains blocked without explicit IP:port or CIDR.
	privHostPol, err := NewCallbackPolicy([]string{"10.20.30.40"}, false)
	if err != nil {
		t.Fatalf("NewCallbackPolicy privHost: %v", err)
	}
	if _, err := privHostPol.ValidateURL("http://10.20.30.40:8080/cb"); err != nil {
		t.Fatalf("N2: allowlisted private IP host-only entry rejected at admission: %v", err)
	}

	// B1: Dial-time CIDR policy allows hostname resolving to loopback/private ONLY
	// when explicitly permitted by allowCIDRs; without CIDR, hostname resolving
	// to loopback fails at dial time while link-local stays hard-blocked.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	_, port, _ := splitHostPortForTest(srv.URL)

	denyLoopPol, err := NewCallbackPolicyWithCIDRs([]string{"localhost:" + port}, nil, false)
	if err != nil {
		t.Fatalf("NewCallbackPolicyWithCIDRs deny: %v", err)
	}
	// Dialing localhost:<port> without loopback CIDR must fail at dial time!
	if resp, err := denyLoopPol.NewHTTPClient(time.Second).Get("http://localhost:" + port); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected localhost dial without loopback CIDR to be blocked")
	}

	allowCIDRPol, err := NewCallbackPolicyWithCIDRs([]string{"localhost:" + port}, []string{"127.0.0.0/8", "::1/128"}, false)
	if err != nil {
		t.Fatalf("NewCallbackPolicyWithCIDRs allow: %v", err)
	}
	resp, err := allowCIDRPol.NewHTTPClient(time.Second).Get("http://localhost:" + port)
	if err != nil {
		t.Fatalf("expected localhost dial with explicit CIDR to succeed, got: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("localhost CIDR dial status = %d, want 200", resp.StatusCode)
	}
}

func splitHostPortForTest(rawURL string) (string, string, error) {
	u, err := NewCallbackPolicy(nil, true)
	_ = u
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		return "", "", err
	}
	return req.URL.Hostname(), req.URL.Port(), nil
}

func TestParseNonNegativeFloat_Strict(t *testing.T) {
	t.Parallel()

	if v, ok := ParseNonNegativeFloat("500.25"); !ok || v != 500.25 {
		t.Fatalf("ParseNonNegativeFloat(500.25) = (%v, %v), want (500.25, true)", v, ok)
	}
	if v, ok := ParseNonNegativeFloat("0"); !ok || v != 0 {
		t.Fatalf("ParseNonNegativeFloat(0) = (%v, %v), want (0, true)", v, ok)
	}
	for _, bad := range []string{"", " ", "500abc", "12 34", "-1", "NaN", "Inf", "+Inf"} {
		if v, ok := ParseNonNegativeFloat(bad); ok {
			t.Fatalf("ParseNonNegativeFloat(%q) = (%v, true), want false", bad, v)
		}
	}
}

func TestKVHintAndResultMessageDecode(t *testing.T) {
	t.Parallel()

	if !SessionStateOpen.CanTransitionTo(SessionStateIdle) {
		t.Fatal("open -> idle must be legal")
	}
	if SessionStateDelete.CanTransitionTo(SessionStateOpen) {
		t.Fatal("delete -> open must be illegal")
	}

	hint := KVHint{
		SessionID:   "sess-1",
		Action:      KVHintMove,
		SourceTier:  KVTierHBM,
		TargetTier:  KVTierDRAM,
		BlockHashes: []uint64{101, 202},
		Reason:      "tool_wait",
		Timestamp:   time.Now(),
	}
	if err := hint.Validate(); err != nil {
		t.Fatalf("valid KVHint failed validation: %v", err)
	}

	// Empty payload (e.g. DEADLINE_EXCEEDED) must decode cleanly with nil error.
	emptyRes := ResultMessage{ID: "r1", StatusCode: 0, ErrorCode: "DEADLINE_EXCEEDED"}
	body, err := emptyRes.DecodePayload()
	if err != nil || body != nil {
		t.Fatalf("empty ResultMessage.DecodePayload() = (%v, %v), want (nil, nil)", body, err)
	}
}
