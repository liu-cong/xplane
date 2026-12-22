package cpo

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/liu-cong/xplane/pkg/ateapiv1"
	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

type fakeATEControlServer struct {
	ateapiv1.UnimplementedControlServer

	mu            sync.Mutex
	suspendReqs   []*ateapiv1.SuspendActorRequest
	resumeReqs    []*ateapiv1.ResumeActorRequest
	authHeaders   []string
	suspendStatus *status.Status
	resumeStatus  *status.Status
}

func (s *fakeATEControlServer) recordAuth(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	vals := md.Get("authorization")
	hdr := ""
	if len(vals) > 0 {
		hdr = vals[0]
	}
	s.authHeaders = append(s.authHeaders, hdr)
}

func (s *fakeATEControlServer) SuspendActor(ctx context.Context, req *ateapiv1.SuspendActorRequest) (*ateapiv1.SuspendActorResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordAuth(ctx)
	s.suspendReqs = append(s.suspendReqs, req)
	if s.suspendStatus != nil {
		return nil, s.suspendStatus.Err()
	}
	return &ateapiv1.SuspendActorResponse{
		Actor: &ateapiv1.Actor{
			Metadata: &ateapiv1.ResourceMetadata{
				Atespace: req.GetActor().GetAtespace(),
				Name:     req.GetActor().GetName(),
			},
		},
	}, nil
}

func (s *fakeATEControlServer) ResumeActor(ctx context.Context, req *ateapiv1.ResumeActorRequest) (*ateapiv1.ResumeActorResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordAuth(ctx)
	s.resumeReqs = append(s.resumeReqs, req)
	if s.resumeStatus != nil {
		return nil, s.resumeStatus.Err()
	}
	return &ateapiv1.ResumeActorResponse{
		Actor: &ateapiv1.Actor{
			Metadata: &ateapiv1.ResourceMetadata{
				Atespace: req.GetActor().GetAtespace(),
				Name:     req.GetActor().GetName(),
			},
		},
		Resumed: true,
	}, nil
}

func generateTestTLSArtifacts(t *testing.T, dir string) (caPath string, serverTLS tls.Certificate) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ate-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPath = filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatalf("write ca.crt: %v", err)
	}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		DNSNames:     []string{"localhost", "api.ate-system.svc"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caTmpl, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	srvCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER})
	srvKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER})
	serverTLS, err = tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return caPath, serverTLS
}

func TestATEAPIGRPCActorPlane_TLS_TokenRotation_And_ResourceExhausted(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	caPath, serverCert := generateTestTLSArtifacts(t, tmpDir)
	tokenPath := filepath.Join(tmpDir, "token")
	if err := os.WriteFile(tokenPath, []byte("jwt-token-v1\n"), 0o600); err != nil {
		t.Fatalf("write token v1: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	fakeSrv := &fakeATEControlServer{}
	grpcSrv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert},
	})))
	ateapiv1.RegisterControlServer(grpcSrv, fakeSrv)
	go func() {
		_ = grpcSrv.Serve(ln)
	}()
	defer grpcSrv.Stop()

	inferSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer inferSrv.Close()

	orch, err := New(Config{
		InferGatewayURL:   inferSrv.URL,
		InferMode:         InferModeDirectSync,
		ActorBackend:      ActorBackendATEAPIGRPC,
		ATEEndpoint:       ln.Addr().String(),
		ATECAFile:         caPath,
		ATETokenFile:      tokenPath,
		ATEServerName:     "api.ate-system.svc",
		Atespace:          "bench",
		KVBackend:         KVBackendSessionControl,
		SessionControlURL: inferSrv.URL,
		BreakerThreshold:  2,
		BreakerCooldown:   10 * time.Second,
		ControlTimeout:    3 * time.Second,
	})
	if err != nil {
		t.Fatalf("New with ateapi-grpc: %v", err)
	}
	defer orch.Close()

	ctx := context.Background()
	actionReq := protocol.ActorActionRequest{SessionID: "s-grpc", Reason: "test"}

	// 1. SuspendActor sends ObjectRef + ASYNCHRONOUS durability + Bearer token v1.
	if err := orch.actorPlane.SuspendActor(ctx, "actor-42", actionReq); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	fakeSrv.mu.Lock()
	if len(fakeSrv.suspendReqs) != 1 {
		fakeSrv.mu.Unlock()
		t.Fatalf("suspendReqs len = %d, want 1", len(fakeSrv.suspendReqs))
	}
	sReq := fakeSrv.suspendReqs[0]
	if sReq.GetActor().GetAtespace() != "bench" || sReq.GetActor().GetName() != "actor-42" {
		fakeSrv.mu.Unlock()
		t.Fatalf("SuspendActor actor ref = %+v, want bench/actor-42", sReq.GetActor())
	}
	if sReq.GetOptions().GetMode() != ateapiv1.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
		fakeSrv.mu.Unlock()
		t.Fatalf("SuspendActor mode = %v, want ASYNCHRONOUS", sReq.GetOptions().GetMode())
	}
	if gotAuth := fakeSrv.authHeaders[0]; gotAuth != "Bearer jwt-token-v1" {
		fakeSrv.mu.Unlock()
		t.Fatalf("SuspendActor auth header = %q, want Bearer jwt-token-v1", gotAuth)
	}
	fakeSrv.mu.Unlock()

	// 2. Rotate projected SA JWT on disk and verify ResumeActor picks up v2 immediately.
	if err := os.WriteFile(tokenPath, []byte("jwt-token-v2"), 0o600); err != nil {
		t.Fatalf("write token v2: %v", err)
	}
	if err := orch.actorPlane.ResumeActor(ctx, "custom-ns/actor-99", actionReq); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	fakeSrv.mu.Lock()
	if len(fakeSrv.resumeReqs) != 1 {
		fakeSrv.mu.Unlock()
		t.Fatalf("resumeReqs len = %d, want 1", len(fakeSrv.resumeReqs))
	}
	rReq := fakeSrv.resumeReqs[0]
	if rReq.GetActor().GetAtespace() != "custom-ns" || rReq.GetActor().GetName() != "actor-99" {
		fakeSrv.mu.Unlock()
		t.Fatalf("ResumeActor actor ref = %+v, want custom-ns/actor-99", rReq.GetActor())
	}
	if gotAuth := fakeSrv.authHeaders[1]; gotAuth != "Bearer jwt-token-v2" {
		fakeSrv.mu.Unlock()
		t.Fatalf("ResumeActor rotated auth header = %q, want Bearer jwt-token-v2", gotAuth)
	}
	fakeSrv.mu.Unlock()

	// 3. codes.ResourceExhausted on ResumeActor maps to ErrResourceExhausted and
	// NEVER trips resumeBreaker or suspendBreaker (even after 5x > threshold=2).
	fakeSrv.mu.Lock()
	fakeSrv.resumeStatus = status.New(codes.ResourceExhausted, "worker pool oversubscribed")
	fakeSrv.mu.Unlock()
	for i := 0; i < 5; i++ {
		err := orch.actorPlane.ResumeActor(ctx, "bench/actor-42", actionReq)
		if !errors.Is(err, ErrResourceExhausted) {
			t.Fatalf("ResumeActor ResourceExhausted #%d = %v, want ErrResourceExhausted", i, err)
		}
	}
	m := orch.Metrics()
	if m.ResumeBreaker.State != policy.CircuitClosed || m.ResumeBreaker.ConsecutiveFailures != 0 {
		t.Fatalf("ResourceExhausted tripped resumeBreaker: %+v", m.ResumeBreaker)
	}
	if m.SuspendBreaker.State != policy.CircuitClosed || m.SuspendBreaker.ConsecutiveFailures != 0 {
		t.Fatalf("ResourceExhausted affected suspendBreaker: %+v", m.SuspendBreaker)
	}

	// 4. codes.NotFound maps to ErrActorGone without tripping breakers.
	fakeSrv.mu.Lock()
	fakeSrv.suspendStatus = status.New(codes.NotFound, "actor not found")
	fakeSrv.mu.Unlock()
	if err := orch.actorPlane.SuspendActor(ctx, "bench/missing", actionReq); !errors.Is(err, ErrActorGone) {
		t.Fatalf("SuspendActor NotFound = %v, want ErrActorGone", err)
	}
	if m := orch.Metrics(); m.SuspendBreaker.State != policy.CircuitClosed {
		t.Fatalf("NotFound tripped suspendBreaker: %+v", m.SuspendBreaker)
	}

	// 5. codes.Unavailable on ResumeActor trips resumeBreaker independently while
	// SuspendActor continues succeeding via suspendBreaker.
	fakeSrv.mu.Lock()
	fakeSrv.suspendStatus = nil
	fakeSrv.resumeStatus = status.New(codes.Unavailable, "api server unavailable")
	fakeSrv.mu.Unlock()
	for i := 0; i < 2; i++ {
		if err := orch.actorPlane.ResumeActor(ctx, "bench/actor-42", actionReq); err == nil {
			t.Fatalf("ResumeActor Unavailable #%d unexpectedly succeeded", i)
		}
	}
	if err := orch.actorPlane.ResumeActor(ctx, "bench/actor-42", actionReq); !errors.Is(err, protocol.ErrCircuitOpen) {
		t.Fatalf("ResumeActor after open = %v, want ErrCircuitOpen", err)
	}
	if err := orch.actorPlane.SuspendActor(ctx, "bench/actor-42", actionReq); err != nil {
		t.Fatalf("SuspendActor failed while only resumeBreaker was open: %v", err)
	}
	m = orch.Metrics()
	if m.ResumeBreaker.State != policy.CircuitOpen || m.SuspendBreaker.State != policy.CircuitClosed {
		t.Fatalf("unexpected split breaker states: resume=%+v suspend=%+v", m.ResumeBreaker, m.SuspendBreaker)
	}
}

func TestATEAPIGRPCActorPlane_BoundaryValidation(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	caPath, _ := generateTestTLSArtifacts(t, tmpDir)
	badCAPath := filepath.Join(tmpDir, "bad-ca.crt")
	_ = os.WriteFile(badCAPath, []byte("not-a-pem"), 0o600)

	cases := []struct {
		name string
		cfg  ATEAPIGRPCConfig
	}{
		{name: "empty endpoint", cfg: ATEAPIGRPCConfig{CAFile: caPath}},
		{name: "http scheme endpoint", cfg: ATEAPIGRPCConfig{Endpoint: "http://127.0.0.1:8080", CAFile: caPath}},
		{name: "whitespace endpoint", cfg: ATEAPIGRPCConfig{Endpoint: "127.0.0.1:443 extra", CAFile: caPath}},
		{name: "invalid CA PEM", cfg: ATEAPIGRPCConfig{Endpoint: "127.0.0.1:443", CAFile: badCAPath}},
		{name: "missing CA file", cfg: ATEAPIGRPCConfig{Endpoint: "127.0.0.1:443", CAFile: filepath.Join(tmpDir, "nope.crt")}},
		{name: "missing token file", cfg: ATEAPIGRPCConfig{Endpoint: "127.0.0.1:443", CAFile: caPath, TokenFile: filepath.Join(tmpDir, "nope.tok")}},
		{name: "client cert without key", cfg: ATEAPIGRPCConfig{Endpoint: "127.0.0.1:443", CAFile: caPath, ClientCertFile: caPath}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := NewATEAPIGRPCActorPlane(tc.cfg); !errors.Is(err, protocol.ErrInvalidConfig) {
				t.Fatalf("NewATEAPIGRPCActorPlane(%s) err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}
