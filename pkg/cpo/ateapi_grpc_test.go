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
	"sync/atomic"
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

	// 3. codes.ResourceExhausted on ResumeActor maps to ErrResourceExhausted,
	// preserves the underlying gRPC status error via %w, and NEVER trips
	// resumeBreaker or suspendBreaker (even after 5x > threshold=2).
	fakeSrv.mu.Lock()
	fakeSrv.resumeStatus = status.New(codes.ResourceExhausted, "worker pool oversubscribed")
	fakeSrv.mu.Unlock()
	for i := 0; i < 5; i++ {
		err := orch.actorPlane.ResumeActor(ctx, "bench/actor-42", actionReq)
		if !errors.Is(err, ErrResourceExhausted) {
			t.Fatalf("ResumeActor ResourceExhausted #%d = %v, want ErrResourceExhausted", i, err)
		}
		if st, ok := status.FromError(err); !ok || st.Code() != codes.ResourceExhausted {
			t.Fatalf("ResumeActor status.FromError(%v) = (%v, %v), want codes.ResourceExhausted", err, st, ok)
		}
	}
	m := orch.Metrics()
	if m.ResumeBreaker.State != policy.CircuitClosed || m.ResumeBreaker.ConsecutiveFailures != 0 {
		t.Fatalf("ResourceExhausted tripped resumeBreaker: %+v", m.ResumeBreaker)
	}
	if m.SuspendBreaker.State != policy.CircuitClosed || m.SuspendBreaker.ConsecutiveFailures != 0 {
		t.Fatalf("ResourceExhausted affected suspendBreaker: %+v", m.SuspendBreaker)
	}

	// 4. codes.NotFound maps to ErrActorGone (preserving gRPC status) without tripping breakers.
	fakeSrv.mu.Lock()
	fakeSrv.suspendStatus = status.New(codes.NotFound, "actor not found")
	fakeSrv.mu.Unlock()
	if err := orch.actorPlane.SuspendActor(ctx, "bench/missing", actionReq); !errors.Is(err, ErrActorGone) {
		t.Fatalf("SuspendActor NotFound = %v, want ErrActorGone", err)
	} else if st, ok := status.FromError(err); !ok || st.Code() != codes.NotFound {
		t.Fatalf("SuspendActor status.FromError(%v) = (%v, %v), want codes.NotFound", err, st, ok)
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
		{name: "empty host port-only endpoint", cfg: ATEAPIGRPCConfig{Endpoint: ":443", CAFile: caPath}},
		{name: "empty host dns scheme", cfg: ATEAPIGRPCConfig{Endpoint: "dns:///", CAFile: caPath}},
		{name: "empty host passthrough scheme", cfg: ATEAPIGRPCConfig{Endpoint: "passthrough:///", CAFile: caPath}},
		{name: "empty host dns with authority", cfg: ATEAPIGRPCConfig{Endpoint: "dns://10.96.0.10:53/:443", CAFile: caPath}},
		{name: "dns authority without slash", cfg: ATEAPIGRPCConfig{Endpoint: "dns://authority", CAFile: caPath}},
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

func TestExtractGRPCServerName(t *testing.T) {
	t.Parallel()

	cases := []struct {
		endpoint string
		want     string
	}{
		{endpoint: "api.ate-system.svc:443", want: "api.ate-system.svc"},
		{endpoint: "127.0.0.1:50051", want: "127.0.0.1"},
		{endpoint: "[::1]:50051", want: "::1"},
		{endpoint: "dns:///api.ate-system.svc:443", want: "api.ate-system.svc"},
		{endpoint: "dns://10.96.0.10:53/api.ate-system.svc:443", want: "api.ate-system.svc"},
		{endpoint: "passthrough:///api.ate-system.svc:443", want: "api.ate-system.svc"},
		{endpoint: "passthrough://authority/api.ate-system.svc:443", want: "api.ate-system.svc"},
		{endpoint: ":443", want: ""},
		{endpoint: "dns:///", want: ""},
		{endpoint: "passthrough:///", want: ""},
		{endpoint: "dns://10.96.0.10:53/:443", want: ""},
		{endpoint: "dns://authority", want: ""},
	}
	for _, tc := range cases {
		if got := extractGRPCServerName(tc.endpoint); got != tc.want {
			t.Errorf("extractGRPCServerName(%q) = %q, want %q", tc.endpoint, got, tc.want)
		}
	}
}

func generateTestMTLSArtifacts(t *testing.T, dir string) (caPath string, caPool *x509.CertPool, serverTLS tls.Certificate, clientCertPath, clientKeyPath string) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ate-mtls-ca"},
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
	caPool = x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "api.ate-system.svc"},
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
	serverTLS, err = tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}),
	)
	if err != nil {
		t.Fatalf("server X509KeyPair: %v", err)
	}

	cliKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen client key: %v", err)
	}
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "xplane-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cliDER, err := x509.CreateCertificate(rand.Reader, cliTmpl, caTmpl, &cliKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create client cert: %v", err)
	}
	cliKeyDER, err := x509.MarshalECPrivateKey(cliKey)
	if err != nil {
		t.Fatalf("marshal client key: %v", err)
	}
	clientCertPath = filepath.Join(dir, "client.crt")
	clientKeyPath = filepath.Join(dir, "client.key")
	if err := os.WriteFile(clientCertPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cliDER}), 0o600); err != nil {
		t.Fatalf("write client.crt: %v", err)
	}
	if err := os.WriteFile(clientKeyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: cliKeyDER}), 0o600); err != nil {
		t.Fatalf("write client.key: %v", err)
	}
	return caPath, caPool, serverTLS, clientCertPath, clientKeyPath
}

func TestATEAPIGRPCActorPlane_TLSNegativeAndMTLS(t *testing.T) {
	t.Parallel()

	t.Run("RejectsUntrustedCA", func(t *testing.T) {
		t.Parallel()

		srvDir := t.TempDir()
		_, serverCert := generateTestTLSArtifacts(t, srvDir)
		otherCADir := t.TempDir()
		untrustedCAPath, _ := generateTestTLSArtifacts(t, otherCADir)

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
		go func() { _ = grpcSrv.Serve(ln) }()
		defer grpcSrv.Stop()

		plane, err := NewATEAPIGRPCActorPlane(ATEAPIGRPCConfig{
			Endpoint:   ln.Addr().String(),
			CAFile:     untrustedCAPath,
			ServerName: "api.ate-system.svc",
			Timeout:    2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewATEAPIGRPCActorPlane: %v", err)
		}
		defer plane.Close()

		if err := plane.SuspendActor(context.Background(), "default/a-1", protocol.ActorActionRequest{}); err == nil {
			t.Fatal("SuspendActor succeeded against untrusted CA, want TLS verification error")
		}
		fakeSrv.mu.Lock()
		defer fakeSrv.mu.Unlock()
		if len(fakeSrv.suspendReqs) != 0 {
			t.Fatalf("server received %d requests despite untrusted CA", len(fakeSrv.suspendReqs))
		}
	})

	t.Run("RejectsWrongServerName", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		caPath, serverCert := generateTestTLSArtifacts(t, dir)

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
		go func() { _ = grpcSrv.Serve(ln) }()
		defer grpcSrv.Stop()

		plane, err := NewATEAPIGRPCActorPlane(ATEAPIGRPCConfig{
			Endpoint:   ln.Addr().String(),
			CAFile:     caPath,
			ServerName: "wrong-host.invalid",
			Timeout:    2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewATEAPIGRPCActorPlane: %v", err)
		}
		defer plane.Close()

		if err := plane.SuspendActor(context.Background(), "default/a-1", protocol.ActorActionRequest{}); err == nil {
			t.Fatal("SuspendActor succeeded with mismatched ServerName, want TLS hostname verification error")
		}
		fakeSrv.mu.Lock()
		defer fakeSrv.mu.Unlock()
		if len(fakeSrv.suspendReqs) != 0 {
			t.Fatalf("server received %d requests despite wrong ServerName", len(fakeSrv.suspendReqs))
		}
	})

	t.Run("MTLSClientCertRequiredAndVerified", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		caPath, caPool, serverCert, clientCertPath, clientKeyPath := generateTestMTLSArtifacts(t, dir)

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer ln.Close()

		fakeSrv := &fakeATEControlServer{}
		grpcSrv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{serverCert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    caPool,
		})))
		ateapiv1.RegisterControlServer(grpcSrv, fakeSrv)
		go func() { _ = grpcSrv.Serve(ln) }()
		defer grpcSrv.Stop()

		// Without client cert -> must fail handshake.
		planeNoCert, err := NewATEAPIGRPCActorPlane(ATEAPIGRPCConfig{
			Endpoint:   ln.Addr().String(),
			CAFile:     caPath,
			ServerName: "api.ate-system.svc",
			Timeout:    2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewATEAPIGRPCActorPlane(no cert): %v", err)
		}
		defer planeNoCert.Close()
		if err := planeNoCert.SuspendActor(context.Background(), "default/a-no-cert", protocol.ActorActionRequest{}); err == nil {
			t.Fatal("SuspendActor without client cert succeeded against mTLS server")
		}

		// With valid client cert + key -> must succeed.
		planeMTLS, err := NewATEAPIGRPCActorPlane(ATEAPIGRPCConfig{
			Endpoint:       ln.Addr().String(),
			CAFile:         caPath,
			ClientCertFile: clientCertPath,
			ClientKeyFile:  clientKeyPath,
			ServerName:     "api.ate-system.svc",
			Timeout:        2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewATEAPIGRPCActorPlane(mTLS): %v", err)
		}
		defer planeMTLS.Close()

		if err := planeMTLS.SuspendActor(context.Background(), "default/a-mtls", protocol.ActorActionRequest{}); err != nil {
			t.Fatalf("mTLS SuspendActor failed: %v", err)
		}
		if err := planeMTLS.ResumeActor(context.Background(), "default/a-mtls", protocol.ActorActionRequest{}); err != nil {
			t.Fatalf("mTLS ResumeActor failed: %v", err)
		}
		fakeSrv.mu.Lock()
		defer fakeSrv.mu.Unlock()
		if len(fakeSrv.suspendReqs) != 1 || len(fakeSrv.resumeReqs) != 1 {
			t.Fatalf("mTLS RPC counts = (suspend=%d, resume=%d), want (1, 1)", len(fakeSrv.suspendReqs), len(fakeSrv.resumeReqs))
		}
	})
}

func TestATEAPIGRPCActorPlane_WakeURLTemplate_PropagatesTimeoutAndOnFailOpen(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caPath, _ := generateTestTLSArtifacts(t, dir)

	blockCh := make(chan struct{})
	defer close(blockCh)
	slowWakeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-blockCh:
		case <-r.Context().Done():
		}
	}))
	defer slowWakeSrv.Close()

	var failOpenCount atomic.Int32
	plane, err := NewATEAPIGRPCActorPlane(ATEAPIGRPCConfig{
		Endpoint:        "127.0.0.1:443",
		CAFile:          caPath,
		WakeURLTemplate: slowWakeSrv.URL + "/wake/%s/%s",
		Timeout:         80 * time.Millisecond,
		OnFailOpen: func() {
			failOpenCount.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewATEAPIGRPCActorPlane: %v", err)
	}
	defer plane.Close()

	start := time.Now()
	err = plane.ResumeActor(context.Background(), "bench/actor-1", protocol.ActorActionRequest{})
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ResumeActor wake timeout err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Fatalf("ResumeActor did not honor Timeout=80ms (took %v)", elapsed)
	}
	if got := failOpenCount.Load(); got != 1 {
		t.Fatalf("OnFailOpen calls = %d, want 1", got)
	}
}

func TestNew_ClosesATEAPIGRPCConnOnInitPlanesError(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caPath, _ := generateTestTLSArtifacts(t, dir)

	inferSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer inferSrv.Close()

	// Valid ateapi-grpc ActorPlane, invalid SessionControlURL triggers initPlanes error
	// after ATEAPIGRPCActorPlane was constructed.
	orch, err := New(Config{
		InferGatewayURL:   inferSrv.URL,
		InferMode:         InferModeDirectSync,
		ActorBackend:      ActorBackendATEAPIGRPC,
		ATEEndpoint:       "127.0.0.1:443",
		ATECAFile:         caPath,
		KVBackend:         KVBackendSessionControl,
		SessionControlURL: "://bad-url",
	})
	if !errors.Is(err, protocol.ErrInvalidConfig) {
		t.Fatalf("New with invalid SessionControlURL err = %v, want ErrInvalidConfig", err)
	}
	if orch != nil {
		orch.Close()
		t.Fatal("expected nil orchestrator on initPlanes failure")
	}
}
