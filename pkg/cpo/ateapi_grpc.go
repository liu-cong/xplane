package cpo

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/liu-cong/xplane/pkg/ateapiv1"
	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

const (
	defaultATECAFile            = "/var/run/ate/ca.crt"
	ateGRPCRoundRobinServiceCfg = `{"loadBalancingConfig":[{"round_robin":{}}]}`
)

// ATEAPIGRPCConfig configures ATEAPIGRPCActorPlane (`--actor-backend=ateapi-grpc`).
type ATEAPIGRPCConfig struct {
	Endpoint        string
	Atespace        string
	CAFile          string
	ClientCertFile  string
	ClientKeyFile   string
	ServerName      string
	TokenFile       string
	WakeURLTemplate string
	HTTPClient      *http.Client
	Breaker         *policy.CircuitBreaker
	SuspendBreaker  *policy.CircuitBreaker
	ResumeBreaker   *policy.CircuitBreaker
	ControlHelper   controlHTTPHelper
	OnFailOpen      func()
	Timeout         time.Duration
	DialOptions     []grpc.DialOption
}

// ATEAPIGRPCActorPlane calls substrate.ateapi.v1.Control directly over gRPC
// with reloadable CA/mTLS credentials and per-call reloaded projected
// ServiceAccount JWT bearer tokens.
type ATEAPIGRPCActorPlane struct {
	endpoint        string
	atespace        string
	wakeURLTemplate string
	conn            *grpc.ClientConn
	client          ateapiv1.ControlClient
	suspendBreaker  *policy.CircuitBreaker
	resumeBreaker   *policy.CircuitBreaker
	ctrl            controlHTTPHelper
	onFailOpen      func()
	timeout         time.Duration
	closeOnce       sync.Once
}

// NewATEAPIGRPCActorPlane validates cfg, dials the ateapi gRPC server with TLS
// (CA verification + optional mTLS client certificate + per-call reloaded
// bearer token), and returns an ATEAPIGRPCActorPlane.
func NewATEAPIGRPCActorPlane(cfg ATEAPIGRPCConfig) (*ATEAPIGRPCActorPlane, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		endpoint = strings.TrimSpace(os.Getenv("ATE_API_ENDPOINT"))
	}
	if endpoint == "" {
		return nil, fmt.Errorf("%w: ateapi-grpc requires --ate-endpoint or ATE_API_ENDPOINT", protocol.ErrInvalidConfig)
	}
	if strings.ContainsAny(endpoint, " \t\r\n") {
		return nil, fmt.Errorf("%w: invalid ateapi-grpc endpoint %q", protocol.ErrInvalidConfig, endpoint)
	}
	lowerEP := strings.ToLower(endpoint)
	if strings.HasPrefix(lowerEP, "http://") || strings.HasPrefix(lowerEP, "https://") {
		return nil, fmt.Errorf("%w: ateapi-grpc endpoint %q must be host:port (or gRPC target), not an HTTP URL", protocol.ErrInvalidConfig, endpoint)
	}

	atespace := strings.TrimSpace(cfg.Atespace)
	if atespace == "" {
		atespace = "default"
	}
	if !validATEActorNameRE.MatchString(atespace) {
		return nil, fmt.Errorf("%w: invalid atespace %q", protocol.ErrInvalidConfig, cfg.Atespace)
	}

	wakeTpl := strings.TrimSpace(cfg.WakeURLTemplate)
	if wakeTpl != "" {
		probeURL := formatWakeURL(wakeTpl, atespace, "probe-actor")
		if err := protocol.ValidateHTTPURL(probeURL); err != nil {
			return nil, fmt.Errorf("%w: invalid wake_url_template %q: %v", protocol.ErrInvalidConfig, cfg.WakeURLTemplate, err)
		}
	}

	caFile := strings.TrimSpace(cfg.CAFile)
	if caFile == "" {
		caFile = strings.TrimSpace(os.Getenv("ATE_CA_FILE"))
	}
	if caFile == "" {
		if info, err := os.Stat(defaultATECAFile); err == nil && !info.IsDir() {
			caFile = defaultATECAFile
		}
	}
	if strings.ContainsAny(caFile, "\r\n") {
		return nil, fmt.Errorf("%w: invalid ATE CA file %q", protocol.ErrInvalidConfig, caFile)
	}

	clientCert := strings.TrimSpace(cfg.ClientCertFile)
	if clientCert == "" {
		clientCert = strings.TrimSpace(os.Getenv("ATE_CLIENT_CERT_FILE"))
	}
	clientKey := strings.TrimSpace(cfg.ClientKeyFile)
	if clientKey == "" {
		clientKey = strings.TrimSpace(os.Getenv("ATE_CLIENT_KEY_FILE"))
	}
	if (clientCert == "") != (clientKey == "") {
		return nil, fmt.Errorf("%w: ate-client-cert-file and ate-client-key-file must both be set", protocol.ErrInvalidConfig)
	}

	serverName := strings.TrimSpace(cfg.ServerName)
	if serverName == "" {
		serverName = strings.TrimSpace(os.Getenv("ATE_SERVER_NAME"))
	}
	if serverName == "" {
		serverName = extractGRPCServerName(endpoint)
	}
	if serverName == "" {
		return nil, fmt.Errorf("%w: ateapi-grpc requires a non-empty TLS server name (set --ate-server-name or include host in endpoint %q)", protocol.ErrInvalidConfig, endpoint)
	}

	tokenFile := strings.TrimSpace(cfg.TokenFile)
	if tokenFile == "" {
		tokenFile = strings.TrimSpace(os.Getenv("ATE_TOKEN_FILE"))
	}
	if tokenFile == "" {
		if info, err := os.Stat(defaultATETokenFile); err == nil && !info.IsDir() {
			tokenFile = defaultATETokenFile
		}
	}
	if strings.ContainsAny(tokenFile, "\r\n") {
		return nil, fmt.Errorf("%w: invalid ATE token file %q", protocol.ErrInvalidConfig, tokenFile)
	}

	tlsCfg, err := buildATEGRPCTLSConfig(caFile, clientCert, clientKey, serverName)
	if err != nil {
		return nil, err
	}

	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		grpc.WithDefaultServiceConfig(ateGRPCRoundRobinServiceCfg),
	}
	if tokenFile != "" {
		creds := fileBearerTokenCreds{path: tokenFile}
		if _, err := creds.readToken(); err != nil {
			return nil, fmt.Errorf("%w: %v", protocol.ErrInvalidConfig, err)
		}
		opts = append(opts, grpc.WithPerRPCCredentials(creds))
	}
	opts = append(opts, cfg.DialOptions...)

	conn, err := grpc.NewClient(endpoint, opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: dial ateapi-grpc %q: %v", protocol.ErrInvalidConfig, endpoint, err)
	}

	suspendBreaker := cfg.SuspendBreaker
	if suspendBreaker == nil {
		suspendBreaker = cfg.Breaker
	}
	resumeBreaker := cfg.ResumeBreaker
	if resumeBreaker == nil {
		resumeBreaker = cfg.Breaker
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	ctrl := cfg.ControlHelper
	if ctrl.client == nil {
		ctrl.client = httpClient
	}
	onFailOpen := cfg.OnFailOpen
	if onFailOpen == nil {
		onFailOpen = ctrl.onFailOpen
	}
	if ctrl.timeout == 0 {
		ctrl.timeout = cfg.Timeout
	}
	if ctrl.onFailOpen == nil {
		ctrl.onFailOpen = onFailOpen
	}
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = ctrl.timeout
	}

	return &ATEAPIGRPCActorPlane{
		endpoint:        endpoint,
		atespace:        atespace,
		wakeURLTemplate: wakeTpl,
		conn:            conn,
		client:          ateapiv1.NewControlClient(conn),
		suspendBreaker:  suspendBreaker,
		resumeBreaker:   resumeBreaker,
		ctrl:            ctrl,
		onFailOpen:      onFailOpen,
		timeout:         timeout,
	}, nil
}

// Close closes the underlying gRPC ClientConn cleanly.
func (p *ATEAPIGRPCActorPlane) Close() error {
	var closeErr error
	p.closeOnce.Do(func() {
		if p.conn != nil {
			closeErr = p.conn.Close()
		}
	})
	return closeErr
}

func buildATEGRPCTLSConfig(caFile, clientCert, clientKey, serverName string) (*tls.Config, error) {
	serverName = strings.TrimSpace(serverName)
	if serverName == "" {
		return nil, fmt.Errorf("%w: ateapi-grpc TLS server name must not be empty", protocol.ErrInvalidConfig)
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}

	if caFile != "" {
		if _, err := loadCertPoolFromFile(caFile); err != nil {
			return nil, fmt.Errorf("%w: load ATE CA file %q: %v", protocol.ErrInvalidConfig, caFile, err)
		}
		// Reload CA bundle on each TLS handshake so in-place CA rotations apply
		// without restarting xplane, while verifying the full certificate chain
		// and hostname strictly.
		tlsCfg.InsecureSkipVerify = true
		tlsCfg.VerifyConnection = func(cs tls.ConnectionState) error {
			pool, err := loadCertPoolFromFile(caFile)
			if err != nil {
				return err
			}
			if len(cs.PeerCertificates) == 0 {
				return errors.New("ateapi-grpc: server presented no TLS certificate")
			}
			dnsName := serverName
			if dnsName == "" {
				dnsName = strings.TrimSpace(cs.ServerName)
			}
			if dnsName == "" {
				return errors.New("ateapi-grpc: refusing TLS connection with empty server name")
			}
			intermediates := x509.NewCertPool()
			for _, cert := range cs.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			_, err = cs.PeerCertificates[0].Verify(x509.VerifyOptions{
				Roots:         pool,
				Intermediates: intermediates,
				DNSName:       dnsName,
			})
			return err
		}
	}

	if clientCert != "" && clientKey != "" {
		if _, err := tls.LoadX509KeyPair(clientCert, clientKey); err != nil {
			return nil, fmt.Errorf("%w: load ATE client certificate: %v", protocol.ErrInvalidConfig, err)
		}
		tlsCfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(clientCert, clientKey)
			if err != nil {
				return nil, err
			}
			return &cert, nil
		}
	}
	return tlsCfg, nil
}

func loadCertPoolFromFile(path string) (*x509.CertPool, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("CA file %q contains no valid PEM certificates", path)
	}
	return pool, nil
}

func extractGRPCServerName(endpoint string) string {
	target := strings.TrimSpace(endpoint)
	for _, scheme := range []string{"dns://", "passthrough://"} {
		if strings.HasPrefix(target, scheme) {
			rest := strings.TrimPrefix(target, scheme)
			idx := strings.IndexByte(rest, '/')
			if idx < 0 {
				return ""
			}
			target = rest[idx+1:]
			break
		}
	}
	target = strings.TrimSpace(target)
	if target == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(target); err == nil {
		return strings.TrimSpace(host)
	}
	if net.ParseIP(target) != nil {
		return target
	}
	if strings.ContainsAny(target, "/:") {
		return ""
	}
	return target
}

// fileBearerTokenCreds implements credentials.PerRPCCredentials by reading the
// projected Kubernetes ServiceAccount JWT from disk on every RPC so token
// rotations take effect immediately without caching stale credentials.
type fileBearerTokenCreds struct {
	path string
}

func (c fileBearerTokenCreds) readToken() (string, error) {
	raw, err := os.ReadFile(c.path)
	if err != nil {
		return "", fmt.Errorf("read ATE token file %q: %w", c.path, err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", fmt.Errorf("ATE token file %q is empty", c.path)
	}
	return tok, nil
}

func (c fileBearerTokenCreds) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	tok, err := c.readToken()
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

func (c fileBearerTokenCreds) RequireTransportSecurity() bool { return true }

func (p *ATEAPIGRPCActorPlane) invokeGuarded(
	ctx context.Context,
	cb *policy.CircuitBreaker,
	exemptResourceExhausted bool,
	fn func(context.Context) error,
) error {
	var gen uint64
	if cb != nil {
		var allowed bool
		allowed, gen = cb.Allow()
		if !allowed {
			if p.onFailOpen != nil {
				p.onFailOpen()
			}
			return protocol.ErrCircuitOpen
		}
	}

	callCtx := ctx
	var cancel context.CancelFunc
	if p.timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, p.timeout)
		defer cancel()
	}

	err := fn(callCtx)
	if err == nil {
		if cb != nil {
			cb.RecordSuccess(gen)
		}
		return nil
	}

	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		if cb != nil {
			cb.ReleaseProbe(gen)
		}
		return err
	}

	st, ok := status.FromError(err)
	if ok {
		switch st.Code() {
		case codes.Canceled:
			if ctx.Err() != nil {
				if cb != nil {
					cb.ReleaseProbe(gen)
				}
				return err
			}
		case codes.NotFound:
			if cb != nil {
				cb.ReleaseProbe(gen)
			}
			return fmt.Errorf("%w: %w", ErrActorGone, err)
		case codes.ResourceExhausted:
			wrapped := fmt.Errorf("%w: %w", ErrResourceExhausted, err)
			if exemptResourceExhausted {
				if cb != nil {
					cb.ReleaseProbe(gen)
				}
				return wrapped
			}
			if cb != nil {
				cb.RecordFailure(gen)
			}
			if p.onFailOpen != nil {
				p.onFailOpen()
			}
			return wrapped
		}
	}

	if cb != nil {
		cb.RecordFailure(gen)
	}
	if p.onFailOpen != nil {
		p.onFailOpen()
	}
	return err
}

// SuspendActor invokes substrate.ateapi.v1.Control/SuspendActor with
// DURABILITY_MODE_ASYNCHRONOUS guarded by suspendBreaker.
func (p *ATEAPIGRPCActorPlane) SuspendActor(ctx context.Context, actorID string, _ protocol.ActorActionRequest) error {
	as, name, err := splitATEActorRef(actorID, p.atespace)
	if err != nil {
		return err
	}
	return p.invokeGuarded(ctx, p.suspendBreaker, false, func(callCtx context.Context) error {
		_, rpcErr := p.client.SuspendActor(callCtx, &ateapiv1.SuspendActorRequest{
			Actor: &ateapiv1.ObjectRef{
				Atespace: as,
				Name:     name,
			},
			Options: &ateapiv1.SuspendOptions{
				Mode: ateapiv1.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
			},
		})
		return rpcErr
	})
}

// ResumeActor invokes substrate.ateapi.v1.Control/ResumeActor (or the optional
// HTTP wake URL template) guarded by resumeBreaker, exempting transient
// ResourceExhausted errors from tripping the breaker.
func (p *ATEAPIGRPCActorPlane) ResumeActor(ctx context.Context, actorID string, _ protocol.ActorActionRequest) error {
	as, name, err := splitATEActorRef(actorID, p.atespace)
	if err != nil {
		return err
	}
	if p.wakeURLTemplate != "" {
		// Never forward the ATE API bearer token to a separate wake-URL host.
		wakeURL := formatWakeURL(p.wakeURLTemplate, as, name)
		return p.ctrl.getStatus(ctx, p.resumeBreaker, wakeURL, map[string]string{"x-atespace": as})
	}
	return p.invokeGuarded(ctx, p.resumeBreaker, true, func(callCtx context.Context) error {
		_, rpcErr := p.client.ResumeActor(callCtx, &ateapiv1.ResumeActorRequest{
			Actor: &ateapiv1.ObjectRef{
				Atespace: as,
				Name:     name,
			},
		})
		return rpcErr
	})
}

func (p *ATEAPIGRPCActorPlane) SubmitTool(context.Context, []byte, http.Header, string, string) (UpstreamResponse, error) {
	return UpstreamResponse{}, fmt.Errorf("%w: /v1/tools/execute requires actor-backend=tool-executor", ErrUnsupportedOperation)
}

func (p *ATEAPIGRPCActorPlane) NotifySessionState(ctx context.Context, sessionID string, body []byte, _ http.Header, actorID string) (int, error) {
	if actorID == "" {
		return http.StatusOK, nil
	}
	var req protocol.SessionStateRequest
	if json.Unmarshal(body, &req) == nil && req.State == protocol.SessionStateOpen {
		if err := p.ResumeActor(ctx, actorID, protocol.ActorActionRequest{
			SessionID: sessionID,
			Reason:    "session_state_open",
			TurnIndex: req.TurnIndex,
		}); err != nil {
			return http.StatusBadGateway, err
		}
	}
	return http.StatusOK, nil
}

func (p *ATEAPIGRPCActorPlane) DeleteSession(context.Context, string, []byte) error {
	return nil
}

func (p *ATEAPIGRPCActorPlane) Signals(context.Context) (protocol.AutoscalerSignals, error) {
	return protocol.AutoscalerSignals{RecommendedActorWorkers: 1}, nil
}
