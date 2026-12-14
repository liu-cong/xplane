package protocol

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// ActorRef is a validated <atespace>/<actor> identifier conforming to DNS-1123
// label rules.
type ActorRef struct {
	Atespace string `json:"atespace"`
	Actor    string `json:"actor"`
}

// String returns the canonical "<atespace>/<actor>" wire format.
func (a ActorRef) String() string {
	if a.Atespace == "" || a.Actor == "" {
		return ""
	}
	return a.Atespace + "/" + a.Actor
}

// TargetActor is a validated routing target resolved from Ate-Target-Actor or a
// fallback Host / :authority subdomain.
type TargetActor struct {
	Ref  ActorRef `json:"ref"`
	Port int      `json:"port,omitempty"`
}

// IsValidResourceName reports whether name is a valid DNS-1123 label: 1 to 63
// lowercase ASCII alphanumeric characters or '-', starting and ending with an
// alphanumeric character.
func IsValidResourceName(name string) bool {
	if len(name) == 0 || len(name) > 63 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			continue
		}
		if c == '-' && i > 0 && i < len(name)-1 {
			continue
		}
		return false
	}
	return true
}

func parseStrictPort(raw string) (int, error) {
	if raw == "" {
		return 0, errors.New("empty port")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("invalid port %q", raw)
		}
	}
	p, err := strconv.Atoi(raw)
	if err != nil || p < 1 || p > 65535 {
		return 0, fmt.Errorf("port %q out of range 1-65535", raw)
	}
	return p, nil
}

// ParseTargetActorSpec parses an Ate-Target-Actor value of the form
// "<atespace>/<actor>" or "<atespace>/<actor>:<port>". Comma-joined values,
// extra path slashes, invalid ports, and non-DNS-1123 segments are rejected to
// prevent header-smuggling attacks.
func ParseTargetActorSpec(raw string) (TargetActor, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return TargetActor{}, fmt.Errorf("%w: empty Ate-Target-Actor", ErrInvalidTargetActor)
	}
	if strings.Contains(trimmed, ",") {
		return TargetActor{}, fmt.Errorf("%w: %q: comma-joined actor targets are not allowed", ErrInvalidTargetActor, raw)
	}
	atespace, rest, ok := strings.Cut(trimmed, "/")
	if !ok || strings.Contains(rest, "/") {
		return TargetActor{}, fmt.Errorf("%w: %q: expected <atespace>/<actor>[:<port>]", ErrInvalidTargetActor, raw)
	}
	actor := rest
	var port int
	if actorPart, portPart, hasPort := strings.Cut(rest, ":"); hasPort {
		p, err := parseStrictPort(portPart)
		if err != nil {
			return TargetActor{}, fmt.Errorf("%w: %q: %v", ErrInvalidTargetActor, raw, err)
		}
		actor = actorPart
		port = p
	}
	if !IsValidResourceName(atespace) || !IsValidResourceName(actor) {
		return TargetActor{}, fmt.Errorf("%w: %q: segments must be valid DNS-1123 labels", ErrInvalidTargetActor, raw)
	}
	return TargetActor{
		Ref:  ActorRef{Atespace: atespace, Actor: actor},
		Port: port,
	}, nil
}

// ParseTargetActor parses a strict "<atespace>/<actor>" identifier without a
// port suffix.
func ParseTargetActor(raw string) (ActorRef, error) {
	target, err := ParseTargetActorSpec(raw)
	if err != nil {
		return ActorRef{}, err
	}
	if target.Port != 0 {
		return ActorRef{}, fmt.Errorf("%w: %q: unexpected port suffix", ErrInvalidTargetActor, raw)
	}
	return target.Ref, nil
}

// ParseHostTargetActor parses a fallback Host / :authority subdomain of the
// form "<actor>.<atespace>.<domain...>[:<port>]". IP literals and Kubernetes
// Service FQDNs (*.svc and *.svc.cluster.local) are strictly rejected.
func ParseHostTargetActor(rawHost string) (TargetActor, error) {
	trimmed := strings.TrimSpace(rawHost)
	if trimmed == "" {
		return TargetActor{}, fmt.Errorf("%w: empty Host authority", ErrInvalidTargetActor)
	}
	hostname := trimmed
	var port int
	if strings.Contains(trimmed, ":") {
		h, pStr, err := net.SplitHostPort(trimmed)
		if err != nil {
			return TargetActor{}, fmt.Errorf("%w: invalid Host authority %q: %v", ErrInvalidTargetActor, rawHost, err)
		}
		p, err := parseStrictPort(pStr)
		if err != nil {
			return TargetActor{}, fmt.Errorf("%w: invalid Host port in %q: %v", ErrInvalidTargetActor, rawHost, err)
		}
		hostname = h
		port = p
	}
	hostname = strings.TrimSuffix(strings.ToLower(hostname), ".")
	if hostname == "" || net.ParseIP(hostname) != nil {
		return TargetActor{}, fmt.Errorf("%w: Host %q is not an actor subdomain", ErrInvalidTargetActor, rawHost)
	}
	labels := strings.Split(hostname, ".")
	if len(labels) < 3 {
		return TargetActor{}, fmt.Errorf("%w: Host %q does not match <actor>.<atespace>.<domain>", ErrInvalidTargetActor, rawHost)
	}
	if labels[len(labels)-1] == "svc" ||
		(len(labels) >= 3 && labels[len(labels)-3] == "svc" && labels[len(labels)-2] == "cluster" && labels[len(labels)-1] == "local") {
		return TargetActor{}, fmt.Errorf("%w: Host %q is a Kubernetes service address, not an actor subdomain", ErrInvalidTargetActor, rawHost)
	}
	for _, lbl := range labels {
		if !IsValidResourceName(lbl) {
			return TargetActor{}, fmt.Errorf("%w: Host %q contains invalid DNS-1123 label %q", ErrInvalidTargetActor, rawHost, lbl)
		}
	}
	return TargetActor{
		Ref:  ActorRef{Atespace: labels[1], Actor: labels[0]},
		Port: port,
	}, nil
}

// ResolveTargetActor resolves the ingress target actor and optional port from r.
//
// Anti-smuggling rules:
//  1. Duplicate Ate-Target-Actor headers are rejected with ErrDuplicateTargetActor.
//  2. Comma-joined values and non-DNS-1123 labels are rejected with ErrInvalidTargetActor.
//  3. When Ate-Target-Actor is absent, Host / :authority subdomain fallback is
//     applied, rejecting IP literals and *.svc hostnames.
func ResolveTargetActor(r *http.Request) (TargetActor, error) {
	if r == nil {
		return TargetActor{}, fmt.Errorf("%w: nil HTTP request", ErrInvalidTargetActor)
	}
	vals := r.Header.Values(HeaderTargetActor)
	if len(vals) > 1 {
		return TargetActor{}, ErrDuplicateTargetActor
	}
	if len(vals) == 1 {
		target, err := ParseTargetActorSpec(vals[0])
		if err != nil {
			return TargetActor{}, err
		}
		if target.Port == 0 && r.Method == http.MethodConnect {
			authority := strings.TrimSpace(r.Host)
			if authority == "" && r.URL != nil {
				authority = strings.TrimSpace(r.URL.Host)
			}
			if strings.Contains(authority, ":") {
				_, pStr, err := net.SplitHostPort(authority)
				if err != nil {
					return TargetActor{}, fmt.Errorf("%w: invalid CONNECT authority %q: %v", ErrInvalidTargetActor, authority, err)
				}
				p, err := parseStrictPort(pStr)
				if err != nil {
					return TargetActor{}, fmt.Errorf("%w: invalid CONNECT port in %q: %v", ErrInvalidTargetActor, authority, err)
				}
				target.Port = p
			}
		}
		return target, nil
	}

	host := strings.TrimSpace(r.Host)
	if host == "" && r.URL != nil {
		host = strings.TrimSpace(r.URL.Host)
	}
	return ParseHostTargetActor(host)
}

// AtespaceAllowlist restricts cross-plane actor routing and lifecycle calls to
// an explicit, immutable set of validated DNS-1123 atespace names.
type AtespaceAllowlist struct {
	allowed map[string]struct{}
}

// NewAtespaceAllowlist builds an immutable AtespaceAllowlist from one or more
// DNS-1123 atespace labels. Empty entries are ignored; invalid labels or an
// empty final set return ErrInvalidConfig.
func NewAtespaceAllowlist(atespaces ...string) (*AtespaceAllowlist, error) {
	allowed := make(map[string]struct{}, len(atespaces))
	for _, raw := range atespaces {
		as := strings.TrimSpace(raw)
		if as == "" {
			continue
		}
		if !IsValidResourceName(as) {
			return nil, fmt.Errorf("%w: invalid atespace DNS-1123 label %q", ErrInvalidConfig, as)
		}
		allowed[as] = struct{}{}
	}
	if len(allowed) == 0 {
		return nil, fmt.Errorf("%w: atespace allowlist requires at least one valid atespace", ErrInvalidConfig)
	}
	return &AtespaceAllowlist{allowed: allowed}, nil
}

// Allows reports whether atespace is permitted by this allowlist.
// A nil allowlist permits all valid atespaces.
func (a *AtespaceAllowlist) Allows(atespace string) bool {
	if a == nil {
		return true
	}
	_, ok := a.allowed[atespace]
	return ok
}

// CheckTarget verifies that target's atespace is permitted by the allowlist.
func (a *AtespaceAllowlist) CheckTarget(target TargetActor) error {
	if !a.Allows(target.Ref.Atespace) {
		return fmt.Errorf("%w: %q", ErrAtespaceDenied, target.Ref.Atespace)
	}
	return nil
}

// Atespaces returns a sorted copy of the allowlisted atespace names.
func (a *AtespaceAllowlist) Atespaces() []string {
	if a == nil {
		return nil
	}
	out := make([]string, 0, len(a.allowed))
	for k := range a.allowed {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// CallbackPolicy validates client-supplied callback URLs and enforces dial-time
// anti-SSRF IP filtering so callbacks cannot reach loopback, link-local, cloud
// metadata, or unapproved private targets (such as xplane's own --admin-addr).
type CallbackPolicy struct {
	exactHosts      map[string]struct{} // lowercase "host" or "host:port"
	wildcardSuffix  []string            // lowercase ".example.com"
	allowCIDRs      []netip.Prefix
	allowPrivateIPs bool
}

// NewCallbackPolicy constructs a CallbackPolicy with no explicit CIDR overrides.
func NewCallbackPolicy(entries []string, allowPrivateIPs bool) (*CallbackPolicy, error) {
	return NewCallbackPolicyWithCIDRs(entries, nil, allowPrivateIPs)
}

// NewCallbackPolicyWithCIDRs constructs a CallbackPolicy from allowlist entries
// and optional allowed IP CIDRs (for example Kubernetes Pod/Service CIDRs such
// as 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16).
//
// Entries may be exact hostnames ("callbacks.example.com"), exact host:port
// ("127.0.0.1:9999"), or wildcard domain suffixes ("*.agents.svc.cluster.local").
// Loopback and link-local/metadata IPs are always blocked at dial time unless
// explicitly matched by an allowlisted IP:port entry, an entry in allowCIDRs,
// or allowPrivateIPs=true. Allowlisted DNS hostnames may resolve to RFC1918/ULA
// private cluster IPs while still blocking loopback and link-local ranges.
func NewCallbackPolicyWithCIDRs(entries []string, cidrs []string, allowPrivateIPs bool) (*CallbackPolicy, error) {
	cp := &CallbackPolicy{
		exactHosts:      make(map[string]struct{}),
		allowPrivateIPs: allowPrivateIPs,
	}
	for _, raw := range entries {
		e := strings.ToLower(strings.TrimSpace(raw))
		if e == "" {
			continue
		}
		if strings.Contains(e, "://") || strings.Contains(e, "/") {
			return nil, fmt.Errorf("%w: callback allowlist entry %q must be host, host:port, or *.domain", ErrInvalidConfig, raw)
		}
		if strings.HasPrefix(e, "*.") {
			suffix := e[1:] // ".domain"
			if len(suffix) < 3 || strings.Contains(suffix, "*") {
				return nil, fmt.Errorf("%w: invalid wildcard callback allowlist entry %q", ErrInvalidConfig, raw)
			}
			cp.wildcardSuffix = append(cp.wildcardSuffix, suffix)
			continue
		}
		cp.exactHosts[e] = struct{}{}
	}
	for _, rawCIDR := range cidrs {
		c := strings.TrimSpace(rawCIDR)
		if c == "" {
			continue
		}
		pfx, err := netip.ParsePrefix(c)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid callback CIDR %q: %v", ErrInvalidConfig, rawCIDR, err)
		}
		cp.allowCIDRs = append(cp.allowCIDRs, pfx.Masked())
	}
	return cp, nil
}

// HasAllowlist reports whether an explicit host allowlist was configured.
func (cp *CallbackPolicy) HasAllowlist() bool {
	return cp != nil && (len(cp.exactHosts) > 0 || len(cp.wildcardSuffix) > 0)
}

func (cp *CallbackPolicy) ipInAllowedCIDRs(ip net.IP) bool {
	if cp == nil || len(cp.allowCIDRs) == 0 || ip == nil {
		return false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	addr = addr.Unmap()
	for _, pfx := range cp.allowCIDRs {
		if pfx.Contains(addr) {
			return true
		}
	}
	return false
}

func (cp *CallbackPolicy) hostMatchesAllowlist(host, hostname string) bool {
	if !cp.HasAllowlist() {
		return true
	}
	host = strings.ToLower(host)
	hostname = strings.ToLower(hostname)
	if _, ok := cp.exactHosts[host]; ok {
		return true
	}
	if _, ok := cp.exactHosts[hostname]; ok {
		return true
	}
	for _, suffix := range cp.wildcardSuffix {
		if strings.HasSuffix(hostname, suffix) && len(hostname) > len(suffix) {
			return true
		}
	}
	return false
}

// IsBlockedIP reports whether ip falls in loopback, link-local, private
// RFC1918/ULA, multicast, or unspecified ranges.
func IsBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return true
	}
	addr = addr.Unmap()
	return addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified()
}

// IsHardBlockedIP reports whether ip falls in loopback, link-local/metadata,
// multicast, or unspecified ranges (never exempted merely by hostname allowlist).
func IsHardBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return true
	}
	addr = addr.Unmap()
	return addr.IsLoopback() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified()
}

// ValidateURL validates raw as a safe callback URL under cp.
func (cp *CallbackPolicy) ValidateURL(raw string) (*url.URL, error) {
	if err := ValidateHTTPURL(raw); err != nil {
		return nil, err
	}
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, fmt.Errorf("%w: %q", ErrInvalidCallbackURL, raw)
	}
	host := strings.ToLower(parsed.Host)
	hostname := strings.ToLower(parsed.Hostname())

	if cp.HasAllowlist() {
		if !cp.hostMatchesAllowlist(host, hostname) {
			return nil, fmt.Errorf("%w: host %q is not in callback allowlist", ErrCallbackDenied, parsed.Host)
		}
		if _, exactHostPort := cp.exactHosts[host]; exactHostPort {
			return parsed, nil
		}
		// Match dial-time Control semantics: an explicitly allowlisted private
		// RFC1918/ULA IP (host-only entry) is admitted while loopback/link-local
		// remain blocked unless explicitly permitted via allowCIDRs or exact IP:port.
		if ip := net.ParseIP(hostname); ip != nil && !IsHardBlockedIP(ip) {
			return parsed, nil
		}
	}

	if cp == nil || !cp.allowPrivateIPs {
		if ip := net.ParseIP(hostname); ip != nil {
			if cp.ipInAllowedCIDRs(ip) {
				return parsed, nil
			}
			if IsBlockedIP(ip) {
				return nil, fmt.Errorf("%w: private/loopback IP %q is forbidden", ErrCallbackDenied, parsed.Host)
			}
		} else if hostname == "localhost" || strings.HasSuffix(hostname, ".localhost") {
			if cp == nil || (!cp.ipInAllowedCIDRs(net.ParseIP("127.0.0.1")) && !cp.ipInAllowedCIDRs(net.ParseIP("::1"))) {
				return nil, fmt.Errorf("%w: loopback host %q is forbidden", ErrCallbackDenied, parsed.Host)
			}
		}
	}
	return parsed, nil
}

// NewHTTPClient returns an http.Client whose dialer enforces dial-time IP
// validation against SSRF (including DNS rebinding into loopback/link-local)
// while permitting allowlisted hostnames resolving to private cluster CIDRs or
// explicit --callback-allow-cidr ranges. HTTP redirects are disabled.
func (cp *CallbackPolicy) NewHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, _, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, fmt.Errorf("%w: invalid dial addr %q", ErrCallbackDenied, addr)
				}
				hostAllowlisted := false
				if cp != nil && cp.HasAllowlist() {
					if !cp.hostMatchesAllowlist(addr, host) {
						return nil, fmt.Errorf("%w: dial host %q not in allowlist", ErrCallbackDenied, addr)
					}
					hostAllowlisted = true
				}

				dialer := &net.Dialer{
					Timeout:   5 * time.Second,
					KeepAlive: 30 * time.Second,
					Control: func(_ string, address string, _ syscall.RawConn) error {
						if cp != nil && cp.allowPrivateIPs {
							return nil
						}
						addrLower := strings.ToLower(address)
						if cp != nil {
							if _, exact := cp.exactHosts[addrLower]; exact {
								return nil
							}
						}
						h, _, err := net.SplitHostPort(address)
						if err != nil {
							return fmt.Errorf("%w: invalid dial address %q", ErrCallbackDenied, address)
						}
						ip := net.ParseIP(h)
						if cp != nil && cp.ipInAllowedCIDRs(ip) {
							return nil
						}
						// When the caller's hostname explicitly matched --callback-allowlist,
						// allow RFC1918/ULA cluster-internal IPs (pods/Services), while still
						// strictly blocking loopback, link-local/metadata, and unspecified IPs.
						if hostAllowlisted {
							if IsHardBlockedIP(ip) {
								return fmt.Errorf("%w: dial target %q resolved to blocked loopback/link-local IP", ErrCallbackDenied, address)
							}
							return nil
						}
						if IsBlockedIP(ip) {
							return fmt.Errorf("%w: dial target %q resolved to blocked IP", ErrCallbackDenied, address)
						}
						return nil
					},
				}
				return dialer.DialContext(ctx, network, addr)
			},
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 32,
			IdleConnTimeout:     60 * time.Second,
		},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return fmt.Errorf("%w: redirects are disabled on callback delivery", ErrCallbackDenied)
		},
	}
}
