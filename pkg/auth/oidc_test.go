package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
)

// testIssuer is a minimal OIDC issuer: a discovery document, a JWKS and a way
// to mint tokens signed by the key in it.
type testIssuer struct {
	url    string
	signer jose.Signer

	keyFetches atomic.Int32
}

func newTestIssuer(t *testing.T) *testIssuer {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generating key: %v", err)
	}
	signer, err := jose.NewSigner(
		jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: key, KeyID: "test"}},
		(&jose.SignerOptions{}).WithType("JWT"),
	)
	if err != nil {
		t.Fatalf("creating signer: %v", err)
	}

	issuer := &testIssuer{signer: signer}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{
			"issuer": %q,
			"authorization_endpoint": "%s/auth",
			"token_endpoint": "%s/token",
			"jwks_uri": "%s/keys",
			"id_token_signing_alg_values_supported": ["RS256"]
		}`, issuer.url, issuer.url, issuer.url, issuer.url)
	})
	mux.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
		issuer.keyFetches.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{
			Key:       key.Public(),
			KeyID:     "test",
			Algorithm: string(jose.RS256),
			Use:       "sig",
		}}})
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	issuer.url = srv.URL

	return issuer
}

func (i *testIssuer) token(t *testing.T, claims map[string]interface{}) string {
	t.Helper()

	full := map[string]interface{}{
		"iss": i.url,
		"iat": time.Now().Add(-time.Minute).Unix(),
		"exp": time.Now().Add(time.Hour).Unix(),
	}
	for k, v := range claims {
		full[k] = v
	}

	payload, err := json.Marshal(full)
	if err != nil {
		t.Fatalf("marshaling claims: %v", err)
	}
	jws, err := i.signer.Sign(payload)
	if err != nil {
		t.Fatalf("signing token: %v", err)
	}
	raw, err := jws.CompactSerialize()
	if err != nil {
		t.Fatalf("serializing token: %v", err)
	}
	return raw
}

// go-oidc re-fetches the JWKS for every token with an unknown kid, and a forged
// token gets that far; the fetches must be rate-limited.
func TestOIDCForgedKidsDoNotRefetchJWKS(t *testing.T) {
	issuer := newTestIssuer(t)
	cfg := configFromYAML(t, fmt.Sprintf("oidc:\n  issuer_url: %s\n  client_id: proxeus\n  username_claim: preferred_username", issuer.url))
	a, err := New(context.Background(), cfg, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	forgeryKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generating key: %v", err)
	}
	status := func(token string) int {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/query", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		a.Middleware(identityHandler(new(Identity))).ServeHTTP(w, req)
		return w.Code
	}

	for i := 0; i < 20; i++ {
		signer, err := jose.NewSigner(
			jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: forgeryKey, KeyID: fmt.Sprintf("forged-%d", i)}},
			(&jose.SignerOptions{}).WithType("JWT"),
		)
		if err != nil {
			t.Fatalf("creating signer: %v", err)
		}
		payload := fmt.Sprintf(`{"iss":%q,"aud":"proxeus","preferred_username":"mallory","exp":%d}`, issuer.url, time.Now().Add(time.Hour).Unix())
		jws, err := signer.Sign([]byte(payload))
		if err != nil {
			t.Fatalf("signing: %v", err)
		}
		raw, err := jws.CompactSerialize()
		if err != nil {
			t.Fatalf("serializing: %v", err)
		}
		if code := status(raw); code != http.StatusUnauthorized {
			t.Fatalf("forged token %d: status = %d, want %d", i, code, http.StatusUnauthorized)
		}
	}
	if n := issuer.keyFetches.Load(); n > 1 {
		t.Fatalf("JWKS fetched %d times for forged tokens, want at most 1", n)
	}

	valid := issuer.token(t, map[string]interface{}{"aud": "proxeus", "preferred_username": "alice"})
	if code := status(valid); code != http.StatusOK {
		t.Fatalf("valid token: status = %d, want %d", code, http.StatusOK)
	}
	if n := issuer.keyFetches.Load(); n > 1 {
		t.Fatalf("JWKS fetched %d times in total, want at most 1", n)
	}
}

func TestOIDCProvider(t *testing.T) {
	issuer := newTestIssuer(t)
	cfg := configFromYAML(t, fmt.Sprintf(`
oidc:
  issuer_url: %s
  client_id: proxeus
  username_claim: preferred_username
  groups_claim: groups
`, issuer.url))
	a, err := New(context.Background(), cfg, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	tests := []struct {
		name     string
		claims   map[string]interface{}
		token    string
		status   int
		identity Identity
	}{
		{
			name: "valid token",
			claims: map[string]interface{}{
				"aud":                "proxeus",
				"preferred_username": "alice",
				"groups":             []string{"admins", "viewers"},
			},
			status:   http.StatusOK,
			identity: Identity{Name: "alice", Groups: []string{"admins", "viewers"}, Provider: "oidc"},
		},
		{
			name: "groups claim as a single string",
			claims: map[string]interface{}{
				"aud":                "proxeus",
				"preferred_username": "alice",
				"groups":             "admins",
			},
			status:   http.StatusOK,
			identity: Identity{Name: "alice", Groups: []string{"admins"}, Provider: "oidc"},
		},
		{
			name: "non-string entries in the groups claim are skipped",
			claims: map[string]interface{}{
				"aud":                "proxeus",
				"preferred_username": "alice",
				"groups":             []interface{}{"admins", 42},
			},
			status:   http.StatusOK,
			identity: Identity{Name: "alice", Groups: []string{"admins"}, Provider: "oidc"},
		},
		{
			name: "azp names the client while aud does not",
			claims: map[string]interface{}{
				"aud":                "account",
				"azp":                "proxeus",
				"preferred_username": "alice",
			},
			status:   http.StatusOK,
			identity: Identity{Name: "alice", Provider: "oidc"},
		},
		{
			name: "expired token",
			claims: map[string]interface{}{
				"aud":                "proxeus",
				"preferred_username": "alice",
				"exp":                time.Now().Add(-time.Minute).Unix(),
			},
			status: http.StatusUnauthorized,
		},
		{
			name: "wrong audience",
			claims: map[string]interface{}{
				"aud":                "other-client",
				"preferred_username": "alice",
			},
			status: http.StatusUnauthorized,
		},
		{
			name: "wrong issuer",
			claims: map[string]interface{}{
				"iss":                "https://issuer.example",
				"aud":                "proxeus",
				"preferred_username": "alice",
			},
			status: http.StatusUnauthorized,
		},
		{
			name:   "missing username claim",
			claims: map[string]interface{}{"aud": "proxeus"},
			status: http.StatusUnauthorized,
		},
		{
			name:   "not a token at all",
			token:  "garbage",
			status: http.StatusUnauthorized,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			token := test.token
			if token == "" {
				token = issuer.token(t, test.claims)
			}

			var got Identity
			req := httptest.NewRequest(http.MethodGet, "/api/v1/query", nil)
			req.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			a.Middleware(identityHandler(&got)).ServeHTTP(w, req)

			if w.Code != test.status {
				t.Fatalf("status = %d, want %d (body %q)", w.Code, test.status, strings.TrimSpace(w.Body.String()))
			}
			if got.Name != test.identity.Name || got.Provider != test.identity.Provider {
				t.Errorf("identity = %+v, want %+v", got, test.identity)
			}
			if strings.Join(got.Groups, ",") != strings.Join(test.identity.Groups, ",") {
				t.Errorf("groups = %v, want %v", got.Groups, test.identity.Groups)
			}
			if test.status == http.StatusUnauthorized {
				if want := `Basic realm="proxeus"`; strings.Contains(w.Header().Get("WWW-Authenticate"), want) {
					t.Errorf("WWW-Authenticate = %q, want no Basic challenge when basic auth is not configured", w.Header().Get("WWW-Authenticate"))
				}
			}
		})
	}
}

// Startup must fail loudly rather than serve with an issuer proxeus could never
// verify tokens against.
func TestOIDCDiscoveryFailureFailsStartup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusNotFound)
	}))
	defer srv.Close()

	cfg := configFromYAML(t, fmt.Sprintf("oidc:\n  issuer_url: %s\n  client_id: proxeus", srv.URL))
	if _, err := New(context.Background(), cfg, nil); err == nil {
		t.Fatal("New succeeded against an issuer with no discovery document")
	}
}

// Credentials one provider claims are never handed to the next: a bad password
// must not be rescued by a valid bearer token, and vice versa.
func TestChainDoesNotFallThrough(t *testing.T) {
	issuer := newTestIssuer(t)
	cfg := configFromYAML(t, fmt.Sprintf(`
basic:
  users:
    alice: %s
oidc:
  issuer_url: %s
  client_id: proxeus
`, hashFor(t, "s3cret"), issuer.url))
	a, err := New(context.Background(), cfg, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	token := issuer.token(t, map[string]interface{}{"aud": "proxeus", "sub": "alice"})

	t.Run("both schemes are offered", func(t *testing.T) {
		w := httptest.NewRecorder()
		a.Middleware(identityHandler(&Identity{})).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/query", nil))
		if want := `Basic realm="proxeus", Bearer`; w.Header().Get("WWW-Authenticate") != want {
			t.Fatalf("WWW-Authenticate = %q, want %q", w.Header().Get("WWW-Authenticate"), want)
		}
	})

	t.Run("bearer token is checked by oidc", func(t *testing.T) {
		var got Identity
		req := httptest.NewRequest(http.MethodGet, "/api/v1/query", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		a.Middleware(identityHandler(&got)).ServeHTTP(w, req)
		if w.Code != http.StatusOK || got.Provider != "oidc" {
			t.Fatalf("status = %d, identity = %+v, want 200 from the oidc provider", w.Code, got)
		}
	})

	t.Run("a bad password is not retried as a bearer token", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/query", nil)
		req.SetBasicAuth("alice", "hunter2")
		w := httptest.NewRecorder()
		a.Middleware(identityHandler(&Identity{})).ServeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", w.Code)
		}
	})
}

// The authorization tests in auth_test.go run on basic and trusted_header
// identities; this is the other provider that carries groups, where they come
// out of a claim in a signed token rather than a header.
func TestMiddlewareAuthorizationWithOIDCGroups(t *testing.T) {
	issuer := newTestIssuer(t)
	cfg := configFromYAML(t, fmt.Sprintf(`
oidc:
  issuer_url: %s
  client_id: proxeus
  username_claim: email
  groups_claim: groups
authorization:
  allowed_users: [admin@example.com]
  allowed_groups: [authors]
  routes:
    - path_prefix: /mcp
      allowed_groups: [authors]
`, issuer.url))
	a, err := New(context.Background(), cfg, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	tests := []struct {
		name   string
		email  string
		groups []string
		path   string
		status int
	}{
		{
			name:   "allowed by a group in the token",
			email:  "kilgore@kilgore.trout",
			groups: []string{"authors"},
			path:   "/api/v1/query",
			status: http.StatusOK,
		},
		{
			name:   "the same group passes the route rule",
			email:  "kilgore@kilgore.trout",
			groups: []string{"authors"},
			path:   "/mcp",
			status: http.StatusOK,
		},
		{
			name:   "a group the policy does not list",
			email:  "kilgore@kilgore.trout",
			groups: []string{"viewers"},
			path:   "/api/v1/query",
			status: http.StatusForbidden,
		},
		{
			name:   "no groups claim at all",
			email:  "bob@example.com",
			path:   "/api/v1/query",
			status: http.StatusForbidden,
		},
		{
			name:   "allowed by name where no rule covers the path",
			email:  "admin@example.com",
			path:   "/api/v1/query",
			status: http.StatusOK,
		},
		{
			name:   "the name does not satisfy the route rule's group",
			email:  "admin@example.com",
			path:   "/mcp",
			status: http.StatusForbidden,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			claims := map[string]interface{}{"aud": "proxeus", "email": test.email}
			if test.groups != nil {
				claims["groups"] = test.groups
			}

			req := httptest.NewRequest(http.MethodGet, test.path, nil)
			req.Header.Set("Authorization", "Bearer "+issuer.token(t, claims))
			w := httptest.NewRecorder()
			a.Middleware(identityHandler(&Identity{})).ServeHTTP(w, req)

			if w.Code != test.status {
				t.Fatalf("GET %s as %s: status = %d, want %d", test.path, test.email, w.Code, test.status)
			}
		})
	}
}
