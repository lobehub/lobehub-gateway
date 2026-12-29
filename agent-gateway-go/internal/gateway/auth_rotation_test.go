package gateway

import (
	"encoding/json"
	"testing"
)

func TestRotationAndTrustedOrigins(t *testing.T) {
	old, _ := testClaimSigner(t)
	current, sign := testClaimSigner(t)
	var first, second struct {
		Keys []map[string]string `json:"keys"`
	}
	json.Unmarshal([]byte(old), &first)
	json.Unmarshal([]byte(current), &second)
	first.Keys[0]["kid"] = "old"
	first.Keys = append(first.Keys, second.Keys...)
	raw, _ := json.Marshal(first)
	cfg := Config{JWKSPublicKey: string(raw), APIKeyServerOrigins: "https://other.example, https://APP.example:443"}
	resolver := newAuthResolver(cfg)
	keys, err := parseKeys(current)
	if err != nil {
		t.Fatal(err)
	}
	claims := map[string]any{"sub": "u1", "aud": []string{"other", "urn:lobehub:chat"}}
	for _, kid := range []string{"", "old", "bad", keys[0].kid} {
		user, err := resolver.resolve(t.Context(), "d1", authMessage{Token: sign(kid, claims)})
		if kid == keys[0].kid {
			if err != nil || user != "u1" {
				t.Fatalf("rotated key: %v %v", user, err)
			}
		} else if err == nil {
			t.Errorf("accepted wrong or ambiguous key %q", kid)
		}
	}
	if server, err := cfg.apiKeyServer("https://app.example/path"); err != nil || server != "https://app.example" {
		t.Fatalf("allowed server: %q %v", server, err)
	}
	for _, url := range []string{"", "https://app.example.invalid", "http://app.example", "https://app.example:444", "https://x@app.example"} {
		if _, err := cfg.apiKeyServer(url); err == nil {
			t.Errorf("allowed %q", url)
		}
	}
}

func TestRuntimeTicketIsNotALogin(t *testing.T) {
	jwks, sign := testClaimSigner(t)
	a := newAuthResolver(Config{JWKSPublicKey: jwks})
	for _, exp := range []int64{1, 4102444800} {
		if _, err := a.verifyJWT(sign("", map[string]any{"purpose": "agent-runtime-session", "sub": "u", "exp": exp})); err == nil || err.Error() != "A ticket is not a login" {
			t.Fatalf("ticket accepted or refreshable: %v", err)
		}
	}
}
