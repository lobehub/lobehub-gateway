package gateway

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

type authResolver struct {
	cfg Config

	keysOnce sync.Once
	keys     []verificationKey
	keysErr  error
}

func newAuthResolver(cfg Config) *authResolver {
	return &authResolver{cfg: cfg}
}

func (a *authResolver) resolve(ctx context.Context, deviceID string, msg authMessage) (string, error) {
	if msg.Token == "" {
		return "", errors.New("Missing token")
	}

	if msg.TokenType == "serviceToken" || msg.Token == a.cfg.ServiceToken {
		return "", errors.New("Service token is not a device credential")
	}
	if msg.TokenType == "apiKey" {
		server, err := a.cfg.apiKeyServer(msg.ServerURL)
		if err != nil {
			return "", err
		}
		return verifyAPIKey(ctx, server, msg.Token)
	}

	return a.verifyJWT(msg.Token, deviceID)
}

func verifyAPIKey(ctx context.Context, serverURL string, token string) (string, error) {
	if serverURL == "" {
		return "", errors.New("LOBE_API_BASE_URL is required for apiKey auth")
	}
	parsed, err := url.Parse(serverURL)
	if err != nil {
		return "", err
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/api/v1/users/me"
	parsed.RawQuery = "includeCount=0"
	parsed.Fragment = ""

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := authClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	var body struct {
		Data *struct {
			ID     string `json:"id"`
			UserID string `json:"userId"`
		} `json:"data"`
		Error   string `json:"error"`
		Message string `json:"message"`
		Success *bool  `json:"success"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return "", fmt.Errorf("Failed to parse response from %s.", parsed.String())
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 || (body.Success != nil && !*body.Success) {
		if body.Error != "" {
			return "", errors.New(body.Error)
		}
		if body.Message != "" {
			return "", errors.New(body.Message)
		}
		return "", fmt.Errorf("Request failed with status %d.", resp.StatusCode)
	}
	if body.Data == nil {
		return "", errors.New("Current user response did not include a user id.")
	}
	if body.Data.ID != "" {
		return body.Data.ID, nil
	}
	if body.Data.UserID != "" {
		return body.Data.UserID, nil
	}
	return "", errors.New("Current user response did not include a user id.")
}

func (a *authResolver) verifyJWT(tokenString, deviceID string) (string, error) {
	parts := strings.Split(tokenString, ".")
	if len(parts) != 3 {
		return "", errors.New("invalid token")
	}

	var header struct {
		Alg string  `json:"alg"`
		Kid *string `json:"kid"`
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", err
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return "", err
	}
	if header.Alg != "RS256" {
		return "", fmt.Errorf("unexpected signing method: %s", header.Alg)
	}

	key, err := a.publicKey(header.Kid)
	if err != nil {
		return "", err
	}
	signed := []byte(parts[0] + "." + parts[1])
	sum := sha256.Sum256(signed)
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return "", err
	}
	if err := rsa.VerifyPKCS1v15(key, crypto.SHA256, sum[:], sig); err != nil {
		return "", err
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", err
	}
	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return "", err
	}
	for _, name := range []string{"exp", "nbf", "iat"} {
		if value, exists := claims[name]; exists {
			if _, ok := value.(float64); !ok {
				return "", fmt.Errorf("invalid %s claim", name)
			}
		}
	}
	now := float64(time.Now().Unix())
	if exp, ok := claims["exp"].(float64); ok && now >= exp {
		return "", errors.New(`"exp" claim timestamp check failed`)
	}
	if nbf, ok := claims["nbf"].(float64); ok && now < nbf {
		return "", errors.New(`"nbf" claim timestamp check failed`)
	}
	sub, _ := claims["sub"].(string)
	if sub == "" {
		return "", errors.New("Missing sub claim")
	}
	if _, workspace := claims["workspace_id"]; workspace {
		return "", errors.New("Workspace devices are not supported")
	}
	if purpose, present := claims["purpose"]; present {
		if purpose != "managed-device" {
			return "", errors.New("Token purpose not allowed")
		}
		if deviceID == "" || claims["device_id"] != deviceID {
			return "", errors.New("device_id mismatch")
		}
	} else if !hasChatAudience(claims["aud"]) {
		return "", errors.New("Token audience not allowed")
	}
	return sub, nil
}

// Credentials must never follow a redirect to a different verifier.
var authClient = &http.Client{
	Timeout:       10 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (cfg Config) apiKeyServer(requested string) (string, error) {
	if strings.TrimSpace(cfg.APIKeyServerOrigins) == "" {
		return cfg.LobeAPIBaseURL, nil
	}
	origin := func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil || u.User != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return ""
		}
		host := strings.ToLower(u.Host)
		if u.Scheme == "http" {
			host = strings.TrimSuffix(host, ":80")
		} else {
			host = strings.TrimSuffix(host, ":443")
		}
		return u.Scheme + "://" + host
	}
	want := origin(requested)
	for _, entry := range strings.Split(cfg.APIKeyServerOrigins, ",") {
		if want != "" && want == origin(strings.TrimSpace(entry)) {
			return want, nil
		}
	}
	return "", errors.New("serverUrl not allowed")
}

type verificationKey struct {
	kid    string
	public *rsa.PublicKey
}

func (a *authResolver) publicKey(kid *string) (*rsa.PublicKey, error) {
	a.keysOnce.Do(func() { a.keys, a.keysErr = parseKeys(a.cfg.JWKSPublicKey) })
	if a.keysErr != nil {
		return nil, a.keysErr
	}
	var match *rsa.PublicKey
	for _, key := range a.keys {
		if kid != nil && key.kid != *kid {
			continue
		}
		if match != nil {
			return nil, errors.New("ambiguous JWT signing key")
		}
		match = key.public
	}
	if match == nil {
		return nil, errors.New("no matching JWT signing key")
	}
	return match, nil
}

func parseKeys(raw string) ([]verificationKey, error) {
	if raw == "" {
		return nil, errors.New("JWKS_PUBLIC_KEY is required")
	}
	var set struct {
		Keys []struct {
			Alg, Kty, E, N, Use string
			Kid                 *string
			KeyOps              []string `json:"key_ops"`
		}
	}
	if err := json.Unmarshal([]byte(raw), &set); err != nil {
		return nil, err
	}
	var keys []verificationKey
	for _, k := range set.Keys {
		if k.Alg != "RS256" || k.Kty != "RSA" || (k.Use != "" && k.Use != "sig") || (k.KeyOps != nil && !slices.Contains(k.KeyOps, "verify")) {
			continue
		}
		n, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil || len(n) == 0 {
			return nil, errors.New("invalid RSA modulus")
		}
		e, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil || len(e) == 0 || len(e) > 4 {
			return nil, errors.New("invalid RSA exponent")
		}
		var kid string
		if k.Kid != nil {
			kid = *k.Kid
		} else {
			// RFC 7638 RSA thumbprint, with lexicographically ordered members.
			canonical, _ := json.Marshal(map[string]string{"e": k.E, "kty": "RSA", "n": k.N})
			hash := sha256.Sum256(canonical)
			kid = base64.RawURLEncoding.EncodeToString(hash[:])
		}
		keys = append(keys, verificationKey{kid, &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(new(big.Int).SetBytes(e).Int64())}})
	}
	if len(keys) == 0 {
		return nil, errors.New("No RS256 key found in JWKS_PUBLIC_KEY")
	}
	return keys, nil
}

func hasChatAudience(aud any) bool {
	const chat = "urn:lobehub:chat"
	if list, ok := aud.([]any); ok {
		return slices.Contains(list, any(chat))
	}
	return aud == chat
}
