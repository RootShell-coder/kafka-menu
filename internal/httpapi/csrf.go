package httpapi

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"strings"
)

const (
	csrfCookieName = "kafkamenu_csrf"
	csrfHeaderName = "X-KafkaMenu-CSRF"
)

func (s Server) csrfHandler(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if isSafeMethod(r.Method) {
			s.ensureCSRFCookie(w, r)
			next(w, r)
			return
		}
		if !s.validCSRF(r) {
			writeAPIError(w, http.StatusForbidden, "csrf_failed", "CSRF token is missing or invalid")
			return
		}
		next(w, r)
	}
}

func isSafeMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions
}

func (s Server) ensureCSRFCookie(w http.ResponseWriter, r *http.Request) {
	if cookie, err := r.Cookie(csrfCookieName); err == nil && s.verifyCSRFToken(cookie.Value) {
		return
	}
	http.SetCookie(w, csrfCookie(r, s.newCSRFToken(), 0))
}

func (s Server) validCSRF(r *http.Request) bool {
	cookie, err := r.Cookie(csrfCookieName)
	if err != nil {
		return false
	}
	header := strings.TrimSpace(r.Header.Get(csrfHeaderName))
	return header != "" && hmac.Equal([]byte(header), []byte(cookie.Value)) && s.verifyCSRFToken(cookie.Value)
}

func (s Server) newCSRFToken() string {
	raw := randomBase64(32)
	signature := s.signCSRF(raw)
	return raw + "." + signature
}

func (s Server) verifyCSRFToken(value string) bool {
	raw, signature, ok := strings.Cut(value, ".")
	if !ok || raw == "" || signature == "" {
		return false
	}
	expected := s.signCSRF(raw)
	return hmac.Equal([]byte(signature), []byte(expected))
}

func (s Server) signCSRF(raw string) string {
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write([]byte(raw))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func csrfSecret(configured []byte) []byte {
	if len(configured) > 0 {
		return append([]byte(nil), configured...)
	}
	secret, err := randomBytes(32)
	if err != nil {
		secret = []byte("kafkamenu-csrf-fallback")
	}
	return secret
}

func csrfCookie(r *http.Request, value string, maxAge int) *http.Cookie {
	return &http.Cookie{
		Name:     csrfCookieName,
		Value:    value,
		Path:     "/",
		MaxAge:   maxAge,
		HttpOnly: false,
		SameSite: http.SameSiteLaxMode,
		Secure:   isSecureRequest(r),
	}
}

func randomBase64(size int) string {
	value, err := randomBytes(size)
	if err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(value)
}

func randomBytes(size int) ([]byte, error) {
	value := make([]byte, size)
	_, err := rand.Read(value)
	return value, err
}
