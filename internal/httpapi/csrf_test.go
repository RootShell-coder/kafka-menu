package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSafeAPIRequestSetsCSRFCookie(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/root/session", nil))

	cookie := findCSRFCookie(response.Result().Cookies())
	if cookie == nil {
		t.Fatalf("safe API request did not set %s cookie: %#v", csrfCookieName, response.Result().Cookies())
	}
	if cookie.HttpOnly {
		t.Fatal("CSRF cookie must be readable by the browser API client")
	}
}

func TestUnsafeAPIRequestRejectsMissingCSRF(t *testing.T) {
	mux := http.NewServeMux()
	store := &fakeAccessStore{}
	New(Options{Access: store}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/groups", nil)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusForbidden)
	}
	if len(store.groups) != 0 {
		t.Fatalf("unsafe request without CSRF must not mutate groups: %#v", store.groups)
	}
}

func addCSRF(t *testing.T, mux *http.ServeMux, request *http.Request) {
	t.Helper()
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/root/session", nil))
	cookie := findCSRFCookie(response.Result().Cookies())
	if cookie == nil {
		t.Fatalf("CSRF cookie was not issued: %#v", response.Result().Cookies())
	}
	request.AddCookie(cookie)
	request.Header.Set(csrfHeaderName, cookie.Value)
}

func findCSRFCookie(cookies []*http.Cookie) *http.Cookie {
	for _, cookie := range cookies {
		if cookie.Name == csrfCookieName {
			return cookie
		}
	}
	return nil
}
