package xray

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestWakeDiagnosticBodyAndNoRedirect(t *testing.T) {
	for _, test := range []struct {
		name        string
		code, bytes int
		ok          bool
	}{
		{"full", 200, 24576, true}, {"short", 200, 4096, false}, {"redirect", 302, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.Header().Set("Location", "/must-not-follow")
				w.WriteHeader(test.code)
				_, _ = io.WriteString(w, strings.Repeat("x", test.bytes))
			}))
			defer s.Close()
			dial := (&net.Dialer{}).DialContext
			a := wakeDiagnosticAttempt(s.URL, false, "test", dial)
			if a.OK != test.ok || a.Bytes != int64(test.bytes) || calls != 1 {
				t.Fatalf("%+v calls=%d", a, calls)
			}
		})
	}
}

func TestWakeDiagnosticPartialBodyDeadline(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "24576")
		_, _ = io.WriteString(w, strings.Repeat("x", 4096))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer s.Close()
	a := wakeDiagnosticAttempt(s.URL, true, "test", (&net.Dialer{}).DialContext)
	if a.OK || a.Bytes != 4096 || a.Error != "deadline" || a.Phase != "origin_body" || a.Ms > 8000 {
		t.Fatalf("%+v", a)
	}
}

func TestWakeDiagnosticRequestDeadlineAndErrorPrivacy(t *testing.T) {
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("dial lost deadline")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	start := time.Now()
	a := wakeDiagnosticAttempt("https://private.invalid/secret?token=abc", false, "test", dial)
	if a.Error != "deadline" || a.Phase != "before_origin_headers" || time.Since(start) > 8*time.Second {
		t.Fatalf("%+v", a)
	}
	if strings.Contains(stJSON(a), "private") || strings.Contains(stJSON(a), "token") {
		t.Fatal("raw error leaked")
	}
}

func TestWakeDiagnosticUnavailableIsNotSuccess(t *testing.T) {
	for _, req := range []string{`{"url":"http://unsafe.invalid"}`, `{"url":"https://user:password@private.invalid"}`, `{`, `{"url":"https://example.invalid"}`} {
		if out := VupenWakeDiagnostic(req); !strings.Contains(out, `"error"`) {
			t.Fatal(out)
		}
	}
}
