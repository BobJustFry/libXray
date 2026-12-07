package xray

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/app/observatory/burst"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/browser_dialer"
	"github.com/xtls/xray-core/transport/internet/splithttp"
)

var wakeDiagnosticMu sync.Mutex

type wakeState struct {
	Active  bool   `json:"active"`
	Phase   string `json:"phase"`
	Epoch   uint64 `json:"epoch"`
	Uplink  string `json:"uplink"`
	Current struct {
		Tag string `json:"tag"`
	} `json:"current"`
}

type wakeAttempt struct {
	Mode        string                           `json:"mode"`
	OK          bool                             `json:"ok"`
	Phase       string                           `json:"phase"`
	Error       string                           `json:"error,omitempty"`
	Bytes       int64                            `json:"bytes"`
	Status      int                              `json:"status"`
	Ms          int64                            `json:"ms"`
	FirstByteMs int64                            `json:"originFirstByteMs"`
	EpochBefore uint64                           `json:"epochBefore"`
	EpochAfter  uint64                           `json:"epochAfter"`
	Events      []splithttp.VupenDiagnosticEvent `json:"events"`
}

// VupenWakeDiagnostic runs only on an explicit opt-in call, never from a timer.
// Both requests force ONE captured live outbound. No temporary core, healing,
// exclusions, network-direct fallback, pool reset, retry or alternate URL.
// Current-pool is not a promise of reuse: events say what actually happened.
func VupenWakeDiagnostic(raw string) string {
	if !wakeDiagnosticMu.TryLock() {
		return stErrJSON("busy")
	}
	defer wakeDiagnosticMu.Unlock()
	var q struct {
		URL string `json:"url"`
	}
	if len(raw) > 4096 || json.Unmarshal([]byte(raw), &q) != nil {
		return stErrJSON("bad_request")
	}
	if q.URL == "" {
		q.URL = burst.VupenDiagnosticCheckURL()
	}
	if burst.VupenCheckURLError(q.URL) != "" {
		return stErrJSON("bad_request")
	}
	// Reuse the project's URL validation, disallow userinfo/redirects below.
	inst := runningCore()
	if inst == nil {
		return stErrJSON("not_running")
	}
	var before wakeState
	_ = json.Unmarshal([]byte(VupenAutoState()), &before)
	m, ok := inst.GetFeature(outbound.ManagerType()).(outbound.Manager)
	if !ok {
		return stErrJSON("no_outbound_manager")
	}
	var h outbound.Handler
	if before.Active {
		if before.Phase != "holding" || before.Current.Tag == "" {
			return stErrJSON("route_not_holding")
		}
		h = m.GetHandler(before.Current.Tag)
	} else {
		h = m.GetDefaultHandler()
	}
	if h == nil || h.Tag() == "" {
		return stErrJSON("no_node")
	}
	if h.SenderSettings() == nil {
		return stErrJSON("unsupported_transport")
	}
	sender, err := h.SenderSettings().GetInstance()
	if err != nil {
		return stErrJSON("unsupported_transport")
	}
	sc, ok := sender.(*proxyman.SenderConfig)
	if !ok || browser_dialer.HasBrowserDialer() || sc.StreamSettings == nil || sc.StreamSettings.ProtocolName != "splithttp" ||
		(sc.MultiplexSettings != nil && sc.MultiplexSettings.Enabled) ||
		(sc.StreamSettings.SocketSettings != nil && sc.StreamSettings.SocketSettings.DialerProxy != "") {
		return stErrJSON("unsupported_transport")
	}
	mem, err := internet.ToMemoryStreamConfig(sc.StreamSettings)
	if err != nil || !splithttp.VupenDiagnosticSupported(mem) {
		return stErrJSON("unsupported_transport")
	}
	// This experiment targets the observed XHTTP failure. Never call an ordinary
	// Hysteria/gRPC cached transport 'fresh'. XHTTP browser dialer is excluded.
	id := make([]byte, 8)
	if _, err := rand.Read(id); err != nil {
		return stErrJSON("random_unavailable")
	}
	start := time.Now()
	result := map[string]any{"v": 1, "id": hex.EncodeToString(id), "atMs": start.UnixMilli(),
		"path": "live_core_bypasses_tun", "transport": "xhttp", "node": "NODE_A",
		"expectedBytes": 24576, "timeoutMsEach": 6000, "order": "current_pool_then_isolated_fresh"}
	dial := stForcedDialer(inst, h.Tag())
	// One destination and node captured above, regardless of concurrent selection.
	var attempts []wakeAttempt
	for _, fresh := range []bool{false, true} {
		if runningCore() != inst {
			result["interrupted"] = "core_changed"
			break
		}
		a := wakeDiagnosticAttempt(q.URL, fresh, hex.EncodeToString(id), dial)
		attempts = append(attempts, a)
	}
	var after wakeState
	_ = json.Unmarshal([]byte(VupenAutoState()), &after)
	result["attempts"] = attempts
	result["ms"] = time.Since(start).Milliseconds()
	result["coreChanged"] = runningCore() != inst
	result["selectionChanged"] = before.Active != after.Active || before.Current.Tag != after.Current.Tag
	result["epochChanged"] = before.Epoch != after.Epoch
	result["uplinkBefore"], result["uplinkAfter"] = before.Uplink, after.Uplink
	return stJSON(result)
}

// dial injection makes the bounded request and cancellation behaviour testable.
func wakeDiagnosticAttempt(rawURL string, fresh bool, pairSalt string, dial func(context.Context, string, string) (net.Conn, error)) wakeAttempt {
	start := time.Now()
	a := wakeAttempt{Mode: "current_pool", Phase: "before_origin_headers", EpochBefore: internet.VupenNetState().Epoch}
	if fresh {
		a.Mode = "isolated_fresh"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	ctx, trace := splithttp.VupenDiagnosticContext(ctx, fresh)
	trace.SetPairSalt(pairSalt)
	defer trace.Close()
	var stage atomic.Int32
	var firstByte atomic.Int64
	firstByte.Store(-1)
	// This trace belongs to the HTTPS destination only. DialContext below uses
	// the original ctx so these callbacks are not inherited by node XHTTP.
	requestCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		TLSHandshakeStart:    func() { stage.Store(1) },
		WroteRequest:         func(httptrace.WroteRequestInfo) { stage.Store(2) },
		GotFirstResponseByte: func() { firstByte.CompareAndSwap(-1, time.Since(start).Milliseconds()) },
	})
	t := &http.Transport{Proxy: nil, DialContext: func(_ context.Context, network, addr string) (net.Conn, error) {
		// Keep the experiment context, not net/http's cancellation-free dial context.
		return dial(ctx, network, addr)
	}, DisableKeepAlives: true, ForceAttemptHTTP2: false, TLSHandshakeTimeout: 6 * time.Second}
	defer t.CloseIdleConnections()
	c := &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, rawURL, nil)
	if err == nil {
		req.Header.Set("Cache-Control", "no-cache")
		req.Header.Set("Accept-Encoding", "identity")
		req.Header.Set("Range", "bytes=0-24575")
		var resp *http.Response
		resp, err = c.Do(req)
		if resp != nil {
			stage.Store(3)
			a.Status = resp.StatusCode
			a.Phase = "origin_body"
			if resp.StatusCode == 200 || resp.StatusCode == 206 {
				a.Bytes, err = io.CopyN(io.Discard, resp.Body, 24576)
				a.OK = err == nil
				if a.OK {
					a.Phase = "complete"
					stage.Store(4)
				}
			} else {
				a.Error = "http_status"
			}
			_ = resp.Body.Close()
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, context.DeadlineExceeded) || ctx.Err() == context.DeadlineExceeded:
			a.Error = "deadline"
		case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
			a.Error = "short_body"
		default:
			a.Error = "request_failed"
		}
	}
	cancel()
	a.Phase = []string{"before_origin_headers", "origin_tls", "origin_headers", "origin_body", "complete"}[stage.Load()]
	a.FirstByteMs = firstByte.Load()
	a.Events = trace.Events()
	a.Ms = time.Since(start).Milliseconds()
	a.EpochAfter = internet.VupenNetState().Epoch
	return a
}
