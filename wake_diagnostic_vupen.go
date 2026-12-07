package libXray

import "github.com/xtls/libxray/xray"

// VupenWakeDiagnostic compares the live XHTTP pool and a private fresh transport
// to one captured node. Explicit user diagnostic, synchronous <= 12s + teardown.
func VupenWakeDiagnostic(requestJSON string) string { return xray.VupenWakeDiagnostic(requestJSON) }
