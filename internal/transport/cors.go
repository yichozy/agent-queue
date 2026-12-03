package transport

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// CORSConfig configures browser access for ConnectRPC web clients
// (connect-web / connect-es) and for any other cross-origin caller.
type CORSConfig struct {
	// AllowedOrigins lists the exact browser origins that may call the API, or
	// a single "*" entry to allow every origin. An empty list disables CORS
	// handling entirely (no CORS headers are written).
	AllowedOrigins []string
	// AllowCredentials enables Access-Control-Allow-Credentials. It cannot be
	// combined with a wildcard origin; the server echoes the request origin in
	// that case.
	AllowCredentials bool
	// MaxAge controls how long browsers may cache a preflight response. Zero
	// omits Access-Control-Max-Age.
	MaxAge time.Duration
}

const (
	corsAllowMethods  = "POST, GET, OPTIONS"
	corsAllowHeaders  = "Content-Type, Connect-Protocol-Version, Connect-Timeout-Ms, Connect-Content-Encoding, Grpc-Timeout, Grpc-Encoding, X-Grpc-Web, X-User-Agent, Authorization"
	corsExposeHeaders = "Grpc-Status, Grpc-Message, Grpc-Status-Details-Bin"
)

// with_cors adds CORS response headers and answers preflight requests. It is a
// no-op when no origins are configured.
func with_cors(cfg CORSConfig, next http.Handler) http.Handler {
	if len(cfg.AllowedOrigins) == 0 {
		return next
	}
	wildcard := false
	allowed := make(map[string]struct{}, len(cfg.AllowedOrigins))
	for _, origin := range cfg.AllowedOrigins {
		origin = normalize_origin(origin)
		switch origin {
		case "":
			continue
		case "*":
			wildcard = true
		default:
			allowed[origin] = struct{}{}
		}
	}
	maxAge := int(cfg.MaxAge.Seconds())

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		origin := normalize_origin(r.Header.Get("Origin"))
		allowedOrigin := ""
		originAllowed := false
		if origin != "" {
			if _, ok := allowed[origin]; ok {
				originAllowed = true
				allowedOrigin = origin
			} else if wildcard {
				originAllowed = true
				// Browsers reject "*" together with credentials, so echo the
				// concrete origin in that case.
				if cfg.AllowCredentials {
					allowedOrigin = origin
				} else {
					allowedOrigin = "*"
				}
			}
		}

		preflight := r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != ""
		if preflight {
			if !originAllowed {
				// Fail loudly: a silent 200 without CORS headers is harder to
				// debug from the browser.
				http.Error(w, "cors: origin not allowed", http.StatusForbidden)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", allowedOrigin)
			w.Header().Set("Access-Control-Allow-Methods", corsAllowMethods)
			w.Header().Set("Access-Control-Allow-Headers", corsAllowHeaders)
			w.Header().Add("Vary", "Access-Control-Request-Method")
			w.Header().Add("Vary", "Access-Control-Request-Headers")
			if cfg.AllowCredentials {
				w.Header().Set("Access-Control-Allow-Credentials", "true")
			}
			if maxAge > 0 {
				w.Header().Set("Access-Control-Max-Age", strconv.Itoa(maxAge))
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}

		if originAllowed {
			w.Header().Set("Access-Control-Allow-Origin", allowedOrigin)
			w.Header().Set("Access-Control-Expose-Headers", corsExposeHeaders)
			if cfg.AllowCredentials {
				w.Header().Set("Access-Control-Allow-Credentials", "true")
			}
		}
		next.ServeHTTP(w, r)
	})
}

// normalize_origin trims whitespace and a single trailing slash so that
// "http://localhost:3000/" and "http://localhost:3000" compare equal.
func normalize_origin(origin string) string {
	return strings.TrimRight(strings.TrimSpace(origin), "/")
}
