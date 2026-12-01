package web

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"net/url"
)

// The public listener serves the pages to the internet (through Tailscale
// Funnel) behind a shared token: a link with ?key=<token> sets a cookie,
// good for PublicCookie, and redirects to the same URL without the key;
// every later request carries the cookie. Anything else gets a plain 404,
// so a scanner finds nothing. It has no /metrics or /debug/level, and the
// table shows no Grafana link.
//
// A link may also carry &user=<name>: a label the visitor gives themselves,
// kept in a second cookie and logged with every request, so the log tells
// visitors apart. It is not checked: anyone with the token can use any name.
const (
	keyParam    = "key"
	tokenCookie = "embercast_token"
	userParam   = "user"
	userCookie  = "embercast_user"
	anonymous   = "anonymous" // the user of a link without &user=
	maxUserLen  = 32
	// MinTokenLen is the shortest public token accepted: openssl rand -hex 24
	// gives 48.
	MinTokenLen = 32
)

// visit is one request on the public listener. logRequests puts it in the
// request's context; gate fills in the user once the token checks out.
type visit struct {
	user string // empty: refused
}

type visitKey struct{}

// visitOf returns r's visit; nil when r came through the private listener.
func visitOf(r *http.Request) *visit {
	v, _ := r.Context().Value(visitKey{}).(*visit)
	return v
}

// isPublic reports whether r came through the public listener.
func isPublic(r *http.Request) bool { return visitOf(r) != nil }

// userOf is the name r's visitor gave; empty on the private listener.
func userOf(r *http.Request) string {
	if v := visitOf(r); v != nil {
		return v.user
	}
	return ""
}

// cleanUser returns name if it is 1 to maxUserLen letters, digits, '.',
// '_' or '-', and anonymous otherwise: it goes into a cookie and the log.
func cleanUser(name string) string {
	if name == "" || len(name) > maxUserLen {
		return anonymous
	}
	for _, c := range name {
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
		if !ok {
			return anonymous
		}
	}
	return name
}

// cookieValue is what the cookie holds: a hash of the token, so the token
// itself is never stored in a browser. A new token makes old cookies fail.
func cookieValue(token string) string {
	sum := sha256.Sum256([]byte("embercast web " + token))
	return hex.EncodeToString(sum[:])
}

// same compares in constant time.
func same(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// gate lets a request through to next only with the token: as ?key=, which
// sets the cookies and redirects without key and user, or as the cookie. A
// key without user keeps the name the browser has, or sets anonymous.
func (s *Server) gate(next http.Handler) http.Handler {
	want := cookieValue(s.cfg.PublicToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := visitOf(r)
		if v == nil { // not under logRequests, as in some tests
			v = &visit{}
			r = r.WithContext(context.WithValue(r.Context(), visitKey{}, v))
		}
		q := r.URL.Query()
		if key, ok := q[keyParam]; ok {
			if len(key) != 1 || !same(key[0], s.cfg.PublicToken) {
				http.NotFound(w, r)
				return
			}
			s.setCookie(w, tokenCookie, want)
			v.user = cookieUser(r)
			if q.Has(userParam) || v.user == "" {
				v.user = cleanUser(q.Get(userParam))
				s.setCookie(w, userCookie, v.user)
			}
			q.Del(keyParam)
			q.Del(userParam)
			to := url.URL{Path: r.URL.Path, RawQuery: q.Encode()}
			http.Redirect(w, r, to.String(), http.StatusSeeOther)
			return
		}
		if c, err := r.Cookie(tokenCookie); err != nil || !same(c.Value, want) {
			http.NotFound(w, r)
			return
		}
		v.user = cmp.Or(cookieUser(r), anonymous)
		next.ServeHTTP(w, r)
	})
}

// cookieUser is the name in r's user cookie, cleaned; empty without one.
func cookieUser(r *http.Request) string {
	c, err := r.Cookie(userCookie)
	if err != nil || c.Value == "" {
		return ""
	}
	return cleanUser(c.Value)
}

// setCookie sets one of the public listener's cookies for PublicCookie.
func (s *Server) setCookie(w http.ResponseWriter, name, value string) {
	http.SetCookie(w, &http.Cookie{Name: name, Value: value, Path: "/",
		MaxAge: int(s.cfg.PublicCookie.Seconds()), HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode})
}

// logURL is the request URL for the log, with the key's value hidden.
func logURL(u *url.URL) string {
	q := u.Query()
	if !q.Has(keyParam) {
		return u.RequestURI()
	}
	q.Set(keyParam, "hidden")
	return (&url.URL{Path: u.Path, RawQuery: q.Encode()}).RequestURI()
}
