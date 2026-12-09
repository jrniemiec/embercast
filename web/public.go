package web

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// The public listener serves the pages to the internet (through Cloudflare
// or Tailscale Funnel) to invited browsers only. It has no /metrics or
// /debug/level, and the table shows no Grafana link.
//
// A browser is let in by one cookie, the visitor cookie:
// <NoticeVersion>.<random ID>.<signature>.<user>, signed with PublicToken,
// good for PublicCookie. Continue on the welcome notice (POST /notice) sets
// it. The notice, over the blurred page, is shown to a browser that brings
// an invitation instead: an invite link (/invite/<InviteCode>), an old key
// link (?key=<PublicToken>), or the cookies an old key link set before the
// visitor cookie existed (embercast_token, embercast_user), which Continue
// removes. Anything else gets 404: the invite-only page for a page, plain
// for the rest, so a scanner finds nothing. Static files are served to
// anyone: the notice's page needs them, and they hold no data.
//
// A key link may carry &user=<name>: a label the visitor gives themselves,
// kept in the visitor cookie and logged with every request with the visitor
// ID, so the log tells visitors apart. It is not checked.
//
// A new PublicToken signs everyone out and ends old key links; a new
// InviteCode ends old invite links only; a new NoticeVersion makes every
// visitor cookie fail, so everyone needs their link again. Every public
// response tells search engines not to index or follow it.
const (
	keyParam      = "key"
	userParam     = "user"
	invitePath    = "/invite/"
	visitorCookie = "embercast_visitor"
	tokenCookie   = "embercast_token" // an old key link's: a pass to the notice, removed by Continue
	userCookie    = "embercast_user"  // an old key link's name, likewise
	anonymous     = "anonymous"       // the user of a link without &user=
	maxUserLen    = 32
	visitorBytes  = 8  // random bytes in a visitor ID: 16 hex characters
	sigBytes      = 16 // bytes of the signature kept in the cookie: 32 hex characters
	robots        = "noindex, nofollow"

	// The notice form's fields: the page to go back to, and the invitation.
	formNext, formKey, formInvite, formUser = "next", "key", "invite", "user"

	// MinTokenLen is the shortest public token accepted: openssl rand -hex 24
	// gives 48.
	MinTokenLen = 32
	// inviteAlphabet is the characters of an invite code: no 0/O, no 1/I.
	inviteAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
)

// visit is one request on the public listener. logRequests puts it in the
// request's context; gate fills it in.
type visit struct {
	user    string // empty: refused, or a static file without a cookie
	visitor string // the visitor ID from a valid visitor cookie; empty: none
	pass    *pass  // the invitation a browser without that cookie brought; nil: none
	next    string // where the notice's Continue goes: the page without key and user
}

// pass is an invitation, carried by the notice form to POST /notice.
type pass struct {
	Key, Invite string // one of them: the token from a key link, or the invite code; both empty: the old cookie
	User        string
}

// noticeView is the notice form: where Continue goes and the invitation.
type noticeView struct {
	Next string
	pass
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

// visitorOf is r's visitor ID; empty on the private listener and before
// the notice is accepted.
func visitorOf(r *http.Request) string {
	if v := visitOf(r); v != nil {
		return v.visitor
	}
	return ""
}

// noticeFor is the notice form for r: when r is public and came with an
// invitation instead of a visitor cookie; nil: no notice.
func noticeFor(r *http.Request) *noticeView {
	v := visitOf(r)
	if v == nil || v.pass == nil {
		return nil
	}
	return &noticeView{Next: v.next, pass: *v.pass}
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

// ValidInviteCode reports whether code has the form XXXX-XXXX-XXXX, each X
// from inviteAlphabet.
func ValidInviteCode(code string) bool {
	if len(code) != 14 {
		return false
	}
	for i, c := range code {
		if i == 4 || i == 9 {
			if c != '-' {
				return false
			}
		} else if !strings.ContainsRune(inviteAlphabet, c) {
			return false
		}
	}
	return true
}

// tokenCookieValue is what an old key link's cookie held: a hash of the token.
func tokenCookieValue(token string) string {
	sum := sha256.Sum256([]byte("embercast web " + token))
	return hex.EncodeToString(sum[:])
}

// same compares in constant time.
func same(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// gate lets a request in with a valid visitor cookie; with an invitation, a
// page shows the notice; anything else is refused. Static files pass.
func (s *Server) gate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Robots-Tag", robots)
		v := visitOf(r)
		if v == nil { // not under logRequests, as in some tests
			v = &visit{}
			r = r.WithContext(context.WithValue(r.Context(), visitKey{}, v))
		}
		if id, user, ok := s.cookieVisitor(r); ok {
			v.visitor, v.user = id, user
			next.ServeHTTP(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/static/") {
			next.ServeHTTP(w, r)
			return
		}
		p := s.passOf(r)
		if p == nil {
			s.refuse(w, r)
			return
		}
		v.pass, v.user = p, p.User
		q := r.URL.Query()
		q.Del(keyParam)
		q.Del(userParam)
		v.next = (&url.URL{Path: r.URL.Path, RawQuery: q.Encode()}).RequestURI()
		if strings.HasPrefix(r.URL.Path, invitePath) { // the front page, under the notice
			v.next = "/front"
			r = r.Clone(r.Context())
			r.URL.Path, r.URL.RawPath = "/front", ""
		}
		next.ServeHTTP(w, r)
	})
}

// passOf is the invitation r brings; nil: none, or a wrong one. A key link
// must carry the right key; then an invite link, the notice form's fields
// (POST /notice), or an old key link's cookie.
func (s *Server) passOf(r *http.Request) *pass {
	q := r.URL.Query()
	if key, ok := q[keyParam]; ok {
		if len(key) != 1 || !same(key[0], s.cfg.PublicToken) {
			return nil
		}
		user := oldUser(r)
		if q.Has(userParam) || user == "" {
			user = cleanUser(q.Get(userParam))
		}
		return &pass{Key: key[0], User: user}
	}
	if code, ok := strings.CutPrefix(r.URL.Path, invitePath); ok {
		if !s.inviteOK(code) {
			return nil
		}
		return &pass{Invite: s.cfg.InviteCode, User: cleanUserOr(oldUser(r))}
	}
	if r.Method == http.MethodPost && r.URL.Path == "/notice" {
		user := cleanUser(r.PostFormValue(formUser))
		if key := r.PostFormValue(formKey); key != "" && same(key, s.cfg.PublicToken) {
			return &pass{Key: key, User: user}
		}
		if code := r.PostFormValue(formInvite); code != "" && s.inviteOK(code) {
			return &pass{Invite: s.cfg.InviteCode, User: user}
		}
	}
	if c, err := r.Cookie(tokenCookie); err == nil && same(c.Value, tokenCookieValue(s.cfg.PublicToken)) {
		user := cleanUserOr(oldUser(r))
		if r.Method == http.MethodPost && r.PostFormValue(formUser) != "" {
			user = cleanUser(r.PostFormValue(formUser))
		}
		return &pass{User: user}
	}
	return nil
}

// inviteOK reports whether code is the invite code, in either case; never
// with no invite code configured.
func (s *Server) inviteOK(code string) bool {
	return s.cfg.InviteCode != "" && same(strings.ToUpper(code), s.cfg.InviteCode)
}

// oldUser is the name in an old key link's user cookie, cleaned; empty
// without one.
func oldUser(r *http.Request) string {
	c, err := r.Cookie(userCookie)
	if err != nil || c.Value == "" {
		return ""
	}
	return cleanUser(c.Value)
}

// cleanUserOr is name, or anonymous when empty.
func cleanUserOr(name string) string {
	if name == "" {
		return anonymous
	}
	return name
}

// refuse answers a request without an invitation with 404: for a page the
// invite-only page; for anything else a plain 404, so a scanner learns
// nothing.
func (s *Server) refuse(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || !(isPage(r.URL.Path) || strings.HasPrefix(r.URL.Path, invitePath)) {
		http.NotFound(w, r)
		return
	}
	b, err := s.render("invite", nil)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusNotFound)
	w.Write(b)
}

// isPage reports whether path is one of the pages: the front page, the
// table, a story; not its parts, static files or the update stream.
func isPage(path string) bool {
	switch path {
	case "/", "/front", "/table":
		return true
	}
	id, ok := strings.CutPrefix(path, "/front/")
	return ok && id != "" && id != "edition" && !strings.Contains(id, "/")
}

// signature signs a visitor cookie's version, ID and user with the token.
func (s *Server) signature(version, id, user string) string {
	m := hmac.New(sha256.New, []byte(s.cfg.PublicToken))
	m.Write([]byte("embercast visitor " + version + "." + id + "." + user))
	return hex.EncodeToString(m.Sum(nil)[:sigBytes])
}

// cookieVisitor is the visitor ID and user in r's visitor cookie; false
// without one, or when it is malformed, of another NoticeVersion, or its
// signature does not match.
func (s *Server) cookieVisitor(r *http.Request) (id, user string, ok bool) {
	c, err := r.Cookie(visitorCookie)
	if err != nil {
		return "", "", false
	}
	parts := strings.SplitN(c.Value, ".", 4)
	if len(parts) != 4 || parts[0] != strconv.Itoa(s.cfg.NoticeVersion) || len(parts[1]) != 2*visitorBytes {
		return "", "", false
	}
	if _, err := hex.DecodeString(parts[1]); err != nil || cleanUser(parts[3]) != parts[3] {
		return "", "", false
	}
	if !hmac.Equal([]byte(parts[2]), []byte(s.signature(parts[0], parts[1], parts[3]))) {
		return "", "", false
	}
	return parts[1], parts[3], true
}

// newVisitor sets a visitor cookie for user with a new random ID, removes an
// old key link's cookies, and returns the ID.
func (s *Server) newVisitor(w http.ResponseWriter, user string) string {
	b := make([]byte, visitorBytes)
	rand.Read(b) // never fails
	id := hex.EncodeToString(b)
	ver := strconv.Itoa(s.cfg.NoticeVersion)
	s.setCookie(w, visitorCookie, ver+"."+id+"."+s.signature(ver, id, user)+"."+user, int(s.cfg.PublicCookie.Seconds()))
	s.setCookie(w, tokenCookie, "", -1)
	s.setCookie(w, userCookie, "", -1)
	return id
}

// notice accepts the welcome notice: it sets the visitor cookie, unless the
// browser has one, then sends the browser back to the form's next page, a
// path on this site; without next (notice.js's request) it answers 204.
func (s *Server) notice(w http.ResponseWriter, r *http.Request) {
	if v := visitOf(r); v != nil && v.visitor == "" {
		v.visitor = s.newVisitor(w, v.user)
		v.pass = nil
	}
	next := r.PostFormValue(formNext)
	if next == "" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if !strings.HasPrefix(next, "/") || strings.HasPrefix(next, "//") || strings.Contains(next, `\`) {
		next = "/"
	}
	http.Redirect(w, r, next, http.StatusSeeOther)
}

// setCookie sets one of the public listener's cookies; maxAge -1 removes it.
func (s *Server) setCookie(w http.ResponseWriter, name, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{Name: name, Value: value, Path: "/",
		MaxAge: maxAge, HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode})
}

// logURL is the request URL for the log, with the key's value and the
// invite code hidden.
func logURL(u *url.URL) string {
	path := u.Path
	if strings.HasPrefix(path, invitePath) {
		path = invitePath + "hidden"
	}
	q := u.Query()
	if !q.Has(keyParam) {
		if path != u.Path {
			return (&url.URL{Path: path, RawQuery: u.RawQuery}).RequestURI()
		}
		return u.RequestURI()
	}
	q.Set(keyParam, "hidden")
	return (&url.URL{Path: path, RawQuery: q.Encode()}).RequestURI()
}
