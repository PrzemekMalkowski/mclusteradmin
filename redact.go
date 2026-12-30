// Copyright (C) 2026  Przemysław Malkowski
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License version 3 as
// published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

// Keeps passwords out of the files made for sharing: reports and HTML exports.

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode"
)

const maskedText = "********"

// ── fields that hold a password by their name ─────────────────────────────────

const secretName = `[\w.$-]*(?:passw(?:or)?d|passphrase|passcode|pwd|secret|credential|api[_-]?key|private[_-]?key|storedkey|serverkey|` +
	`(?:access|auth|refresh|session|bearer)[_-]?token)[\w.$-]*`

var (
	secretKey    = regexp.MustCompile(`(?i)^(?:` + secretName + `|token|pass|pw)$`)
	secretOption = regexp.MustCompile(`(?i)^--?` + secretName + `$`)
	separator    = regexp.MustCompile(`^\s*[:,]\s*`)

	// secretField finds such a field in a text, in JSON or in the notation of the
	// shell, up to where its value starts. The quotes may be escaped, for text can
	// hold JSON with JSON in it. The other two forms are command line options, in
	// a line or as list elements, and what a client sends to log in.
	secretField = regexp.MustCompile(`(?i)(?:` +
		`(?:^|[^\w.$-])(?:` + secretName + `|token|pass|pw)(\\*["'])?\s*(?:[:=])\s*` +
		`|(?:^|[\s"'])--?` + secretName + `(?:\\*["']\s*,\s*|\s+)` +
		`|\bsasl(?:Start|Continue)\b[^{}]{0,200}?\bpayload(\\*["'])\s*:\s*)`)
)

// maskJSON masks the values of these fields in a JSON text, which stays valid:
// objects and lists keep their form, as in {"password": {"$eq": "********"}}.
// All other strings, names included, go through text.
func maskJSON(raw string, text func(string) string) string {
	var out strings.Builder
	out.Grow(len(raw))
	sasl := 0 // how many more strings may be about a login
	for {
		at := jsonString.FindStringIndex(raw)
		if at == nil {
			out.WriteString(raw)
			return out.String()
		}
		lit := raw[at[0]:at[1]]
		out.WriteString(raw[:at[0]])
		raw = raw[at[1]:]
		s := lit[1 : len(lit)-1]
		if strings.Contains(s, `\`) && json.Unmarshal([]byte(lit), &s) != nil {
			s = "" // no JSON after all
		}
		if t := text(s); t != s {
			enc, _ := json.Marshal(t)
			lit = string(enc)
		}
		out.WriteString(lit)

		sep := separator.FindString(raw)
		isKey := strings.Contains(sep, ":")
		sasl--
		if isKey && (s == "saslStart" || s == "saslContinue") {
			sasl = 10
		}
		if isKey && (secretKey.MatchString(s) || sasl > 0 && s == "payload") || !isKey && sep != "" && secretOption.MatchString(s) {
			value, n := maskValue(raw[len(sep):], `"`, "")
			out.WriteString(sep + value)
			raw = raw[len(sep)+n:]
		}
	}
}

// maskText masks the values of these fields in any other text.
func maskText(s string) string {
	if !strings.ContainsAny(s, ":= ,") {
		return s
	}
	var out strings.Builder
	for {
		m := secretField.FindStringSubmatchIndex(s)
		if m == nil {
			break
		}
		quote := ""
		for _, g := range []int{2, 4} {
			if m[g] >= 0 {
				quote = s[m[g]:m[g+1]]
			}
		}
		value, n := maskValue(s[m[1]:], quote, strings.TrimSpace(s[m[0]:m[1]]))
		out.WriteString(s[:m[1]])
		out.WriteString(value)
		s = s[m[1]+n:]
	}
	if out.Len() == 0 {
		return s
	}
	out.WriteString(s)
	return out.String()
}

var (
	openingQuote = regexp.MustCompile(`^\\*["']`)
	// Values that cannot be a password: flags, sort and index directions.
	harmless = regexp.MustCompile(`^(?:|true|false|null|undefined|-?\d{1,2}|hashed|text|2d|2dsphere|\*{8})$`)
)

// maskValue masks the value s starts with, and returns it with its length in s.
// quote is what a masked number has to be put in. s may end anywhere, as the
// server cuts long log lines.
func maskValue(s, quote, field string) (string, int) {
	var out strings.Builder
	depth, i := 0, 0
	for i < len(s) {
		start := i
		switch c := s[i]; {
		case strings.IndexByte("{[(", c) >= 0:
			depth++
			i++
		case strings.IndexByte("}])", c) >= 0:
			if depth == 0 {
				return out.String(), i
			}
			depth--
			i++
		case strings.IndexByte(" \t\r\n,:;", c) >= 0:
			if depth == 0 {
				return out.String(), i
			}
			out.WriteByte(c)
			i++
			continue
		default:
			if open := openingQuote.FindString(s[i:]); open != "" {
				n, closed := quotedLen(s[i:], open)
				if n == 0 { // the end of the string all of this is in
					return out.String(), i
				}
				text := s[i+len(open) : i+n]
				if closed {
					text = text[:len(text)-len(open)]
				}
				i += n
				if !isName(s[i:]) && !harmless.MatchString(text) {
					out.WriteString(open + maskedText)
					if closed {
						out.WriteString(open)
					}
					start = i
				}
			} else {
				n := bareLen(s[i:], depth == 0 && strings.HasSuffix(field, "="))
				if n == 0 {
					return out.String(), i
				}
				word := s[i : i+n]
				i += n
				if strings.HasPrefix(s[i:], "(") { // BinData(0, …)
					out.WriteString(word)
					continue
				}
				if !isName(s[i:]) && !harmless.MatchString(word) {
					out.WriteString(quote + maskedText + quote)
					start = i
				}
			}
		}
		out.WriteString(s[start:i])
		if depth == 0 {
			break
		}
	}
	return out.String(), i
}

// isName tells whether a string was the name of a field, from what follows it.
func isName(rest string) bool {
	return strings.HasPrefix(strings.TrimLeft(rest, " \t\r\n"), ":")
}

// quotedLen is the length of the string s starts with, quotes included. An
// opening quote with k backslashes is closed by one with as many, not counting
// escaped backslashes before it. One with fewer ends the text around it.
func quotedLen(s, open string) (n int, closed bool) {
	k, q := len(open)-1, open[len(open)-1]
	for i := len(open); i < len(s); {
		j := i
		for j < len(s) && s[j] == '\\' {
			j++
		}
		if j < len(s) && s[j] == q {
			if j-i < k {
				return i, false
			}
			if (j-i)%(2*(k+1)) == k {
				return j + 1, true
			}
		}
		i = j + 1
	}
	return len(s), false
}

// bareLen is the length of a value without quotes, which in key=value may have
// any character but a space, a quote, or the & of a URL.
func bareLen(s string, assigned bool) int {
	end := " \t\r\n\"'<>,;(){}[]:"
	if assigned {
		end = " \t\r\n\"'<>&"
	}
	i := 0
	for i < len(s) {
		if s[i] != '\\' {
			if strings.IndexByte(end, s[i]) >= 0 {
				break
			}
			i++
			continue
		}
		j := i
		for j < len(s) && s[j] == '\\' {
			j++
		}
		rest := s[j:]
		if rest == "" {
			return len(s)
		}
		if strings.IndexByte(`"'nrt`, rest[0]) >= 0 && (j-i)%2 == 1 || strings.HasPrefix(rest, "u0026") {
			break
		}
		i = j + 1
	}
	return i
}

// ── credentials in use ────────────────────────────────────────────────────────

var (
	jsonString = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)
	// Up to the last @ before the options, as splitURI: a password may hold sloppily written @, / and ?.
	uriUserinfo   = regexp.MustCompile(`(?i)(mongodb(?:\+srv)?://)(?:[^\s"'<>?]*|[^\s"'<>/@]*)@`)
	otherUserinfo = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://)[^\s"'<>?/@:]*:[^\s"'<>?/@]*@`)
	uriSecrets    = regexp.MustCompile(`(?i)((?:tlsCertificateKeyFilePassword|sslClientCertificateKeyPassword|authMechanismProperties)=)[^&\s"'<>]*`)
)

// withoutUserinfo removes the credentials of all connection strings in a text.
func withoutUserinfo(s string) string {
	if strings.Contains(s, "://") {
		s = otherUserinfo.ReplaceAllString(uriUserinfo.ReplaceAllString(s, "$1"), "$1")
	}
	if strings.Contains(s, "=") {
		s = uriSecrets.ReplaceAllString(s, "${1}"+maskedText)
	}
	return s
}

// credentials are the passwords a report is made with, to be removed from it.
type credentials struct {
	inContext  []string // pairs for strings.NewReplacer: where a password is recognizable
	everywhere []string // forms of passwords to remove wherever they occur
	words      []string // passwords that are also ordinary words
	known      *strings.Replacer
}

func (c *credentials) addURI(uri string) {
	defer func() {
		pairs := append([]string{}, c.inContext...)
		for _, form := range c.everywhere {
			pairs = append(pairs, form, maskedText)
		}
		c.known = strings.NewReplacer(pairs...)
	}()
	p, _ := splitURI(uri)
	if p.userinfo != "" {
		c.inContext = append(c.inContext, p.userinfo+"@", "", url.QueryEscape(p.userinfo+"@"), "")
	}
	if _, pw, _ := strings.Cut(p.userinfo, ":"); pw != "" {
		plain, err := url.PathUnescape(pw)
		if err != nil {
			plain = pw
		}
		c.addPassword(plain, pw)
	}
	for _, option := range []string{"tlsCertificateKeyFilePassword", "sslClientCertificateKeyPassword", "authMechanismProperties"} {
		if v := p.option(option); v != "" {
			plain, err := url.QueryUnescape(v)
			if err != nil {
				plain = v
			}
			c.addPassword(plain, v)
			if _, token, ok := strings.Cut(plain, "AWS_SESSION_TOKEN:"); ok {
				c.addPassword(token)
			}
		}
	}
}

// addPassword takes a password and other ways it was written.
func (c *credentials) addPassword(plain string, written ...string) {
	if plain == "" {
		return
	}
	escaped, _ := json.Marshal(plain) // as in a log line
	forms := append(written, plain, url.QueryEscape(plain), strings.ReplaceAll(url.QueryEscape(plain), "+", "%20"),
		url.PathEscape(plain), string(escaped[1:len(escaped)-1]))
	for _, form := range forms {
		c.inContext = append(c.inContext, ":"+form+"@", ":"+maskedText+"@")
	}
	if telling(plain) {
		c.everywhere = append(c.everywhere, forms...)
	} else {
		c.words = append(c.words, plain)
	}
}

// telling tells passwords from words. A password such as "admin" is left alone
// where nothing says it is one: masking every "admin" would spoil the data, and
// tell the reader what the password is.
func telling(password string) bool {
	var letters, others bool
	for _, r := range password {
		if unicode.IsLetter(r) {
			letters = true
		} else {
			others = true
		}
	}
	return len(password) >= 12 || len(password) >= 8 && letters && others
}

// removeKnown removes the credentials in use from a text.
func (c *credentials) removeKnown(s string) string { return c.known.Replace(s) }

// clean removes from a JSON text the credentials in use, those in connection
// strings, and the values of fields that hold a password by their name.
func (c *credentials) clean(raw []byte) ([]byte, error) {
	out := []byte(maskJSON(string(raw), func(s string) string { return maskText(withoutUserinfo(c.removeKnown(s))) }))
	if !json.Valid(out) {
		return nil, errors.New("the answer could not be cleaned of passwords")
	}
	return out, nil
}

func (c *credentials) cleanText(s string) string {
	raw, _ := json.Marshal(s)
	raw, err := c.clean(raw)
	if err != nil {
		return err.Error()
	}
	_ = json.Unmarshal(raw, &s)
	return s
}

// verify fails if there is still a password in a JSON text.
func (c *credentials) verify(raw []byte) error {
	for _, lit := range jsonString.FindAll(raw, -1) {
		var s string
		_ = json.Unmarshal(lit, &s)
		if uriUserinfo.MatchString(s) {
			return errors.New("it had a connection string with credentials in it")
		}
		for _, form := range c.everywhere {
			if strings.Contains(s, form) {
				return errors.New("it had a password in it")
			}
		}
	}
	return nil
}

// wordsIn tells whether a password that is an ordinary word is in the data.
func (c *credentials) wordsIn(raw []byte) bool {
	for _, w := range c.words {
		if bytes.Contains(raw, []byte(w)) {
			return true
		}
	}
	return false
}

// ── HTML exports of the web UI ────────────────────────────────────────────────

// maskHeader is set on the requests the page makes for an export.
const maskHeader = "X-Mask-Secrets"

// maskOnRequest masks the secrets in the JSON answers to such requests.
func maskOnRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(maskHeader) == "" {
			next.ServeHTTP(w, r)
			return
		}
		answer := &memResponse{header: w.Header(), code: http.StatusOK}
		next.ServeHTTP(answer, r)
		body := answer.body.Bytes()
		if strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
			known := func(s string) string { return s }
			if cluster != nil { // the page removes the passwords it knows, and this is not one of them
				known = cluster.secrets().removeKnown
			}
			if body = []byte(maskJSON(string(body), func(s string) string { return maskText(withoutUserinfo(known(s))) })); !json.Valid(body) {
				jsonErr(w, "the answer could not be cleaned of passwords", http.StatusInternalServerError)
				return
			}
		}
		w.WriteHeader(answer.code)
		_, _ = w.Write(body)
	})
}
