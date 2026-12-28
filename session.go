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

// Keeps a connection across reloads of the page. The browser tab holds it, but
// encrypted: only this process has the key, so that no password is readable in
// the storage of the browser, and none of it is of use once the process ends.

package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"sync"
)

const maxSessionBytes = 1 << 20

var sessionCipher = sync.OnceValue(func() cipher.AEAD {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		panic(err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		panic(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		panic(err)
	}
	return gcm
})

// handleSessionSeal encrypts the request body, a JSON text.
func handleSessionSeal(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxSessionBytes))
	if err != nil || !json.Valid(body) {
		jsonErr(w, "no valid session", http.StatusBadRequest)
		return
	}
	gcm := sessionCipher()
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		jsonErr(w, err.Error(), http.StatusInternalServerError)
		return
	}
	jsonOK(w, map[string]string{"sealed": base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, body, nil))})
}

// handleSessionOpen is the reverse. It fails for what another process encrypted.
func handleSessionOpen(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2*maxSessionBytes))
	if err != nil {
		jsonErr(w, "no valid session", http.StatusBadRequest)
		return
	}
	gcm := sessionCipher()
	sealed, err := base64.StdEncoding.DecodeString(string(body))
	if err == nil && len(sealed) >= gcm.NonceSize() {
		body, err = gcm.Open(nil, sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():], nil)
	} else {
		body = nil
	}
	if err != nil || body == nil {
		jsonErr(w, "the session has ended", http.StatusGone)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	jsonOK(w, json.RawMessage(body))
}
