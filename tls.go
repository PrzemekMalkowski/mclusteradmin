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

// Self-signed certificate generation.

package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net"
	"os"
	"time"
)

const selfSignedOrg = "MClusterAdmin"

// ensureCertificate makes sure a certificate / key pair exists, generating a
// self-signed one when there is none. It reports whether the pair in use is
// self-signed by this tool.
//
// Files that this tool did not create are never overwritten: a mistyped --key
// must not cost the user their certificate.
func ensureCertificate(certFile, keyFile string) (selfSigned bool, err error) {
	_, certErr := os.Stat(certFile)
	_, keyErr := os.Stat(keyFile)
	switch {
	case certErr == nil && keyErr == nil:
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return false, fmt.Errorf("cannot load %s / %s: %w", certFile, keyFile, err)
		}
		cert, err := x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			return false, fmt.Errorf("cannot parse %s: %w", certFile, err)
		}
		ours := len(cert.Subject.Organization) == 1 && cert.Subject.Organization[0] == selfSignedOrg
		if time.Now().Before(cert.NotAfter) {
			debugLog("Using existing certificate: %s, %s", certFile, keyFile)
			return ours, nil
		}
		if !ours {
			log.Printf("⚠️  Certificate %s expired on %s", certFile, cert.NotAfter.Format("2006-01-02"))
			return false, nil
		}
		log.Printf("Self-signed certificate %s has expired — generating a new one", certFile)
	case errors.Is(certErr, os.ErrNotExist) && errors.Is(keyErr, os.ErrNotExist):
		// generate below
	case certErr == nil:
		return false, fmt.Errorf("found certificate %s but cannot read key %s: %w", certFile, keyFile, keyErr)
	case keyErr == nil:
		return false, fmt.Errorf("found key %s but cannot read certificate %s: %w", keyFile, certFile, certErr)
	default:
		return false, certErr
	}
	return true, generateSelfSignedCert(certFile, keyFile)
}

func generateSelfSignedCert(certFile, keyFile string) error {
	debugLog("Generating self-signed certificate: %s, %s", certFile, keyFile)

	// Generate RSA key
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("failed to generate private key: %w", err)
	}

	// Create certificate template
	cert := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), // browsers reject a reused issuer + serial
		Subject: pkix.Name{
			Organization: []string{selfSignedOrg},
			CommonName:   "localhost",
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().AddDate(1, 0, 0), // Valid for 1 year
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
	}

	// Create certificate
	certBytes, err := x509.CreateCertificate(rand.Reader, &cert, &cert, &privateKey.PublicKey, privateKey)
	if err != nil {
		return fmt.Errorf("failed to create certificate: %w", err)
	}

	// Write certificate to file
	certPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: certBytes,
	})
	if err := os.WriteFile(certFile, certPEM, 0644); err != nil {
		return fmt.Errorf("failed to write certificate file: %w", err)
	}

	// Write private key to file
	keyBytes, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		return fmt.Errorf("failed to marshal private key: %w", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: keyBytes,
	})
	if err := os.WriteFile(keyFile, keyPEM, 0600); err != nil {
		return fmt.Errorf("failed to write key file: %w", err)
	}

	log.Printf("✅ Self-signed certificate generated: %s, %s", certFile, keyFile)
	return nil
}
