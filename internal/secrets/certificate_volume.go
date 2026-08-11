package secrets

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

type CertificateKind string

const (
	CertificateCA         CertificateKind = "ca"
	CertificateClientCert CertificateKind = "client-cert"
	CertificateClientKey  CertificateKind = "client-key"
)

var certificateIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,127}$`)

// CertificateVolume stores material behind server-owned logical IDs. It never
// exposes a read operation; callers may only create, replace or remove files.
type CertificateVolume struct {
	root string
}

// BuildTLSConfig loads only server-owned material IDs and returns a prepared
// transport config. It is not exposed through the HTTP API.
func (v *CertificateVolume) BuildTLSConfig(caRef, clientCertRef, clientKeyRef string) (*tls.Config, bool, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	configured := false

	if strings.TrimSpace(caRef) != "" {
		caPEM, err := v.readMaterial(caRef, CertificateCA)
		if err != nil {
			return nil, false, err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caPEM) {
			return nil, false, fmt.Errorf("certificate authority material is invalid")
		}
		config.RootCAs = roots
		configured = true
	}

	certConfigured := strings.TrimSpace(clientCertRef) != ""
	keyConfigured := strings.TrimSpace(clientKeyRef) != ""
	if certConfigured != keyConfigured {
		return nil, false, fmt.Errorf("client certificate and private key references must be configured together")
	}
	if certConfigured {
		certPEM, err := v.readMaterial(clientCertRef, CertificateClientCert)
		if err != nil {
			return nil, false, err
		}
		keyPEM, err := v.readMaterial(clientKeyRef, CertificateClientKey)
		if err != nil {
			return nil, false, err
		}
		certificate, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, false, fmt.Errorf("client certificate or private key material is invalid")
		}
		config.Certificates = []tls.Certificate{certificate}
		configured = true
	}

	return config, configured, nil
}

func (v *CertificateVolume) ValidateTLSMaterials(caRef, clientCertRef, clientKeyRef string) error {
	_, _, err := v.BuildTLSConfig(caRef, clientCertRef, clientKeyRef)
	return err
}

func OpenCertificateVolume(root string) (*CertificateVolume, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, fmt.Errorf("certificate volume directory is required")
	}
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("certificate volume directory must be absolute")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create certificate volume: %w", err)
	}
	if err := os.Chmod(root, 0o700); err != nil {
		return nil, fmt.Errorf("set certificate volume permissions: %w", err)
	}
	return &CertificateVolume{root: root}, nil
}

func (v *CertificateVolume) Add(id string, kind CertificateKind, material []byte) error {
	return v.AddWithCommit(id, kind, material, nil)
}

func (v *CertificateVolume) AddWithCommit(id string, kind CertificateKind, material []byte, commit func() error) error {
	if err := validateCertificatePEM(kind, material); err != nil {
		return err
	}
	path, err := v.materialPath(id, kind)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("certificate material already exists")
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect certificate material: %w", err)
	}
	if err := writeCertificateAtomically(path, material); err != nil {
		return err
	}
	if commit != nil {
		if err := commit(); err != nil {
			if rollbackErr := os.Remove(path); rollbackErr != nil && !os.IsNotExist(rollbackErr) {
				return fmt.Errorf("commit certificate metadata failed and file rollback failed: %w", err)
			}
			return err
		}
	}
	return nil
}

func (v *CertificateVolume) Replace(id string, kind CertificateKind, material []byte) error {
	return v.ReplaceWithCommit(id, kind, material, nil)
}

func (v *CertificateVolume) ReplaceWithCommit(id string, kind CertificateKind, material []byte, commit func() error) error {
	if err := validateCertificatePEM(kind, material); err != nil {
		return err
	}
	path, err := v.materialPath(id, kind)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(path); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("certificate material was not found")
		}
		return fmt.Errorf("inspect certificate material: %w", err)
	}
	previous, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("load previous certificate material: %w", err)
	}
	if err := writeCertificateAtomically(path, material); err != nil {
		return err
	}
	if commit != nil {
		if err := commit(); err != nil {
			if rollbackErr := writeCertificateAtomically(path, previous); rollbackErr != nil {
				return fmt.Errorf("commit certificate metadata failed and file rollback failed: %w", err)
			}
			return err
		}
	}
	return nil
}

func (v *CertificateVolume) Delete(id string, kind CertificateKind) error {
	return v.DeleteWithCommit(id, kind, nil)
}

func (v *CertificateVolume) DeleteWithCommit(id string, kind CertificateKind, commit func() error) error {
	path, err := v.materialPath(id, kind)
	if err != nil {
		return err
	}
	previous, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("certificate material was not found")
		}
		return fmt.Errorf("load certificate material: %w", err)
	}
	if err := os.Remove(path); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("certificate material was not found")
		}
		return fmt.Errorf("delete certificate material: %w", err)
	}
	if commit != nil {
		if err := commit(); err != nil {
			if rollbackErr := writeCertificateAtomically(path, previous); rollbackErr != nil {
				return fmt.Errorf("commit certificate deletion failed and file rollback failed: %w", err)
			}
			return err
		}
	}
	return nil
}

func (v *CertificateVolume) materialPath(id string, kind CertificateKind) (string, error) {
	if v == nil || v.root == "" {
		return "", fmt.Errorf("certificate volume is not configured")
	}
	id = strings.ToLower(strings.TrimSpace(id))
	if !certificateIDPattern.MatchString(id) {
		return "", fmt.Errorf("certificate material id is invalid")
	}
	switch kind {
	case CertificateCA, CertificateClientCert, CertificateClientKey:
	default:
		return "", fmt.Errorf("certificate material kind is invalid")
	}
	return filepath.Join(v.root, id+"."+string(kind)+".pem"), nil
}

func (v *CertificateVolume) readMaterial(id string, kind CertificateKind) ([]byte, error) {
	path, err := v.materialPath(id, kind)
	if err != nil {
		return nil, err
	}
	material, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("certificate material was not found")
		}
		return nil, fmt.Errorf("load certificate material: %w", err)
	}
	return material, nil
}

func validateCertificatePEM(kind CertificateKind, material []byte) error {
	if len(material) == 0 {
		return fmt.Errorf("certificate material is required")
	}
	switch kind {
	case CertificateCA:
		return validateCAPEM(material)
	case CertificateClientCert:
		return validateClientCertificatePEM(material)
	case CertificateClientKey:
		return validatePrivateKeyPEM(material)
	default:
		return fmt.Errorf("certificate material kind is invalid")
	}
}

func validateCAPEM(material []byte) error {
	found := false
	for len(material) > 0 {
		block, rest := pem.Decode(material)
		material = rest
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !certificate.IsCA {
			return fmt.Errorf("certificate authority material is invalid")
		}
		found = true
	}
	if !found {
		return fmt.Errorf("certificate authority material is invalid")
	}
	return nil
}

func validateClientCertificatePEM(material []byte) error {
	found := false
	for len(material) > 0 {
		block, rest := pem.Decode(material)
		material = rest
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return fmt.Errorf("client certificate material is invalid")
		}
		found = true
	}
	if !found {
		return fmt.Errorf("client certificate material is invalid")
	}
	return nil
}

func validatePrivateKeyPEM(material []byte) error {
	for len(material) > 0 {
		block, rest := pem.Decode(material)
		material = rest
		if block == nil {
			break
		}
		switch block.Type {
		case "RSA PRIVATE KEY":
			if _, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
				return nil
			}
		case "EC PRIVATE KEY":
			if _, err := x509.ParseECPrivateKey(block.Bytes); err == nil {
				return nil
			}
		case "PRIVATE KEY":
			if _, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
				return nil
			}
		}
	}
	return fmt.Errorf("client private key material is invalid")
}

func writeCertificateAtomically(path string, material []byte) error {
	if len(material) == 0 {
		return fmt.Errorf("certificate material is required")
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".certificate-*")
	if err != nil {
		return fmt.Errorf("create certificate temporary file: %w", err)
	}
	temporaryPath := temporary.Name()
	defer os.Remove(temporaryPath)
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("set certificate file permissions: %w", err)
	}
	if _, err := temporary.Write(material); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write certificate material: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("sync certificate material: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close certificate material: %w", err)
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return fmt.Errorf("replace certificate material: %w", err)
	}
	return nil
}
