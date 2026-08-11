package secrets

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCertificateVolumeSupportsAddReplaceAndDelete(t *testing.T) {
	volume, err := OpenCertificateVolume(t.TempDir())
	if err != nil {
		t.Fatalf("open certificate volume: %v", err)
	}
	certificatePEM, _ := testCertificatePEM(t)
	if err := volume.Add("team-a-ca", CertificateCA, certificatePEM); err != nil {
		t.Fatalf("add certificate: %v", err)
	}
	if err := volume.Add("team-a-ca", CertificateCA, certificatePEM); err == nil {
		t.Fatal("expected duplicate certificate add to fail")
	}
	if err := volume.Replace("team-a-ca", CertificateCA, certificatePEM); err != nil {
		t.Fatalf("replace certificate: %v", err)
	}
	path, err := volume.materialPath("team-a-ca", CertificateCA)
	if err != nil {
		t.Fatalf("certificate path: %v", err)
	}
	content, err := os.ReadFile(path)
	if err != nil || string(content) != string(certificatePEM) {
		t.Fatalf("atomic replacement content=%q err=%v", content, err)
	}
	if filepath.Base(path) != "team-a-ca.ca.pem" {
		t.Fatalf("unexpected certificate file name: %q", path)
	}
	if err := volume.Delete("team-a-ca", CertificateCA); err != nil {
		t.Fatalf("delete certificate: %v", err)
	}
}

func TestCertificateVolumeRollsBackFailedMetadataCommit(t *testing.T) {
	volume, err := OpenCertificateVolume(t.TempDir())
	if err != nil {
		t.Fatalf("open certificate volume: %v", err)
	}
	first, _ := testCertificatePEM(t)
	second, _ := testCertificatePEM(t)
	commitErr := errors.New("metadata failed")
	if err := volume.AddWithCommit("rollback-ca", CertificateCA, first, func() error { return commitErr }); !errors.Is(err, commitErr) {
		t.Fatalf("add error = %v", err)
	}
	path, _ := volume.materialPath("rollback-ca", CertificateCA)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("failed add left file: %v", err)
	}
	if err := volume.Add("rollback-ca", CertificateCA, first); err != nil {
		t.Fatalf("add initial: %v", err)
	}
	if err := volume.ReplaceWithCommit("rollback-ca", CertificateCA, second, func() error { return commitErr }); !errors.Is(err, commitErr) {
		t.Fatalf("replace error = %v", err)
	}
	content, err := os.ReadFile(path)
	if err != nil || string(content) != string(first) {
		t.Fatalf("replace rollback content mismatch: %v", err)
	}
	if err := volume.DeleteWithCommit("rollback-ca", CertificateCA, func() error { return commitErr }); !errors.Is(err, commitErr) {
		t.Fatalf("delete error = %v", err)
	}
	content, err = os.ReadFile(path)
	if err != nil || string(content) != string(first) {
		t.Fatalf("delete rollback content mismatch: %v", err)
	}
}

func TestCertificateVolumeRejectsTraversalAndInvalidKinds(t *testing.T) {
	volume, err := OpenCertificateVolume(t.TempDir())
	if err != nil {
		t.Fatalf("open certificate volume: %v", err)
	}
	certificatePEM, _ := testCertificatePEM(t)
	for _, test := range []struct {
		id   string
		kind CertificateKind
		data []byte
	}{
		{id: "../outside", kind: CertificateCA, data: certificatePEM},
		{id: "valid", kind: "unknown", data: []byte("value")},
	} {
		if err := volume.Add(test.id, test.kind, test.data); err == nil {
			t.Fatalf("expected invalid material %q/%q to fail", test.id, test.kind)
		}
	}
}

func TestCertificateVolumeRejectsMalformedPEM(t *testing.T) {
	volume, err := OpenCertificateVolume(t.TempDir())
	if err != nil {
		t.Fatalf("open certificate volume: %v", err)
	}
	for _, test := range []struct {
		kind CertificateKind
		data []byte
	}{
		{kind: CertificateCA, data: []byte("not a certificate")},
		{kind: CertificateClientCert, data: []byte("not a certificate")},
		{kind: CertificateClientKey, data: []byte("not a private key")},
	} {
		if err := volume.Add("team-a-"+string(test.kind), test.kind, test.data); err == nil {
			t.Fatalf("expected malformed %s to be rejected", test.kind)
		}
	}
}

func TestCertificateVolumeBuildTLSConfigUsesLogicalReferences(t *testing.T) {
	volume, err := OpenCertificateVolume(t.TempDir())
	if err != nil {
		t.Fatalf("open certificate volume: %v", err)
	}
	certPEM, keyPEM := testCertificatePEM(t)
	for _, material := range []struct {
		id   string
		kind CertificateKind
		data []byte
	}{
		{id: "team-a-ca", kind: CertificateCA, data: certPEM},
		{id: "team-a-client", kind: CertificateClientCert, data: certPEM},
		{id: "team-a-client", kind: CertificateClientKey, data: keyPEM},
	} {
		if err := volume.Add(material.id, material.kind, material.data); err != nil {
			t.Fatalf("add %s: %v", material.kind, err)
		}
	}
	config, configured, err := volume.BuildTLSConfig("team-a-ca", "team-a-client", "team-a-client")
	if err != nil {
		t.Fatalf("build TLS config: %v", err)
	}
	if !configured || config.RootCAs == nil || len(config.Certificates) != 1 {
		t.Fatalf("unexpected TLS config: %#v", config)
	}
}
