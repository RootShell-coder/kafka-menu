package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"path/filepath"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/secrets"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type certificateManagerStoreFake struct {
	material     storage.CertificateMaterial
	clusters     []storage.Cluster
	createErr    error
	touchErr     error
	deleteErr    error
	createCalls  int
	touchCalls   int
	deleteCalls  int
	listUseCalls int
}

func (f *certificateManagerStoreFake) GetCertificateMaterial(context.Context, string) (storage.CertificateMaterial, error) {
	return f.material, nil
}

func (f *certificateManagerStoreFake) CreateCertificateMaterialWithAudit(_ context.Context, material storage.CertificateMaterial, _ storage.AuditEvent) error {
	f.createCalls++
	if f.createErr == nil {
		f.material = material
	}
	return f.createErr
}

func (f *certificateManagerStoreFake) TouchCertificateMaterialWithAudit(context.Context, string, storage.AuditEvent) error {
	f.touchCalls++
	return f.touchErr
}

func (f *certificateManagerStoreFake) DeleteCertificateMaterialWithAudit(context.Context, string, storage.AuditEvent) error {
	f.deleteCalls++
	return f.deleteErr
}

func (f *certificateManagerStoreFake) ListClustersUsingCertificate(context.Context, string) ([]storage.Cluster, error) {
	f.listUseCalls++
	return append([]storage.Cluster(nil), f.clusters...), nil
}

type certificateTesterFake struct {
	err   error
	calls int
}

func (f *certificateTesterFake) TestConnection(context.Context, kafka.ClusterConfig) (kafka.ClusterInfo, error) {
	f.calls++
	return kafka.ClusterInfo{}, f.err
}

func TestCertificateManagerAddRollsBackFileWhenMetadataCommitFails(t *testing.T) {
	volume := openCertificateTestVolume(t)
	store := &certificateManagerStoreFake{createErr: errors.New("metadata unavailable")}
	manager := newCertificateManager(volume, store, nil, time.Second)
	if err := manager.Add(context.Background(), "matrix-ca", string(secrets.CertificateCA), testCertificatePEM(t, "initial"), storage.AuditEvent{}); !errors.Is(err, store.createErr) {
		t.Fatalf("Add() error = %v", err)
	}
	if store.createCalls != 1 {
		t.Fatalf("metadata create calls = %d", store.createCalls)
	}
	if _, _, err := volume.BuildTLSConfig("matrix-ca", "", ""); err == nil || err.Error() != "certificate material was not found" {
		t.Fatalf("rolled-back material error = %v", err)
	}
}

func TestCertificateManagerFailedConnectionRestoresPreviousMaterial(t *testing.T) {
	volume := openCertificateTestVolume(t)
	original := testCertificatePEM(t, "original")
	if err := volume.Add("matrix-ca", secrets.CertificateCA, original); err != nil {
		t.Fatalf("seed CA: %v", err)
	}
	store := &certificateManagerStoreFake{
		material: storage.CertificateMaterial{ID: "matrix-ca", Kind: string(secrets.CertificateCA)},
		clusters: []storage.Cluster{{ID: "tls", Name: "TLS", BootstrapServers: "localhost:29193", KafkaVersion: "4.0.0", TLSEnabled: true, Enabled: true, SecretRef: "postgres:kafka/tls"}},
	}
	tester := &certificateTesterFake{err: errors.New("candidate trust failed")}
	manager := newCertificateManager(volume, store, tester, time.Second)
	if err := manager.Replace(context.Background(), "matrix-ca", testCertificatePEM(t, "candidate"), storage.AuditEvent{}); err == nil {
		t.Fatal("Replace() unexpectedly succeeded")
	}
	if tester.calls != 1 || store.touchCalls != 0 || store.listUseCalls != 1 {
		t.Fatalf("tester=%d touch=%d list=%d", tester.calls, store.touchCalls, store.listUseCalls)
	}
	config, _, err := volume.BuildTLSConfig("matrix-ca", "", "")
	if err != nil {
		t.Fatalf("load restored CA: %v", err)
	}
	pool := config.RootCAs.Subjects()
	originalBlock, _ := pem.Decode(original)
	originalCert, _ := x509.ParseCertificate(originalBlock.Bytes)
	if len(pool) != 1 || string(pool[0]) != string(originalCert.RawSubject) {
		t.Fatal("failed replacement did not restore the original CA")
	}
}

func TestCertificateManagerRejectsDeletionWhileReferenced(t *testing.T) {
	volume := openCertificateTestVolume(t)
	if err := volume.Add("matrix-ca", secrets.CertificateCA, testCertificatePEM(t, "referenced")); err != nil {
		t.Fatalf("seed CA: %v", err)
	}
	store := &certificateManagerStoreFake{material: storage.CertificateMaterial{ID: "matrix-ca", Kind: string(secrets.CertificateCA), ReferenceCount: 1}}
	manager := newCertificateManager(volume, store, nil, time.Second)
	if err := manager.Delete(context.Background(), "matrix-ca", storage.AuditEvent{}); !errors.Is(err, storage.ErrCertificateMaterialInUse) {
		t.Fatalf("Delete() error = %v", err)
	}
	if store.deleteCalls != 0 {
		t.Fatalf("metadata delete calls = %d", store.deleteCalls)
	}
	if _, _, err := volume.BuildTLSConfig("matrix-ca", "", ""); err != nil {
		t.Fatalf("referenced CA was removed: %v", err)
	}
}

func openCertificateTestVolume(t *testing.T) *secrets.CertificateVolume {
	t.Helper()
	volume, err := secrets.OpenCertificateVolume(filepath.Join(t.TempDir(), "certificates"))
	if err != nil {
		t.Fatalf("open certificate volume: %v", err)
	}
	return volume
}

func testCertificatePEM(t *testing.T, commonName string) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
