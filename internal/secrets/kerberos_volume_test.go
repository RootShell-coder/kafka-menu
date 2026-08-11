package secrets

import (
	"errors"
	"os"
	"runtime"
	"strings"
	"testing"
)

func TestKerberosVolumeWriteOnlyLifecycleAndResolve(t *testing.T) {
	volume, err := OpenKerberosVolume(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	config := []byte("[libdefaults]\n default_realm = EXAMPLE.COM\n")
	if err := volume.Add("team-config", KerberosConfig, config); err != nil {
		t.Fatal(err)
	}
	if err := volume.Add("team-keytab", KerberosKeytab, []byte{0x05, 0x02, 0x00, 0x01}); err != nil {
		t.Fatal(err)
	}
	configPath, keytabPath, ccachePath, err := volume.ResolveKerberosPaths("team-config", "team-keytab", "")
	if err != nil || configPath == "" || keytabPath == "" || ccachePath != "" {
		t.Fatalf("paths=(%q,%q,%q) err=%v", configPath, keytabPath, ccachePath, err)
	}
	for _, path := range []string{configPath, keytabPath} {
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			t.Fatalf("material %s mode=%v err=%v", path, info.Mode().Perm(), err)
		}
	}
	if err := volume.ReplaceWithCommit("team-config", KerberosConfig, []byte("[libdefaults]\n dns_lookup_kdc = false\n"), nil); err != nil {
		t.Fatal(err)
	}
	if err := volume.DeleteWithCommit("team-keytab", KerberosKeytab, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := volume.ResolveKerberosPaths("team-config", "team-keytab", ""); err == nil {
		t.Fatal("deleted keytab remained resolvable")
	}
}

func TestKerberosVolumeRollsBackMetadataFailure(t *testing.T) {
	volume, err := OpenKerberosVolume(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	first := []byte("[libdefaults]\n default_realm = FIRST\n")
	second := []byte("[libdefaults]\n default_realm = SECOND\n")
	commitErr := errors.New("metadata commit failed")
	if err := volume.Add("config", KerberosConfig, first); err != nil {
		t.Fatal(err)
	}
	if err := volume.ReplaceWithCommit("config", KerberosConfig, second, func() error { return commitErr }); !errors.Is(err, commitErr) {
		t.Fatalf("replace error=%v", err)
	}
	path, _ := volume.materialPath("config", KerberosConfig)
	content, _ := os.ReadFile(path)
	if string(content) != string(first) {
		t.Fatalf("replace rollback content=%q", content)
	}
	if err := volume.DeleteWithCommit("config", KerberosConfig, func() error { return commitErr }); !errors.Is(err, commitErr) {
		t.Fatalf("delete error=%v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("delete rollback did not restore material: %v", err)
	}
}

func TestKerberosVolumeRejectsUnsafeOrInvalidMaterial(t *testing.T) {
	volume, err := OpenKerberosVolume(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		id       string
		kind     KerberosMaterialKind
		material []byte
	}{
		{id: "../escape", kind: KerberosConfig, material: []byte("[libdefaults]\n")},
		{id: "config", kind: "unknown", material: []byte("data")},
		{id: "config", kind: KerberosConfig, material: []byte("not a krb5 config")},
		{id: "keytab", kind: KerberosKeytab, material: nil},
		{id: "ccache", kind: KerberosCCache, material: []byte(strings.Repeat("x", maximumKerberosMaterialBytes+1))},
	}
	for _, test := range tests {
		if err := volume.Add(test.id, test.kind, test.material); err == nil {
			t.Fatalf("unsafe material accepted: %#v", test)
		}
	}
}
