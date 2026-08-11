package secrets

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

type KerberosMaterialKind string

const (
	KerberosConfig KerberosMaterialKind = "config"
	KerberosKeytab KerberosMaterialKind = "keytab"
	KerberosCCache KerberosMaterialKind = "ccache"

	maximumKerberosMaterialBytes = 4 << 20
)

type KerberosVolume struct {
	root string
}

func OpenKerberosVolume(root string) (*KerberosVolume, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, fmt.Errorf("kerberos volume directory is required")
	}
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("kerberos volume directory must be absolute")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create kerberos volume: %w", err)
	}
	if err := os.Chmod(root, 0o700); err != nil {
		return nil, fmt.Errorf("set kerberos volume permissions: %w", err)
	}
	return &KerberosVolume{root: root}, nil
}

func (v *KerberosVolume) Add(id string, kind KerberosMaterialKind, material []byte) error {
	return v.AddWithCommit(id, kind, material, nil)
}

func (v *KerberosVolume) AddWithCommit(id string, kind KerberosMaterialKind, material []byte, commit func() error) error {
	if err := validateKerberosMaterial(kind, material); err != nil {
		return err
	}
	path, err := v.materialPath(id, kind)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("kerberos material already exists")
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect kerberos material: %w", err)
	}
	if err := writeCertificateAtomically(path, material); err != nil {
		return err
	}
	if commit != nil {
		if err := commit(); err != nil {
			if rollbackErr := os.Remove(path); rollbackErr != nil && !os.IsNotExist(rollbackErr) {
				return fmt.Errorf("commit kerberos metadata failed and file rollback failed: %w", err)
			}
			return err
		}
	}
	return nil
}

func (v *KerberosVolume) ReplaceWithCommit(id string, kind KerberosMaterialKind, material []byte, commit func() error) error {
	if err := validateKerberosMaterial(kind, material); err != nil {
		return err
	}
	path, err := v.materialPath(id, kind)
	if err != nil {
		return err
	}
	previous, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("kerberos material was not found")
		}
		return fmt.Errorf("load previous kerberos material: %w", err)
	}
	if err := writeCertificateAtomically(path, material); err != nil {
		return err
	}
	if commit != nil {
		if err := commit(); err != nil {
			if rollbackErr := writeCertificateAtomically(path, previous); rollbackErr != nil {
				return fmt.Errorf("commit kerberos metadata failed and file rollback failed: %w", err)
			}
			return err
		}
	}
	return nil
}

func (v *KerberosVolume) DeleteWithCommit(id string, kind KerberosMaterialKind, commit func() error) error {
	path, err := v.materialPath(id, kind)
	if err != nil {
		return err
	}
	previous, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("kerberos material was not found")
		}
		return fmt.Errorf("load kerberos material: %w", err)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("delete kerberos material: %w", err)
	}
	if commit != nil {
		if err := commit(); err != nil {
			if rollbackErr := writeCertificateAtomically(path, previous); rollbackErr != nil {
				return fmt.Errorf("commit kerberos deletion failed and file rollback failed: %w", err)
			}
			return err
		}
	}
	return nil
}

func (v *KerberosVolume) ResolveKerberosPaths(configRef, keytabRef, ccacheRef string) (string, string, string, error) {
	configPath, err := v.requiredMaterialPath(configRef, KerberosConfig)
	if err != nil {
		return "", "", "", err
	}
	keytabPath, err := v.optionalMaterialPath(keytabRef, KerberosKeytab)
	if err != nil {
		return "", "", "", err
	}
	ccachePath, err := v.optionalMaterialPath(ccacheRef, KerberosCCache)
	if err != nil {
		return "", "", "", err
	}
	return configPath, keytabPath, ccachePath, nil
}

func (v *KerberosVolume) requiredMaterialPath(id string, kind KerberosMaterialKind) (string, error) {
	if strings.TrimSpace(id) == "" {
		return "", fmt.Errorf("kerberos %s reference is required", kind)
	}
	return v.existingMaterialPath(id, kind)
}

func (v *KerberosVolume) optionalMaterialPath(id string, kind KerberosMaterialKind) (string, error) {
	if strings.TrimSpace(id) == "" {
		return "", nil
	}
	return v.existingMaterialPath(id, kind)
}

func (v *KerberosVolume) existingMaterialPath(id string, kind KerberosMaterialKind) (string, error) {
	path, err := v.materialPath(id, kind)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", fmt.Errorf("kerberos %s material was not found", kind)
		}
		return "", fmt.Errorf("inspect kerberos material: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("kerberos material is not a regular file")
	}
	return path, nil
}

func (v *KerberosVolume) materialPath(id string, kind KerberosMaterialKind) (string, error) {
	if v == nil || v.root == "" {
		return "", fmt.Errorf("kerberos volume is not configured")
	}
	id = strings.ToLower(strings.TrimSpace(id))
	if !certificateIDPattern.MatchString(id) {
		return "", fmt.Errorf("kerberos material id is invalid")
	}
	switch kind {
	case KerberosConfig, KerberosKeytab, KerberosCCache:
	default:
		return "", fmt.Errorf("kerberos material kind is invalid")
	}
	return filepath.Join(v.root, id+"."+string(kind)), nil
}

func validateKerberosMaterial(kind KerberosMaterialKind, material []byte) error {
	if len(material) == 0 || len(material) > maximumKerberosMaterialBytes {
		return fmt.Errorf("kerberos material must contain 1..%d bytes", maximumKerberosMaterialBytes)
	}
	switch kind {
	case KerberosConfig:
		if !utf8.Valid(material) || !strings.Contains(strings.ToLower(string(material)), "[libdefaults]") {
			return fmt.Errorf("kerberos config material is invalid")
		}
	case KerberosKeytab, KerberosCCache:
	default:
		return fmt.Errorf("kerberos material kind is invalid")
	}
	return nil
}
