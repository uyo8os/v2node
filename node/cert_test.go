package node

import (
	"os"
	"path/filepath"
	"testing"

	panel "github.com/wyx2685/v2node/api/v2board"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
)

func TestRemoteCertRotation(t *testing.T) {
	dir := t.TempDir()
	info := &panel.CertInfo{
		CertMode: "remote",
		CertFile: filepath.Join(dir, "cert.pem"),
		KeyFile:  filepath.Join(dir, "key.pem"),
	}
	c := &Controller{info: &panel.NodeInfo{Common: &panel.CommonNode{CertInfo: info}}}
	generate := func() (string, string) {
		t.Helper()
		pair, err := cert.Generate(nil)
		if err != nil {
			t.Fatal(err)
		}
		crt, key := pair.ToPEM()
		return string(crt), string(key)
	}
	checkFiles := func(crt, key string) {
		t.Helper()
		for path, want := range map[string]string{info.CertFile: crt, info.KeyFile: key} {
			got, err := os.ReadFile(path)
			if err != nil || string(got) != want {
				t.Fatalf("unexpected contents for %s (read error: %v)", path, err)
			}
		}
	}
	oldCert, oldKey := generate()
	info.TlsCert, info.TlsKey = oldCert, oldKey
	if err := c.requestCert(); err != nil {
		t.Fatal(err)
	}
	newCert, newKey := generate()
	info.TlsCert = newCert
	if err := c.requestCert(); err == nil {
		t.Fatal("accepted a certificate with the previous private key")
	}
	checkFiles(oldCert, oldKey)
	info.TlsKey = newKey
	if err := c.requestCert(); err != nil {
		t.Fatal(err)
	}
	checkFiles(newCert, newKey)
}
