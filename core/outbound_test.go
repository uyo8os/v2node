package core

import (
	"testing"

	"github.com/xtls/xray-core/proxy/freedom"
)

func TestBlockOutbound(t *testing.T) {
	outbound, err := buildBlockOutbound()
	if err != nil {
		t.Fatal(err)
	}
	settings, err := outbound.ProxySettings.GetInstance()
	if err != nil {
		t.Fatal(err)
	}
	config, ok := settings.(*freedom.Config)
	if outbound.Tag != "block" || !ok || len(config.Firewall) != 1 {
		t.Fatalf("unexpected block outbound: %v", outbound)
	}
	rule := config.Firewall[0]
	if rule.Action != freedom.RuleAction_Block || len(rule.Networks) != 0 || rule.PortList != nil || len(rule.Ip) != 0 {
		t.Fatalf("expected an unconditional block rule, got %v", rule)
	}
}
