package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestServeTrackerScriptsAndTenantPrelude(t *testing.T) {
	apiVersion = "v1"
	cfg := Configuration{StaticDirectory: "static"}

	// Seed in-memory site_configs cache on gTlsCertMgr
	mgr := NewTlsCertManager("sfpla", "mcerts", 0, "site_configs", 0)
	mgr.sites["evilpet.app"] = SiteConfig{
		OID:         "337239be-f0e5-4cc3-aeb3-7910bbd1a517",
		Org:         "evilpet",
		RootDomain:  "evilpet.app",
		TrackerHost: "tr.evilpet.app",
		DomainKey:   "sfpl_dk_test_evilpet",
		RoutePrefix: "/articles",
		IsActive:    true,
	}
	mgr.siteByTrk["tr.evilpet.app"] = mgr.sites["evilpet.app"]
	mgr.siteByOid["337239be-f0e5-4cc3-aeb3-7910bbd1a517"] = mgr.sites["evilpet.app"]
	gTlsCertMgr = mgr
	defer func() { gTlsCertMgr = nil }()

	for _, path := range []string{"/tr.js", "/tr/v1/tr.js"} {
		scriptName, ok := isTrackerScriptPath(path)
		if !ok || scriptName != "tr.js" {
			t.Fatalf("expected %s -> tr.js, got %v %q", path, ok, scriptName)
		}
		req := httptest.NewRequest(http.MethodGet, "https://tr.evilpet.app"+path, nil)
		req.Host = "tr.evilpet.app"
		rec := httptest.NewRecorder()
		serveTrackerScript(&cfg, rec, req, scriptName)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d", path, rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, `"oid":"337239be-f0e5-4cc3-aeb3-7910bbd1a517"`) {
			t.Fatalf("expected tenant oid prelude in %s response", path)
		}
		if !strings.Contains(body, "window.__SFPL_TR_LOADED__") {
			t.Fatalf("expected tr.js body in %s response", path)
		}
	}

	for _, path := range []string{"/cmp.js", "/tr/v1/cmp.js", "/sfpl-cmp.js", "/tr/v1/sfpl-cmp.js"} {
		scriptName, ok := isTrackerScriptPath(path)
		if !ok || scriptName != "cmp.js" {
			t.Fatalf("expected %s -> cmp.js, got %v %q", path, ok, scriptName)
		}
		req := httptest.NewRequest(http.MethodGet, "https://tr.evilpet.app"+path, nil)
		req.Host = "tr.evilpet.app"
		rec := httptest.NewRecorder()
		serveTrackerScript(&cfg, rec, req, scriptName)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d", path, rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, "window.__SFPL_CMP_CONFIG__") {
			t.Fatalf("expected cmp config prelude in %s response", path)
		}
		if strings.Contains(body, "searchParams.set('sfpl_cmp'") {
			t.Fatalf("cmp.js must not mutate URL query params with sfpl_cmp")
		}
	}
}

func TestClassifyBanditEventAndTargets(t *testing.T) {
	imp := classifyBanditEvent("impression", "view", 0, 0)
	if imp.Category != "impression" || imp.Converted != 0 || imp.Reward != 0 {
		t.Fatalf("unexpected impression classification: %+v", imp)
	}
	clk := classifyBanditEvent("click", "engagement", 0, 0)
	if clk.Category != "click" || clk.Converted != 0 || clk.Reward <= 0 {
		t.Fatalf("unexpected click classification: %+v", clk)
	}
	pur := classifyBanditEvent("purchase", "purchase", 49, 49)
	if pur.Category != "purchase" || pur.Converted != 1 || pur.Reward != 49 || pur.Revenue != 49 {
		t.Fatalf("unexpected purchase classification: %+v", pur)
	}

	rawTargets := []interface{}{
		map[string]interface{}{"xid": "cmp_hero", "arm_id": "v1", "decision_id": "dec123", "cid": "evilpet_home_hero"},
		map[string]interface{}{"xid": "cmp_hero", "arm_id": "v1", "decision_id": "dec123", "cid": "evilpet_home_hero"},
	}
	targets := parseBanditTargets(rawTargets)
	if len(targets) != 1 || targets[0].CID != "evilpet_home_hero" {
		t.Fatalf("expected deduplicated target with cid, got %+v", targets)
	}
}
