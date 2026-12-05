package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStickyCookieHandlesURLEncodedAndMultiComponentValues(t *testing.T) {
	// 1. Browser cookie written by cmp.js via encodeURIComponent("evilpet_home_hero:v0_control;other_cmp:arm2")
	req := httptest.NewRequest(http.MethodGet, "https://tr.evilpet.app/tr/v1/components/resolve", nil)
	req.Header.Set("Cookie", "_sfpl_cmp=evilpet_home_hero%3Av0_control%3Bother_cmp%3Aarm2")

	if got := readStickyCookie(req, "evilpet_home_hero"); got != "v0_control" {
		t.Fatalf("expected v0_control for evilpet_home_hero, got %q", got)
	}
	if got := readStickyCookie(req, "other_cmp"); got != "arm2" {
		t.Fatalf("expected arm2 for other_cmp, got %q", got)
	}

	// 2. Round-trip via setStickyCookie must NOT drop ';' in net/http.SetCookie
	rec := httptest.NewRecorder()
	setStickyCookie(rec, req, "evilpet_home_hero", "gen70be94b3")
	res := rec.Result()
	defer res.Body.Close()

	var updated *http.Cookie
	for _, c := range res.Cookies() {
		if c.Name == componentsCookieName {
			updated = c
			break
		}
	}
	if updated == nil {
		t.Fatal("expected _sfpl_cmp Set-Cookie header")
	}

	req2 := httptest.NewRequest(http.MethodGet, "https://tr.evilpet.app/tr/v1/components/resolve", nil)
	req2.AddCookie(updated)
	if got := readStickyCookie(req2, "other_cmp"); got != "arm2" {
		t.Fatalf("expected other_cmp=arm2 preserved across setStickyCookie, got %q", got)
	}
	if got := readStickyCookie(req2, "evilpet_home_hero"); got != "gen70be94b3" {
		t.Fatalf("expected evilpet_home_hero=gen70be94b3 after update, got %q", got)
	}
}
