// components.go — tr-cluster component A/B/Z bandit delivery (v2).
//
// Serves component variants from the CDN (the immutable content backbone) so the
// tr cluster (ch1-3) can deliver component experiments when x-1 (the source of
// truth) is down. Mirrors content.go's contentResolveHandler.
//
// The route: GET /tr/{apiVersion}/components/resolve?site=&page=&vid=
//   - Resolves the host -> site config (from the ~5-min CH cache).
//   - Fetches the component registry from the CDN:
//       {cdn}/{org}/components/{site}/{page-key}.json
//     (published by x-1 whenever a component/variant changes).
//   - Thompson-samples an arm per component (sticky per vid via the
//     _sfpl_cmp_<cid> cookie, same pattern as the CMS arm stickiness).
//   - Returns the component contract:
//       {components: {cid: {arm_id, payload, slots, xid, decision_id, mode}}, vid}
//
// Fail-open: any error -> 200 with canonical-only (bots/no-experiment mode),
// so the site always renders. Never 500.

package main

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// cdnComponentArm is one variant arm in the CDN component registry.
type cdnComponentArm struct {
	ArmID   string                 `json:"arm_id"`
	Name    string                 `json:"name"`
	Payload map[string]interface{} `json:"payload"`
	Status  string                 `json:"status"`
}

// cdnComponent is one component in the CDN registry.
type cdnComponent struct {
	ComponentID          string                     `json:"component_id"`
	XID                  string                     `json:"xid"`
	RewardMetric         string                     `json:"reward_metric"`
	CanonicalArmID       string                     `json:"canonical_arm_id"`
	AllowLayoutChanges   bool                       `json:"allow_layout_changes"`
	Slots                []map[string]interface{}   `json:"slots"`
	Canonical            map[string]interface{}     `json:"canonical"`
	Arms                 []cdnComponentArm          `json:"arms"`
	// Posteriors (updated by x-1; used for Thompson sampling on the tr edge).
	Posteriors           map[string]cdnPosterior    `json:"posteriors"`
}

// cdnPosterior is one arm's cached Beta posterior + win probability.
type cdnPosterior struct {
	Alpha  float64 `json:"alpha"`
	Beta   float64 `json:"beta"`
	Exposures float64 `json:"exposures"`
}

// componentsResolveHandler serves the component bandit resolution from the CDN.
func componentsResolveHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusOK)
		return
	}

	q := r.URL.Query()
	site := strings.ToLower(strings.TrimSpace(q.Get("site")))
	page := q.Get("page")
	if page == "" {
		page = "/"
	}
	vid := strings.TrimSpace(q.Get("vid"))
	if vid == "" {
		vid = "vid_" + randomHex8()
	}

	resp := map[string]interface{}{
		"success":   true,
		"site":      site,
		"page":      strings.Trim(page, "/"),
		"vid":       vid,
		"is_bot":    false,
		"served_by": "tr_cluster",
		"components": map[string]interface{}{},
	}

	// 1) Resolve host -> site config.
	host := r.Host
	if h := r.Header.Get("X-Forwarded-Host"); h != "" {
		host = h
	}
	if gTlsCertMgr == nil {
		writeComponentsCanonical(w, resp)
		return
	}
	siteCfg, ok := gTlsCertMgr.ResolveHost(host)
	if !ok || siteCfg.CdnCname == "" {
		writeComponentsCanonical(w, resp)
		return
	}
	cdnBase := strings.TrimSuffix(siteCfg.CdnCname, "/")
	org := siteCfg.Org

	// 2) Fetch the component registry from the CDN.
	pageKey := strings.Trim(page, "/")
	if pageKey == "" {
		pageKey = "home"
	}
	registryURL := fmt.Sprintf("%s/%s/components/%s/%s.json", cdnBase, org, site, pageKey)
	regBytes, err := contentFetch(registryURL)
	if err != nil || len(regBytes) == 0 {
		// No registry published -> canonical only (fail-open).
		writeComponentsCanonical(w, resp)
		return
	}
	var components []cdnComponent
	if err := json.Unmarshal(regBytes, &components); err != nil {
		writeComponentsCanonical(w, resp)
		return
	}

	// 3) Thompson-sample each active component (sticky per vid).
	var comps map[string]interface{}
	comps = make(map[string]interface{})
	for i := range components {
		c := components[i]
		cid := c.ComponentID
		if cid == "" {
			continue
		}
		arms := map[string]map[string]interface{}{}
		for j := range c.Arms {
			if c.Arms[j].Status != "" && c.Arms[j].Status != "active" && c.Arms[j].Status != "canonical" {
				continue
			}
			arms[c.Arms[j].ArmID] = c.Arms[j].Payload
		}

		chosenArm := c.CanonicalArmID
		if chosenArm == "" {
			chosenArm = "v0_control"
		}
		mode := "canonical"
		decisionID := "canonical"

		// Only sample if we have >=2 arms and a xid.
		if c.XID != "" && len(arms) >= 2 {
			// 1) Sticky: honor an existing _sfpl_cmp_<cid> cookie if present + valid.
			stickyArm := readStickyCookie(r, cid)
			if stickyArm != "" {
				if _, exists := arms[stickyArm]; exists {
					chosenArm = stickyArm
					mode = "sticky"
					decisionID = stableDecisionID(vid, cid, stickyArm)
					setStickyCookie(w, r, cid, stickyArm)
					if vid != "" {
						vidDecisionSet(vid, cid, stickyArm, decisionID)
					}
				} else {
					// Sticky arm no longer exists — fall through to re-sample
					sampleArm := thompsonSample(c, arms)
					if sampleArm != "" {
						chosenArm = sampleArm
						mode = "thompson_sampling"
						decisionID = randomHex16()
						setStickyCookie(w, r, cid, chosenArm)
						if vid != "" {
							vidDecisionSet(vid, cid, chosenArm, decisionID)
						}
					}
				}
			} else if vid != "" {
				// 2) Server-side vid sticky cache (for SSR calls without browser cookies).
				if cachedArm, cachedDec, ok := vidDecisionGet(vid, cid); ok {
					if _, exists := arms[cachedArm]; exists {
						chosenArm = cachedArm
						mode = "vid_sticky"
						decisionID = cachedDec
						setStickyCookie(w, r, cid, cachedArm)
					} else {
						// Cached arm no longer exists — re-sample
						sampleArm := thompsonSample(c, arms)
						if sampleArm != "" {
							chosenArm = sampleArm
							mode = "thompson_sampling"
							decisionID = randomHex16()
							setStickyCookie(w, r, cid, chosenArm)
							vidDecisionSet(vid, cid, chosenArm, decisionID)
						}
					}
				} else {
					// 3) Thompson sample from posteriors (fallback: uniform weights).
					sampleArm := thompsonSample(c, arms)
					if sampleArm != "" {
						chosenArm = sampleArm
						mode = "thompson_sampling"
						decisionID = randomHex16()
						setStickyCookie(w, r, cid, chosenArm)
						vidDecisionSet(vid, cid, chosenArm, decisionID)
					}
				}
			}
		}

		payload := arms[chosenArm]
		if payload == nil {
			payload = c.Canonical
		}
		comps[cid] = map[string]interface{}{
			"arm_id":     chosenArm,
			"payload":    payload,
			"slots":      c.Slots,
			"xid":        c.XID,
			"decision_id": decisionID,
			"mode":       mode,
			"vid":        vid,
			"reward_metric": c.RewardMetric,
		}
	}

	resp["components"] = comps
	resp["count"] = len(comps)
	json.NewEncoder(w).Encode(resp)
}

// writeComponentsCanonical returns a 200 with empty components (site renders canonical).
func writeComponentsCanonical(w http.ResponseWriter, resp map[string]interface{}) {
	json.NewEncoder(w).Encode(resp)
}

// thompsonSample draws a Beta(alpha, beta) sample per arm and returns the argmax.
func thompsonSample(c cdnComponent, arms map[string]map[string]interface{}) string {
	if len(c.Posteriors) == 0 {
		// No posteriors yet -> pick the first arm (uniform exploration over time via
		// the decision_id randomness is NOT used here; x-1 will publish posteriors).
		for k := range arms {
			return k
		}
	}
	bestArm := ""
	bestVal := -1.0
	for armID := range arms {
		p, ok := c.Posteriors[armID]
		if !ok {
			continue
		}
		a := math.Max(0.01, p.Alpha)
		b := math.Max(0.01, p.Beta)
		v := betaSample(a, b)
		if v > bestVal {
			bestVal = v
			bestArm = armID
		}
	}
	return bestArm
}

// betaSample returns a single draw from Beta(a, b) using the Gamma-ratio method.
// (Avoids a full distribution dependency.)
func betaSample(a, b float64) float64 {
	// Box-Muller-free: use the fact that if X~Gamma(a,1), Y~Gamma(b,1) then X/(X+Y)~Beta(a,b).
	// Implement Gamma via Marsaglia-Tsang for a>=1, with the standard split for a<1.
	x := gammaSample(a)
	y := gammaSample(b)
	if x+y == 0 {
		return 0.5
	}
	return x / (x + y)
}

// gammaSample — Marsaglia & Tsang (1984) for shape >= 1; handles shape < 1.
func gammaSample(shape float64) float64 {
	if shape < 1.0 {
		u := rand.Float64()
		if u == 0 {
			u = 1e-12
		}
		return gammaSample(shape + 1.0) * math.Pow(u, 1.0/shape)
	}
	d := shape - 1.0/3.0
	c := 1.0 / math.Sqrt(9.0*d)
	for {
		var x, v float64
		for {
			x = rand.NormFloat64()
			v = 1.0 + c*x
			if v > 0 {
				break
			}
		}
		v = v * v * v
		u := rand.Float64()
		if u < 1.0-1.3e-5*x*x*x*x {
			return d * v
		}
		if math.Log(u+1e-300) < 0.5*x*x+d*(1.0-v+math.Log(v)) {
			return d * v
		}
	}
}

// ---- sticky cookie helpers (mirror the CMS arm stickiness pattern) ---------

const componentsCookieName = "_sfpl_cmp"

func readStickyCookie(r *http.Request, cid string) string {
	c, err := r.Cookie(componentsCookieName)
	if err != nil || c.Value == "" {
		return ""
	}
	rawVal := c.Value
	if decoded, decErr := url.QueryUnescape(rawVal); decErr == nil {
		rawVal = decoded
	}
	// Cookie format: cid:arm;cid2:arm2;... (URL-encoded by cmp.js / setStickyCookie)
	for _, pair := range strings.Split(rawVal, ";") {
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) == 2 && parts[0] == cid {
			return parts[1]
		}
	}
	return ""
}

func setStickyCookie(w http.ResponseWriter, r *http.Request, cid, arm string) {
	// Merge into existing `_sfpl_cmp` cookie (`cid:arm;cid2:arm2`) so multiple
	// components across pages preserve sticky assignment simultaneously.
	// URL-encode `;` and `:` (matching `encodeURIComponent` in `cmp.js`) so Go's
	// `net/http.SetCookie` never strips `;` as an invalid RFC 6265 cookie byte.
	pairs := make([]string, 0, 8)
	if r != nil {
		if c, err := r.Cookie(componentsCookieName); err == nil && c.Value != "" {
			rawVal := c.Value
			if decoded, decErr := url.QueryUnescape(rawVal); decErr == nil {
				rawVal = decoded
			}
			for _, pair := range strings.Split(rawVal, ";") {
				parts := strings.SplitN(pair, ":", 2)
				if len(parts) == 2 && parts[0] != "" && parts[0] != cid {
					pairs = append(pairs, parts[0]+":"+parts[1])
				}
			}
		}
	}
	if len(pairs) >= 7 {
		pairs = pairs[len(pairs)-7:]
	}
	pairs = append(pairs, fmt.Sprintf("%s:%s", cid, arm))
	encoded := strings.ReplaceAll(url.QueryEscape(strings.Join(pairs, ";")), "+", "%20")
	http.SetCookie(w, &http.Cookie{
		Name:     componentsCookieName,
		Value:    encoded,
		Path:     "/",
		MaxAge:   30 * 24 * 3600,
		HttpOnly: false,
		SameSite: http.SameSiteLaxMode,
	})
}

// stableDecisionID is a deterministic decision id for sticky (no random re-roll).
func stableDecisionID(vid, cid, arm string) string {
	h := uint32(2166136261)
	for _, b := range []byte(vid + "|" + cid + "|" + arm) {
		h ^= uint32(b)
		h *= 16777619
	}
	return fmt.Sprintf("%08x", h)
}

// ---- vid-based sticky decision cache (server-side) --------------------------
// When the caller provides a `vid` (e.g. from a first-party cookie), we cache
// the Thompson-sampled arm in memory so that repeated SSR requests for the same
// visitor always resolve to the same arm — even if the browser-side `_sfpl_cmp`
// cookie is absent (e.g. server-to-server calls from the CMS/SSR layer).

type vidDecision struct {
	armID       string
	decisionID  string
	expiresAt   time.Time
}

var (
	vidDecisionMu sync.RWMutex
	vidDecisions  = make(map[string]vidDecision) // key: vid|cid
)

const vidDecisionTTL = 30 * 24 * time.Hour // 30 days

func vidDecisionKey(vid, cid string) string {
	return vid + "|" + cid
}

func vidDecisionGet(vid, cid string) (string, string, bool) {
	vidDecisionMu.RLock()
	defer vidDecisionMu.RUnlock()
	d, ok := vidDecisions[vidDecisionKey(vid, cid)]
	if !ok || time.Now().After(d.expiresAt) {
		return "", "", false
	}
	return d.armID, d.decisionID, true
}

func vidDecisionSet(vid, cid, armID, decisionID string) {
	vidDecisionMu.Lock()
	defer vidDecisionMu.Unlock()
	// Evict expired entries (amortized: only when map grows large)
	if len(vidDecisions) > 100000 {
		now := time.Now()
		for k, v := range vidDecisions {
			if now.After(v.expiresAt) {
				delete(vidDecisions, k)
			}
		}
	}
	vidDecisions[vidDecisionKey(vid, cid)] = vidDecision{
		armID:      armID,
		decisionID: decisionID,
		expiresAt:  time.Now().Add(vidDecisionTTL),
	}
}

func randomHex8() string  { return randomHexN(8) }
func randomHex16() string { return randomHexN(16) }

func randomHexN(n int) string {
	b := make([]byte, n/2+1)
	for i := range b {
		b[i] = byte(rand.Intn(256))
	}
	return fmt.Sprintf("%x", b)[:n]
}
