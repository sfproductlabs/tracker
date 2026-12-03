package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

type banditTargetEntry struct {
	XID        string
	ArmID      string
	DecisionID string
	CID        string
}

type banditEventClassification struct {
	Category        string
	Converted       uint8
	Reward          float64
	EngagementScore float32
	Revenue         float64
}

func classifyBanditEvent(ename, etyp string, scoreVal, revVal float64) banditEventClassification {
	en := strings.ToLower(strings.TrimSpace(ename))
	et := strings.ToLower(strings.TrimSpace(etyp))

	isPurchase := et == "purchase" || et == "paid" ||
		en == "purchase" || en == "checkout" || en == "invoiced" || en == "st_subscribe" ||
		revVal > 0
	isConversion := isPurchase ||
		et == "conversion" || et == "signup" ||
		en == "conversion" || en == "signup" || en == "lead" || en == "subscribe" ||
		en == "google_signup" || en == "trial_start" || en == "st_sign_up" ||
		scoreVal >= 1.0
	isClick := !isConversion && (et == "click" || et == "ad_click" ||
		en == "click" || en == "cta_click" || en == "ad_click" || en == "video_play" || en == "video_complete")

	cls := banditEventClassification{
		Category:  "impression",
		Converted: 0,
		Reward:    0.0,
		Revenue:   math.Max(0, revVal),
	}
	if isPurchase {
		cls.Category = "purchase"
		cls.Converted = 1
		cls.Reward = math.Max(1.0, scoreVal)
		cls.EngagementScore = 1.0
	} else if isConversion {
		cls.Category = "conversion"
		cls.Converted = 1
		cls.Reward = math.Max(1.0, scoreVal)
		cls.EngagementScore = 1.0
	} else if isClick {
		cls.Category = "click"
		cls.Converted = 0
		if scoreVal > 0 {
			cls.Reward = scoreVal
		} else {
			cls.Reward = 0.1
		}
		cls.EngagementScore = 0.25
	}
	return cls
}

func parseBanditTargets(raw interface{}) []banditTargetEntry {
	items, ok := raw.([]interface{})
	if !ok || len(items) == 0 {
		return nil
	}
	out := make([]banditTargetEntry, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, it := range items {
		m, ok := it.(map[string]interface{})
		if !ok {
			continue
		}
		xid := strings.TrimSpace(getStringValue(m["xid"]))
		armID := strings.TrimSpace(getStringValue(m["arm_id"]))
		if xid == "" || armID == "" {
			continue
		}
		key := xid + "::" + armID
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, banditTargetEntry{
			XID:        xid,
			ArmID:      armID,
			DecisionID: strings.TrimSpace(getStringValue(m["decision_id"])),
			CID:        strings.TrimSpace(getStringValue(m["cid"])),
		})
	}
	return out
}

func coerceDecisionUUID(decStr string) uuid.UUID {
	d := strings.TrimSpace(decStr)
	if d == "" || d == "canonical" {
		return uuid.Nil
	}
	if u, err := parseUUIDString(d); err == nil {
		return u
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(d))
}

func parseFloatOrZero(raw interface{}) float64 {
	switch val := raw.(type) {
	case float64:
		return val
	case int:
		return float64(val)
	case int64:
		return float64(val)
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(val), 64)
		return f
	default:
		return 0
	}
}

func (i *ClickhouseService) writeBanditEvents(
	w *WriteArgs,
	v map[string]interface{},
	oid *uuid.UUID,
	uid *uuid.UUID,
	vidStr string,
	hhash *string,
	ts time.Time,
) {
	targets := parseBanditTargets(v["bandit_targets"])
	if len(targets) == 0 {
		return
	}

	var resolvedOid uuid.UUID
	if oid != nil && *oid != uuid.Nil {
		resolvedOid = *oid
	} else if w.OrgID != nil && *w.OrgID != uuid.Nil {
		resolvedOid = *w.OrgID
	} else if gTlsCertMgr != nil {
		if siteCfg, ok := gTlsCertMgr.ResolveHost(w.Host); ok && siteCfg.OID != "" {
			if parsed, err := parseUUIDString(siteCfg.OID); err == nil {
				resolvedOid = parsed
			}
		}
	}
	if resolvedOid == uuid.Nil {
		return
	}

	var visitorUUID uuid.UUID
	if u, err := parseUUIDString(vidStr); err == nil {
		visitorUUID = u
	} else {
		visitorUUID = uuid.NewSHA1(uuid.NameSpaceOID, []byte(vidStr))
	}

	var userUUID uuid.UUID
	if uid != nil {
		userUUID = *uid
	}

	ename := getStringValue(v["ename"])
	if ename == "" {
		ename = "impression"
	}
	etyp := getStringValue(v["etyp"])
	scoreVal := parseFloatOrZero(v["score"])
	revVal := parseFloatOrZero(v["revenue"])
	cls := classifyBanditEvent(ename, etyp, scoreVal, revVal)
	if etyp == "" {
		etyp = cls.Category
	}

	orgStr := strings.TrimSpace(getStringValue(v["org"]))
	thost := strings.ToLower(strings.TrimSpace(getStringValue(v["thost"])))
	if thost == "" {
		thost = strings.ToLower(strings.TrimSpace(w.Host))
	}
	shost := strings.ToLower(strings.TrimSpace(getStringValue(v["shost"])))
	hhashStr := ""
	if hhash != nil {
		hhashStr = *hhash
	}

	for _, t := range targets {
		ctxMap := map[string]string{
			"ename":    ename,
			"etyp":     etyp,
			"category": cls.Category,
			"source":   "tracker",
			"thost":    thost,
			"hhash":    hhashStr,
			"shost":    shost,
		}
		if orgStr != "" {
			ctxMap["org"] = orgStr
		}
		if vidStr != "" {
			ctxMap["raw_vid"] = vidStr
		}
		cidVal := t.CID
		if cidVal == "" {
			cidVal = getStringValue(v["cid"])
		}
		if cidVal != "" {
			ctxMap["cid"] = cidVal
			ctxMap["component_id"] = cidVal
		}
		for _, k := range []string{
			"mcid", "acquisition_arm_id", "source", "medium", "campaign",
			"content", "term", "aff", "rcode", "audience",
			"url", "device", "os", "tz", "culture",
		} {
			if sv := strings.TrimSpace(getStringValue(v[k])); sv != "" {
				ctxMap[k] = sv
			}
		}

		evtID := uuid.Must(uuid.NewUUID())
		decUUID := coerceDecisionUUID(t.DecisionID)
		rowData := map[string]interface{}{
			"event_id":   evtID,
			"oid":        resolvedOid,
			"org":        orgStr,
			"xid":        t.XID,
			"arm_id":     t.ArmID,
			"category":   cls.Category,
			"visitor_id": visitorUUID,
		}

		if xerr := i.batchInsert("bandit_events", `INSERT INTO sfpla.bandit_events (
			event_id, oid, org, user_id, visitor_id,
			xid, arm_id, context, reward, converted,
			engagement_score, revenue, decision_id, timestamp
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			[]interface{}{
				evtID, resolvedOid, orgStr, userUUID, visitorUUID,
				t.XID, t.ArmID, ctxMap, cls.Reward, cls.Converted,
				cls.EngagementScore, cls.Revenue, decUUID, ts,
			}, rowData); xerr != nil && i.AppConfig.Debug {
			fmt.Println("CH[bandit_events]:", xerr)
		}
	}
}
