/**
 * tr.js — Universal Multi-Tenant Telemetry, Heatmap, Bandit & Component Attribution SDK
 * https://github.com/sfproductlabs/tracker
 *
 * Single zero-dependency script served from `https://tr.<tenant>/tr.js` (or `/tr/v1/tr.js`).
 * Works identically across SSR MPA sites (Jinja/FastAPI), Next.js/React SPAs, and static pages.
 *
 * ─── Instantiation Examples ──────────────────────────────────────────────────
 *   <!-- Minimal (auto-discovers oid, org, domainKey, trackerUrl from CNAME `tr.<domain>`): -->
 *   <script defer src="https://tr.evilpet.app/tr.js"
 *           data-skip-prefixes="/results,/submissions,/queue,/operator,/admin,/report"></script>
 *
 *   <!-- Explicit attributes + USA opt-out cookie directive (e.g. actgreen.org): -->
 *   <script defer src="https://tr.actgreen.org/tr.js"
 *           data-oid="95d71e68-5e66-11f0-abf1-1e1480865e16"
 *           data-org="actgreen"
 *           data-cookie-directive="1"
 *           data-manual-pageview="1"></script>
 *
 * ─── Persisted Attribution & Session Parameters (Cookies + localStorage + sessionStorage) ───
 * Every landing URL param, SSR CMS tracking param, and Component Bandit decision is persisted
 * individually in 1st-party root-domain cookies (`document.cookie`), `localStorage` (`sfpl_<key>`
 * + `sfpl_session_vars`), and `sessionStorage` (`sfpl_<key>` + `sfpl_session_vars`), then
 * automatically passed through EVERY subsequent event (`load`, `reroute`, `click`, `page_exit`,
 * `impression`, `signup`, `conversion`, `purchase` / `Invoiced`):
 *
 *   - Identity & Session : `vid` (UUID, 99999d), `sid` (UUID, 30m idle rotation), `uid`, `oid`, `org`
 *   - Paid & Meta-Camp   : `mcid` (meta-campaign ID), `arm_id`, `acquisition_arm_id`, `xid`, `ver` (`?ver=` or `?v=`)
 *   - On-Site Bandits    : `cid` / `component_id` (from `cmp.js`), `decision_id`, `dkey`, `split`, `sink`
 *   - Messaging & Refer  : `tid` (thread ID), `rid` (redirect ID), `aff`, `rcode`, `ref` (referral UUID)
 *   - UTMs (stripped)    : `utm_source`->`source`, `utm_medium`->`medium`, `utm_campaign`->`campaign`,
 *                          `utm_content`->`content`, `utm_term`->`term`, `campaign_id`, `ad_id`, `adset_id`
 *   - Ad Click IDs       : `gclid`/`wbraid`/`gbraid`->`gaid` (`_ga_gclid`), `fbclid`->`fbid` (`_fbc`),
 *                          `msclkid`->`msid` (`_uetmsclkid`), `idfa`, `ttclid`, `li_fat_id`, `twclid`
 *   - Custom Context     : Any extra landing/CMS params (e.g. `?audience=cto&project=rainforest`)
 *                          stored in `qps` cookie + `sfpl_session_vars` and echoed in `event` & `event.params`.
 *
 * ─── Landing URL & Event Examples ────────────────────────────────────────────
 *   // 1. User lands from an ad / short-link / meta-campaign:
 *   //    https://actgreen.org/articles/kelp?utm_source=meta&utm_medium=cpc&mcid=74deb610&xid=kelp_v1&arm_id=1&ver=1&audience=donor
 *   //    -> `mcid`, `xid`, `arm_id`, `ver`, `source`, `medium`, `audience` are saved in cookies + localStorage.
 *
 *   // 2. User navigates to `/discover` -> `/project/actgreen` -> fires client conversion/purchase:
 *   window.track({ ename: 'signup', etyp: 'conversion', score: 1 });
 *   window.track({ ename: 'purchase', etyp: 'purchase', score: 49.99, revenue: 49.99 });
 *   //    -> Automatically carries `mcid`, `xid`, `arm_id`, `acquisition_arm_id`, `cid`, `ver`, `vid`, `sid`, `oid`, `audience`!
 *
 *   // 3. Read all persisted attribution fields for Stripe metadata or server-side `/tr/v1/str/` POST:
 *   const attr = window.track.getAttribution();
 *   // -> { vid, sid, uid, oid, org, mcid, xid, arm_id, acquisition_arm_id, cid, ver, decision_id, source, medium, campaign, ... }
 */
(function (window, document) {
  'use strict';
  if (!window || !document) return;

  // Prevent double-initialization if loaded twice; still drain any queued calls.
  if (window.__SFPL_TR_LOADED__ && typeof window.track === 'function' && window.track.__unified) {
    return;
  }

  var TRACKER_VERSION = 3;
  var VISITOR_EXPIRY = 99999; // days
  var COOKIE_EXPIRY = 30;     // days for attribution & sticky experiment state
  var SESSION_DAYS = 1;       // 1 day cookie max-age for sid (30m idle rotation)
  var DEFAULT_SESSION_TIMEOUT = 30 * 60 * 1000;
  var DEFAULT_CMS_TIMEOUT_MS = 1800;

  var currentScript = document.currentScript || (function () {
    var scripts = document.querySelectorAll('script[src*="/tr.js"]');
    return scripts.length ? scripts[scripts.length - 1] : null;
  })();

  var preQueue = [];
  if (typeof window.track === 'function' && Array.isArray(window.track.q)) {
    preQueue = preQueue.concat(window.track.q);
  }
  if (Array.isArray(window._sfplQueue)) {
    preQueue = preQueue.concat(window._sfplQueue);
    window._sfplQueue = [];
  }

  var cfg = window._sfpl || {};
  var ds = (currentScript && currentScript.dataset) || {};

  var C = Object.assign({
    VISITOR:     'vid',
    SESSION:     'sid',
    USER:        'uid',
    ORG:         'oid',
    ORG_SLUG:    'org',
    AUTH:        'jwt',
    LAST_URL:    '__tr_last',
    REFERRAL:    'ref',
    LAST_ACTIVE: 'la',
    COMPONENT:   'cid',
    EXPERIMENT:  'xid',
    VER:         'ver',
    ARM_ID:      'arm_id',
    ACQ_ARM_ID:  'acquisition_arm_id',
    DECISION_ID: 'decision_id',
    MCID:        'mcid',
    AFF:         'aff',
    SOURCE:      'source',
    MEDIUM:      'medium',
    CAMPAIGN:    'campaign',
    CONTENT:     'content',
    TERM:        'term',
    DEVICE:      'device',
    OS:          'os',
    QPS:         'qps'
  }, cfg.cookies || {});

  // Every key in PERSISTED_ATTR_KEYS is persisted individually in 1st-party cookies + localStorage + sessionStorage
  // AND automatically attached to every tracked event.
  var PERSISTED_ATTR_KEYS = [
    'mcid', 'xid', 'arm_id', 'acquisition_arm_id', 'cid', 'ver', 'decision_id',
    'tid', 'rid', 'split', 'sink', 'rcode', 'ref', 'aff',
    'source', 'medium', 'campaign', 'campaign_id', 'ad_id', 'adset_id',
    'content', 'term', 'audience', 'idfa', 'ttclid', 'li_fat_id', 'twclid'
  ];
  var QP_COOKIES = PERSISTED_ATTR_KEYS;
  // Event-scoped fields must never be sticky across later pageviews/clicks if present on a redirect URL
  var EVENT_SCOPED_ONLY_KEYS = {
    ename: 1, etyp: 1, score: 1, revenue: 1, duration: 1,
    first: 1, url: 1, last: 1, gu: 1, afk: 1, created: 1, w: 1, h: 1
  };
  var SENSITIVE_PARAM_DENYLIST = {
    ptyp: 1, token: 1, accesstoken: 1, accessToken: 1, refreshtoken: 1, refreshToken: 1,
    auth: 1, jwt: 1, password: 1, pwd: 1, secret: 1, code: 1, state: 1,
    payment_intent: 1, payment_intent_client_secret: 1,
    setup_intent: 1, setup_intent_client_secret: 1, redirect_status: 1,
    sfpl_cmp: 1
  };
  var SESSION_VARS_KEY = 'sfpl_session_vars';
  var LAST_EVENT_TS_KEY = 'sfpl_last_event_ts';
  var UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
  var COMPONENTS_LS_KEY = 'sfpl_components';
  var COMPONENTS_COOKIE = '_sfpl_cmp';
  var COMPONENT_TTL_MS = COOKIE_EXPIRY * 86400 * 1000;

  function trimSlash(s) {
    return String(s || '').trim().replace(/\/+$/, '');
  }

  function extractHostFromUrl(rawUrl) {
    if (!rawUrl) return '';
    try {
      var m = String(rawUrl).trim().match(/^(?:https?|wss?):\/\/([^/?#:]+)/i);
      return m && m[1] ? m[1].toLowerCase() : '';
    } catch (_) {
      return '';
    }
  }

  function getHostRoot() {
    if (cfg.cookieDomain) return String(cfg.cookieDomain).replace(/^\./, '');
    try {
      var host = (window.location.hostname || '').trim().toLowerCase();
      if (!host || host === 'localhost' || !host.includes('.') || /^(\d{1,3}\.){3}\d{1,3}$/.test(host) || host.includes(':')) {
        return '';
      }
      var parts = host.split('.');
      return parts.length >= 2 ? parts.slice(-2).join('.') : host;
    } catch (_) {
      return '';
    }
  }

  function resolveTrackerUrl() {
    var explicit = trimSlash(cfg.trackerUrl || ds.trackerUrl || ds.trackerHost || '');
    if (explicit) {
      if (!/^https?:\/\//i.test(explicit)) explicit = 'https://' + explicit;
      return trimSlash(explicit);
    }
    if (currentScript && currentScript.src) {
      try {
        var u = new URL(currentScript.src, window.location.href);
        if (u.hostname && (u.hostname.indexOf('tr.') === 0 || u.origin !== window.location.origin)) {
          return trimSlash(u.origin);
        }
      } catch (_) {}
    }
    var cmpCfg = window.__SFPL_CMP_CONFIG__;
    if (cmpCfg && cmpCfg.tracker) {
      return trimSlash(cmpCfg.tracker);
    }
    var root = getHostRoot();
    if (root) return 'https://tr.' + root;
    return '';
  }

  var TRACKER_URL = resolveTrackerUrl();
  var TRACKER_HOST = String(
    cfg.trackerHost ||
    cfg.thost ||
    ds.trackerHost ||
    extractHostFromUrl(TRACKER_URL) ||
    (getHostRoot() ? 'tr.' + getHostRoot() : '')
  ).toLowerCase();

  var API_URL = trimSlash(cfg.apiUrl || ds.apiUrl || '');
  var API_V1 = API_URL ? (API_URL.slice(-3) === '/v1' ? API_URL : API_URL + '/v1') : '';
  var WS_URL = cfg.wsUrl || (cfg.enableWs && TRACKER_URL ? TRACKER_URL.replace(/^http/i, 'ws') + '/tr/v1/ws' : '');
  var ROUTE_PREFIX = '/' + String(cfg.routePrefix || ds.routePrefix || '/articles').replace(/^\/+|\/+$/g, '');
  var SESSION_TIMEOUT = Number(cfg.sessionTimeout || ds.sessionTimeout) || DEFAULT_SESSION_TIMEOUT;
  var CMS_TIMEOUT_MS = Number(cfg.cmsTimeoutMs || ds.cmsTimeoutMs) || DEFAULT_CMS_TIMEOUT_MS;
  var DOMAIN_KEY = String(cfg.domainKey || cfg.dkey || ds.domainKey || ds.dkey || (window.__SFPL_CMP_CONFIG__ && window.__SFPL_CMP_CONFIG__.dkey) || '').trim();
  var MANUAL_PAGEVIEW = Boolean(cfg.manualPageView || ds.manualPageview === '1' || ds.manualPageview === 'true');
  // USA default: always OK to collect events unless a site explicitly enables `cookieDirective`
  // (`data-cookie-directive="1"` or `window._sfpl.cookieDirective = true`) AND the visitor opts out.
  var HAS_COOKIE_DIRECTIVE = Boolean(
    cfg.cookieDirective ||
    ds.cookieDirective === '1' ||
    ds.cookieDirective === 'true'
  );

  var SKIP_PREFIXES = (function () {
    var raw = cfg.skipPrefixes || ds.skipPrefixes || '';
    if (Array.isArray(raw)) return raw.filter(Boolean);
    if (typeof raw === 'string' && raw.trim()) {
      return raw.split(',').map(function (s) { return s.trim(); }).filter(Boolean);
    }
    return [];
  })();

  function isSkippedPath(pathname) {
    var p = pathname || window.location.pathname || '/';
    for (var i = 0; i < SKIP_PREFIXES.length; i++) {
      var pref = SKIP_PREFIXES[i];
      if (p === pref || p.indexOf(pref + '/') === 0) return true;
    }
    return false;
  }

  // ─── UUID, Cookie & localStorage Helpers ────────────────────────────────────
  function uuid() {
    if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
      return crypto.randomUUID();
    }
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function (c) {
      var r = (Math.random() * 16) | 0;
      return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
    });
  }

  function isUuid(val) {
    return typeof val === 'string' && UUID_RE.test(val.trim());
  }

  function lsGet(key) {
    try { return window.localStorage.getItem(key); } catch (_) { return null; }
  }

  function lsSet(key, val) {
    try {
      if (val == null || val === '') window.localStorage.removeItem(key);
      else window.localStorage.setItem(key, String(val));
    } catch (_) {}
  }

  function ssGet(key) {
    try { return window.sessionStorage ? window.sessionStorage.getItem(key) : null; } catch (_) { return null; }
  }

  function ssSet(key, val) {
    try {
      if (!window.sessionStorage) return;
      if (val == null || val === '') window.sessionStorage.removeItem(key);
      else window.sessionStorage.setItem(key, String(val));
    } catch (_) {}
  }

  function getCookie(name) {
    if (!name) return '';
    try {
      var escaped = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      var m = document.cookie.match(new RegExp('(?:^|;\\s*)' + escaped + '=([^;]*)'));
      return m ? decodeURIComponent(m[1]) : '';
    } catch (_) {
      return '';
    }
  }

  function writeRawCookie(name, value, maxAgeSec, domain) {
    try {
      var secure = window.location.protocol === 'https:' ? '; Secure' : '';
      var scope = domain ? '; domain=' + domain : '';
      document.cookie = name + '=' + encodeURIComponent(value) + '; path=/' + scope + '; max-age=' + maxAgeSec + '; SameSite=Lax' + secure;
    } catch (_) {}
  }

  function setCookie(name, value, days) {
    if (!name || value == null || value === '') return;
    var maxAge = Math.max(1, Math.round((days || COOKIE_EXPIRY) * 86400));
    var root = getHostRoot();
    if (root) {
      writeRawCookie(name, '', 0, '');
      writeRawCookie(name, String(value), maxAge, root);
      if (getCookie(name) === String(value)) return;
    }
    writeRawCookie(name, String(value), maxAge, '');
  }

  function getStored(name) {
    var fromCookie = getCookie(name);
    if (fromCookie) {
      ssSet('sfpl_' + name, fromCookie);
      lsSet('sfpl_' + name, fromCookie);
      return fromCookie;
    }
    var fromSs = ssGet('sfpl_' + name) || '';
    if (fromSs) {
      lsSet('sfpl_' + name, fromSs);
      setCookie(name, fromSs, COOKIE_EXPIRY);
      return fromSs;
    }
    var fromLs = lsGet('sfpl_' + name) || '';
    if (fromLs) {
      ssSet('sfpl_' + name, fromLs);
      setCookie(name, fromLs, COOKIE_EXPIRY);
    }
    return fromLs;
  }

  function setStored(name, value, days) {
    if (!name || value == null || value === '') return;
    var s = String(value);
    setCookie(name, s, days || COOKIE_EXPIRY);
    ssSet('sfpl_' + name, s);
    lsSet('sfpl_' + name, s);
  }

  function parseQueryPairs(rawSearch) {
    var out = {};
    if (!rawSearch) return out;
    try {
      var clean = String(rawSearch).replace(/^\?/, '');
      new URLSearchParams(clean).forEach(function (v, rawKey) {
        if (!rawKey || v == null || v === '') return;
        if (SENSITIVE_PARAM_DENYLIST[rawKey]) return;
        var k = rawKey.replace(/^utm_/i, '');
        if (SENSITIVE_PARAM_DENYLIST[k]) return;
        out[k] = v;
      });
    } catch (_) {}
    if (out.v !== undefined && out.ver === undefined) {
      out.ver = out.v;
    }
    delete out.v;
    if (out.type !== undefined) {
      out.qtype = out.type;
      delete out.type;
    }
    return out;
  }

  function loadSessionVars() {
    var merged = {};
    // 1) Legacy C.QPS query-string cookie (for seamless upgrade from older track.js)
    var qpsCookie = getCookie(C.QPS);
    if (qpsCookie) {
      Object.assign(merged, parseQueryPairs(qpsCookie));
    }
    // 2) Legacy __tr_exp JSON cookie (from older secops tr.js)
    var legacyExp = getCookie('__tr_exp') || lsGet('__tr_exp');
    if (legacyExp) {
      try {
        var parsedExp = JSON.parse(legacyExp);
        if (parsedExp && typeof parsedExp === 'object') Object.assign(merged, parsedExp);
      } catch (_) {}
    }
    // 3) Persistent localStorage bag (30-day TTL)
    var lsRaw = lsGet(SESSION_VARS_KEY);
    if (lsRaw) {
      try {
        var lsObj = JSON.parse(lsRaw);
        if (lsObj && typeof lsObj === 'object') {
          if (!lsObj.__ts || Date.now() - Number(lsObj.__ts) <= COMPONENT_TTL_MS) {
            var copyLs = Object.assign({}, lsObj);
            delete copyLs.__ts;
            Object.assign(merged, copyLs);
          }
        }
      } catch (_) {}
    }
    // 4) Active-tab sessionStorage bag (highest fidelity within tab)
    var ssRaw = ssGet(SESSION_VARS_KEY);
    if (ssRaw) {
      try {
        var ssObj = JSON.parse(ssRaw);
        if (ssObj && typeof ssObj === 'object') {
          delete ssObj.__ts;
          Object.assign(merged, ssObj);
        }
      } catch (_) {}
    }
    // 5) Pre-router stashed `_sfpl_qs` in sessionStorage (if an app stashed initial search before routing)
    var stashedQs = ssGet('_sfpl_qs');
    if (stashedQs) {
      Object.assign(merged, parseQueryPairs(stashedQs));
    }
    PERSISTED_ATTR_KEYS.forEach(function (k) {
      if (merged[k] === undefined) {
        var sv = getStored(k);
        if (sv) merged[k] = sv;
      }
    });
    return merged;
  }

  function saveSessionVars(varsObj) {
    if (!varsObj || typeof varsObj !== 'object') return;
    var clean = {};
    var qpPairs = [];
    Object.keys(varsObj).forEach(function (k) {
      if (!k || k === '__ts' || SENSITIVE_PARAM_DENYLIST[k] || EVENT_SCOPED_ONLY_KEYS[k]) return;
      var v = varsObj[k];
      if (v == null || v === '' || typeof v === 'object') return;
      clean[k] = v;
      if (qpPairs.length < 32) {
        qpPairs.push(encodeURIComponent(k) + '=' + encodeURIComponent(String(v)));
      }
    });
    if (!Object.keys(clean).length) return;
    ssSet(SESSION_VARS_KEY, JSON.stringify(clean));
    lsSet(SESSION_VARS_KEY, JSON.stringify(Object.assign({ __ts: Date.now() }, clean)));
    if (qpPairs.length) {
      setCookie(C.QPS, qpPairs.join('&'), COOKIE_EXPIRY);
    }
    PERSISTED_ATTR_KEYS.forEach(function (k) {
      if (clean[k] != null && clean[k] !== '') {
        setStored(k, clean[k], COOKIE_EXPIRY);
      }
    });
  }

  function getAttribution() {
    var vars = loadSessionVars();
    var out = Object.assign({}, vars, {
      vid: getOrSetVisitorId(),
      sid: getSessionId(),
      uid: getStored(C.USER) || '',
      oid: getEffectiveOid() || '',
      org: getEffectiveOrg() || '',
      cid: vars.cid || getPrimaryComponentId() || '',
      gaid: getStored('_ga_gclid') || getCookie('_ga') || vars.gaid || '',
      fbid: getStored('_fbc') || getCookie('_fbp') || vars.fbid || '',
      msid: getStored('_uetmsclkid') || getCookie('MUID') || vars.msid || ''
    });
    Object.keys(out).forEach(function (k) {
      if (out[k] === '' || out[k] == null) delete out[k];
    });
    return out;
  }

  // ─── Cookie Directive / Consent Control (Default = Always Allowed) ──────────
  function isConsentAllowed() {
    if (!HAS_COOKIE_DIRECTIVE) return true;
    var raw = String(
      getCookie('cookie_consent') ||
      getCookie('CookieConsent') ||
      lsGet('sfpl_cookie_consent') ||
      ''
    ).trim().toLowerCase();
    if (raw === 'false' || raw === '0' || raw === 'denied' || raw === 'opt_out' || raw === 'declined') {
      return false;
    }
    return true;
  }

  function setConsent(allowed) {
    var ok = allowed !== false && allowed !== 'false' && allowed !== 0 && allowed !== '0';
    var strVal = ok ? 'true' : 'false';
    setCookie('cookie_consent', strVal, 365);
    setCookie('CookieConsent', ok ? '1' : '0', 365);
    lsSet('sfpl_cookie_consent', strVal);
    if (!ok) {
      // Clear stored tracking identifiers on explicit opt-out when directive is active
      lsSet(COMPONENTS_LS_KEY, '');
      lsSet(SESSION_VARS_KEY, '');
      ssSet(SESSION_VARS_KEY, '');
      lsSet('sfpl_cid', '');
      lsSet('sfpl_vid', '');
      lsSet('sfpl_sid', '');
      ssSet('sfpl_cid', '');
      ssSet('sfpl_vid', '');
      ssSet('sfpl_sid', '');
      storedComponents = {};
      activePageExperiments = {};
    }
    return ok;
  }

  // ─── Visitor & Session Identity (RFC-4122 UUIDs) ────────────────────────────
  function getOrSetVisitorId() {
    var vid = getCookie(C.VISITOR) || ssGet('sfpl_vid') || lsGet('sfpl_vid') || lsGet('__tr_vid') || '';
    if (!isUuid(vid)) {
      vid = uuid();
    }
    setCookie(C.VISITOR, vid, VISITOR_EXPIRY);
    ssSet('sfpl_vid', vid);
    lsSet('sfpl_vid', vid);
    return vid;
  }

  function rotateSessionId() {
    var sid = uuid();
    setCookie(C.SESSION, sid, SESSION_DAYS);
    ssSet('sfpl_sid', sid);
    lsSet('sfpl_sid', sid);
    return sid;
  }

  function getSessionId() {
    var existing = getCookie(C.SESSION) || ssGet('sfpl_sid') || lsGet('sfpl_sid') || '';
    if (isUuid(existing)) {
      setCookie(C.SESSION, existing, SESSION_DAYS);
      ssSet('sfpl_sid', existing);
      lsSet('sfpl_sid', existing);
      return existing;
    }
    return rotateSessionId();
  }

  function getEffectiveOid() {
    var liveCfg = window._sfpl || {};
    return (
      ds.oid ||
      liveCfg.oid ||
      (window.__SFPL_CMP_CONFIG__ && window.__SFPL_CMP_CONFIG__.oid) ||
      getStored(C.ORG) ||
      ''
    );
  }

  function getEffectiveOrg(overrideOrg) {
    var liveCfg = window._sfpl || {};
    return (
      overrideOrg ||
      liveCfg.subOrg ||
      getCookie(C.ORG_SLUG) ||
      getCookie('selected_org') ||
      lsGet('sfpl_' + C.ORG_SLUG) ||
      ds.org ||
      liveCfg.org ||
      (window.__SFPL_CMP_CONFIG__ && window.__SFPL_CMP_CONFIG__.site) ||
      ''
    );
  }

  // ─── Sticky Experiment & Component Attribution State ────────────────────────
  var activePageExperiments = {}; // xid -> { arm_id, decision_id, cid, preview_mode, cms_path }
  var storedComponents = {};      // cid -> { cid, xid, arm_id, decision_id, page, ts }
  var observedImpressions = new Set();

  function getStickyExpArm(xid) {
    if (!xid) return '';
    var key = '_sfpl_exp_' + xid;
    return getCookie(key) || lsGet(key) || '';
  }

  function getStickyDecisionId(xid) {
    if (!xid) return '';
    var key = '_sfpl_dec_' + xid;
    return getCookie(key) || lsGet(key) || '';
  }

  function setStickyExpArm(xid, armId, decisionId) {
    if (!xid || !armId) return;
    var expKey = '_sfpl_exp_' + xid;
    var decKey = '_sfpl_dec_' + xid;
    setCookie(expKey, armId, COOKIE_EXPIRY);
    lsSet(expKey, armId);
    if (decisionId) {
      setCookie(decKey, decisionId, COOKIE_EXPIRY);
      lsSet(decKey, decisionId);
    }
  }

  function loadStoredComponents() {
    var now = Date.now();
    var raw = lsGet(COMPONENTS_LS_KEY);
    var parsed = {};
    if (raw) {
      try { parsed = JSON.parse(raw) || {}; } catch (_) { parsed = {}; }
    }
    var cleaned = {};
    var dirty = false;
    Object.keys(parsed).forEach(function (cid) {
      var entry = parsed[cid];
      if (!entry || typeof entry !== 'object' || !entry.arm_id) {
        dirty = true;
        return;
      }
      if (entry.ts && now - Number(entry.ts) > COMPONENT_TTL_MS) {
        dirty = true;
        return;
      }
      cleaned[cid] = entry;
      if (entry.xid && !activePageExperiments[entry.xid]) {
        activePageExperiments[entry.xid] = {
          arm_id: entry.arm_id,
          decision_id: entry.decision_id || getStickyDecisionId(entry.xid),
          cid: cid,
          preview_mode: false
        };
      }
    });
    storedComponents = cleaned;
    if (dirty) {
      lsSet(COMPONENTS_LS_KEY, JSON.stringify(cleaned));
    }
    return storedComponents;
  }

  function syncComponentsCookie() {
    var pairs = [];
    Object.keys(storedComponents).slice(-8).forEach(function (cid) {
      var e = storedComponents[cid];
      if (e && e.arm_id) pairs.push(cid + ':' + e.arm_id);
    });
    if (pairs.length) {
      setCookie(COMPONENTS_COOKIE, pairs.join(';'), COOKIE_EXPIRY);
    }
  }

  function rememberComponent(cid, meta) {
    if (!cid) return null;
    loadStoredComponents();
    var m = meta || {};
    var existing = storedComponents[cid] || {};
    var armId = m.arm_id || m.arm || existing.arm_id || '';
    var xid = m.xid || existing.xid || '';
    var decisionId = m.decision_id || m.dec || existing.decision_id || '';
    if (!armId) return null;

    var record = {
      cid: String(cid),
      xid: String(xid || ''),
      arm_id: String(armId),
      decision_id: String(decisionId || ''),
      page: String(m.page || window.location.pathname || '/'),
      ts: Date.now()
    };
    storedComponents[cid] = record;
    lsSet(COMPONENTS_LS_KEY, JSON.stringify(storedComponents));
    setStored(C.COMPONENT, cid, COOKIE_EXPIRY);
    syncComponentsCookie();

    if (xid && !m.preview_mode) {
      setStickyExpArm(xid, armId, decisionId);
      // Persist component `xid` & `arm_id` as session/cookie vars when no paid-ad `mcid` owns top-level xid
      if (!getStored(C.MCID)) {
        setStored(C.EXPERIMENT, xid, COOKIE_EXPIRY);
        setStored(C.ARM_ID, armId, COOKIE_EXPIRY);
        if (decisionId) setStored('decision_id', decisionId, COOKIE_EXPIRY);
      }
    }
    if (xid) {
      activePageExperiments[xid] = {
        arm_id: armId,
        decision_id: decisionId,
        cid: String(cid),
        preview_mode: Boolean(m.preview_mode)
      };
    }
    return record;
  }

  function getPrimaryComponentId() {
    loadStoredComponents();
    var explicit = getStored(C.COMPONENT);
    if (explicit && storedComponents[explicit]) return explicit;
    var latestCid = '';
    var latestTs = -1;
    Object.keys(storedComponents).forEach(function (cid) {
      var ts = Number(storedComponents[cid].ts || 0);
      if (ts >= latestTs) {
        latestTs = ts;
        latestCid = cid;
      }
    });
    return latestCid || explicit || '';
  }

  function getComponentsSnapshot() {
    loadStoredComponents();
    var out = {};
    Object.keys(storedComponents).forEach(function (cid) {
      var e = storedComponents[cid];
      out[cid] = {
        arm_id: e.arm_id,
        xid: e.xid || '',
        decision_id: e.decision_id || ''
      };
    });
    return out;
  }

  // Migrate & strip any legacy `?sfpl_cmp=` URL query param so URLs stay clean.
  function consumeLegacyUrlCmpParam() {
    try {
      if (!window.location.search || window.location.search.indexOf('sfpl_cmp=') === -1) return;
      var u = new URL(window.location.href);
      var encoded = u.searchParams.get('sfpl_cmp');
      if (encoded) {
        try {
          var decoded = JSON.parse(window.atob(encoded));
          if (decoded && (decoded.cid || decoded.xid) && (decoded.arm || decoded.arm_id)) {
            rememberComponent(decoded.cid || decoded.xid, {
              xid: decoded.xid || '',
              arm_id: decoded.arm || decoded.arm_id,
              decision_id: decoded.dec || decoded.decision_id || ''
            });
          }
        } catch (_) {}
        u.searchParams.delete('sfpl_cmp');
        if (window.history && typeof window.history.replaceState === 'function') {
          window.history.replaceState(window.history.state, '', u.pathname + u.search + u.hash);
        }
      }
    } catch (_) {}
  }

  function readBootstrapCmpPayload() {
    if (window.__SFPL_CMP__ && window.__SFPL_CMP__.components) {
      return window.__SFPL_CMP__;
    }
    var el =
      document.querySelector('script[type="application/sfpl+cmp"]') ||
      document.querySelector('[data-sfpl-cmp-bootstrap]');
    if (!el) return null;
    var raw = el.getAttribute('data') || el.getAttribute('data-sfpl-cmp-bootstrap') || el.textContent || '';
    if (!raw) return null;
    try {
      var parsed = JSON.parse(raw);
      window.__SFPL_CMP__ = parsed;
      return parsed;
    } catch (_) {
      return null;
    }
  }

  function hydrateSsrComponentBandits() {
    var cmp = readBootstrapCmpPayload();
    if (!cmp || !cmp.components) return;
    if (cmp.vid && isUuid(cmp.vid) && !getCookie(C.VISITOR)) {
      setCookie(C.VISITOR, cmp.vid, VISITOR_EXPIRY);
      lsSet('sfpl_vid', cmp.vid);
    }
    Object.keys(cmp.components).forEach(function (cid) {
      var entry = cmp.components[cid];
      if (!entry || !entry.arm_id) return;
      if (entry.mode === 'bot_canonical' || entry.mode === 'fallback') return;
      rememberComponent(cid, {
        xid: entry.xid || '',
        arm_id: entry.arm_id,
        decision_id: entry.decision_id || '',
        page: window.location.pathname || '/'
      });
    });
  }

  // ─── Device, OS & Browser Detection ─────────────────────────────────────────
  function detectDevice() {
    try {
      var ua = navigator.userAgent || '';
      if (/iPad/i.test(ua) || (/Android/i.test(ua) && !/Mobile/i.test(ua))) return 'tablet';
      if (/iPhone|iPod|Android.*Mobile|BlackBerry|IEMobile|Windows Phone/i.test(ua)) return 'mobile';
      return 'desktop';
    } catch (_) {
      return 'desktop';
    }
  }

  function detectOS() {
    try {
      var ua = navigator.userAgent || '';
      if (/like Mac OS X/i.test(ua)) return 'ios';
      if (/Android/i.test(ua)) return 'android';
      if (/Windows/i.test(ua)) return 'windows';
      if (/OS X|macOS|Macintosh/i.test(ua)) return 'macos';
      if (/CrOS/i.test(ua)) return 'chromeos';
      if (/Linux/i.test(ua)) return 'linux';
      return '';
    } catch (_) {
      return '';
    }
  }

  function detectBrowser() {
    try {
      var ua = navigator.userAgent || '';
      if (/Edg\//i.test(ua)) return 'edge';
      if (/OPR\/|Opera/i.test(ua)) return 'opera';
      if (/Firefox\//i.test(ua)) return 'firefox';
      if (/Chrome\//i.test(ua) && !/Chromium/i.test(ua)) return 'chrome';
      if (/Safari\//i.test(ua) && !/Chrome/i.test(ua)) return 'safari';
      return '';
    } catch (_) {
      return '';
    }
  }

  // ─── Transport & Bandit Target Packaging ────────────────────────────────────
  function buildTenantHeaders(extraHeaders, overrideThost, overrideDkey) {
    var headers = Object.assign({}, extraHeaders || {});
    var thost = overrideThost || TRACKER_HOST;
    var shost = (window.location && window.location.hostname) || '';
    var dkey = overrideDkey || DOMAIN_KEY;
    if (thost) headers['X-SFPL-Tracker-Host'] = thost;
    if (shost) headers['X-SFPL-Site-Host'] = shost;
    if (dkey) headers['X-SFPL-Domain-Key'] = dkey;
    return headers;
  }

  var socket = null;
  function setupWebSocket() {
    if (!WS_URL || socket || typeof WebSocket !== 'function') return;
    try {
      socket = new WebSocket(WS_URL);
      socket.addEventListener('close', function () {
        socket = null;
        setTimeout(setupWebSocket, 3000);
      });
    } catch (_) {}
  }

  var BANDIT_DIRECT_EVENTS = {
    impression: 'view',
    viewed: 'view',
    click: 'engagement',
    cta_click: 'engagement',
    video_play: 'engagement',
    video_complete: 'engagement'
  };

  var BANDIT_FUNNEL_EVENTS = {
    signup: 'conversion',
    lead: 'conversion',
    subscribe: 'conversion',
    conversion: 'conversion',
    trial_start: 'conversion',
    google_signup: 'conversion',
    purchase: 'purchase',
    checkout: 'purchase',
    invoiced: 'purchase',
    st_subscribe: 'purchase'
  };

  function collectBanditTargets(json) {
    var enameLower = String(json.ename || '').toLowerCase();
    var etypLower = String(json.etyp || '').toLowerCase();
    var isFunnel =
      enameLower in BANDIT_FUNNEL_EVENTS ||
      etypLower === 'conversion' ||
      etypLower === 'purchase' ||
      etypLower === 'paid' ||
      Number(json.revenue) > 0;
    var isDirect =
      json.sync_bandit === true ||
      (Boolean(json.client_xid) && enameLower in BANDIT_DIRECT_EVENTS);

    if (!isFunnel && !isDirect) return [];

    var seen = {};
    var targets = [];

    function pushTarget(xid, armId, decisionId, cid, previewMode) {
      if (!xid || !armId || previewMode) return;
      var key = xid + '::' + armId;
      if (seen[key]) return;
      seen[key] = true;
      targets.push({
        xid: String(xid),
        arm_id: String(armId),
        decision_id: String(decisionId || getStickyDecisionId(xid) || ''),
        cid: String(cid || '')
      });
    }

    if (json.client_xid) {
      var pageExp = activePageExperiments[json.client_xid] || {};
      pushTarget(
        json.client_xid,
        json.client_arm_id || pageExp.arm_id || getStickyExpArm(json.client_xid),
        json.decision_id || pageExp.decision_id,
        json.cid || json.component_id || pageExp.cid || '',
        pageExp.preview_mode
      );
      return targets;
    }

    // Site-wide conversion / purchase: credit all active + stored component/CMS experiments!
    if (isFunnel || json.sync_bandit === true) {
      Object.keys(activePageExperiments).forEach(function (xid) {
        var exp = activePageExperiments[xid];
        if (exp) pushTarget(xid, exp.arm_id, exp.decision_id, exp.cid, exp.preview_mode);
      });
      Object.keys(storedComponents).forEach(function (cid) {
        var comp = storedComponents[cid];
        if (comp && comp.xid && comp.arm_id) {
          pushTarget(comp.xid, comp.arm_id, comp.decision_id, cid, false);
        }
      });
    }
    return targets;
  }

  function send(obj) {
    if (!TRACKER_URL) return;
    var payload = Object.assign({}, obj);
    if (!payload.thost && TRACKER_HOST) payload.thost = TRACKER_HOST;
    if (!payload.shost && window.location && window.location.hostname) payload.shost = window.location.hostname;
    if (DOMAIN_KEY && !payload.dkey) payload.dkey = DOMAIN_KEY;
    delete payload.auth;
    delete payload.accesstoken;
    delete payload.accessToken;
    delete payload.refreshtoken;
    delete payload.refreshToken;
    delete payload.sync_bandit;
    delete payload.client_xid;
    delete payload.client_arm_id;

    if (socket && socket.readyState === WebSocket.OPEN) {
      try {
        socket.send(JSON.stringify(payload));
        return;
      } catch (_) {}
    }

    try {
      window.fetch(TRACKER_URL + '/tr/v1/tr/', {
        method: 'POST',
        body: JSON.stringify(payload),
        headers: { 'Content-Type': 'application/json' },
        keepalive: true,
        credentials: 'omit',
        mode: 'cors'
      }).catch(function () {});
    } catch (_) {}
  }

  // Fallback direct API sync ONLY when TRACKER_URL is absent (local API-only dev).
  // In production, Go tracker writes directly to `sfpla.bandit_events` from `bandit_targets`.
  function syncBanditFallbackIfNoTracker(json, targets) {
    if (TRACKER_URL || !API_V1 || !targets || !targets.length) return;
    var oid = json.oid || getEffectiveOid();
    if (!oid) return;
    var enameLower = String(json.ename || 'conversion').toLowerCase();
    var etypLower = String(json.etyp || BANDIT_FUNNEL_EVENTS[enameLower] || BANDIT_DIRECT_EVENTS[enameLower] || 'conversion').toLowerCase();

    targets.forEach(function (entry) {
      try {
        window.fetch(API_V1 + '/client-bandit/' + encodeURIComponent(oid) + '/event', {
          method: 'POST',
          headers: buildTenantHeaders({ 'Content-Type': 'application/json' }, json.thost, json.dkey),
          body: JSON.stringify({
            xid: entry.xid,
            arm_id: entry.arm_id,
            decision_id: entry.decision_id || '',
            vid: json.vid || getOrSetVisitorId(),
            uid: json.uid || getStored(C.USER) || '',
            org: json.org || getEffectiveOrg(),
            ename: enameLower,
            etyp: etypLower,
            score: Number(json.score) || 0,
            revenue: Number(json.revenue) || 0,
            url: json.url || window.location.href,
            context: {
              cid: entry.cid || json.cid || '',
              device: json.device || detectDevice(),
              os: json.os || detectOS(),
              tz: json.tz || '',
              culture: json.culture || ''
            }
          }),
          keepalive: true,
          credentials: 'omit'
        }).catch(function () {});
      } catch (_) {}
    });
  }

  // ─── Core `track(params)` Function ──────────────────────────────────────────
  function track(params) {
    try {
      if (!isConsentAllowed()) return null;
      var input = params && typeof params === 'object' ? params : {};
      var json = Object.assign({}, input);

      loadStoredComponents();
      consumeLegacyUrlCmpParam();
      hydrateSsrComponentBandits();

      // 1) Load persisted session & attribution vars (`sessionStorage` + `localStorage` + `C.QPS` + cookies)
      var sessionVars = loadSessionVars();

      // 2) SSR Article & Headless CMS tracking bootstrap (layers onto sessionVars; URL params below still win)
      var articleEl = document.querySelector('[data-sfpl-article-slug]');
      if (articleEl) {
        var artSlug = articleEl.getAttribute('data-sfpl-article-slug');
        var artVer = articleEl.getAttribute('data-sfpl-article-ver');
        var artArm = articleEl.getAttribute('data-sfpl-article-arm');
        var artXid = articleEl.getAttribute('data-sfpl-article-xid');
        if (artSlug && !sessionVars.content) sessionVars.content = artSlug;
        if (artVer != null && artVer !== '') sessionVars.ver = artVer;
        if (artArm && !sessionVars.mcid) sessionVars.arm_id = artArm;
        if (artXid && !sessionVars.mcid) sessionVars.xid = artXid;
        if (artSlug && artArm) {
          setStickyExpArm(artXid || artSlug, artArm);
          activePageExperiments[artXid || artSlug] = {
            arm_id: artArm,
            decision_id: getStickyDecisionId(artXid || artSlug),
            preview_mode: false,
            cms_path: window.location.pathname
          };
        }
      }

      var cmsDivEl = document.querySelector('[data-sfpl-cms-tracking]');
      var cmsScriptEl = !cmsDivEl ? document.querySelector('script[type="application/sfpl+cms-tracking"]') : null;
      var cmsRaw = cmsDivEl
        ? cmsDivEl.getAttribute('data-sfpl-cms-tracking')
        : (cmsScriptEl ? cmsScriptEl.getAttribute('data') : null);
      if (cmsRaw) {
        var cms = null;
        try { cms = JSON.parse(cmsRaw); } catch (_) {}
        if (cms) {
          var cmsParams = {};
          try {
            cmsParams = typeof cms.params === 'string' ? (JSON.parse(cms.params) || {}) : (cms.params || {});
          } catch (_) { cmsParams = {}; }
          Object.keys(cmsParams).forEach(function (ck) {
            if (!SENSITIVE_PARAM_DENYLIST[ck] && cmsParams[ck] != null && cmsParams[ck] !== '' && sessionVars[ck] === undefined) {
              sessionVars[ck] = cmsParams[ck];
            }
          });
          if (cms.xid && !sessionVars.mcid) sessionVars.xid = cms.xid;
          else if (cms.xid && !sessionVars.xid) sessionVars.xid = cms.xid;
          if (cms.arm_id && !sessionVars.mcid) sessionVars.arm_id = cms.arm_id;
          else if (cms.arm_id && !sessionVars.arm_id) sessionVars.arm_id = cms.arm_id;
          if (cms.arm_id && !sessionVars.content) sessionVars.content = cms.arm_id;
          if (cms.ver != null && cms.ver !== '') sessionVars.ver = String(cms.ver);
          if (cms.mcid && !sessionVars.mcid) sessionVars.mcid = cms.mcid;
          if (cms.acquisition_arm_id && !sessionVars.acquisition_arm_id) sessionVars.acquisition_arm_id = cms.acquisition_arm_id;
          if (cms.decision_id && !sessionVars.decision_id) sessionVars.decision_id = cms.decision_id;
          if (cms.dkey && !sessionVars.dkey) sessionVars.dkey = cms.dkey;
          if (cms.thost && !json.thost) json.thost = cms.thost;
          if (cms.dkey && !json.dkey) json.dkey = cms.dkey;
          if (cms.xid && cms.arm_id) {
            setStickyExpArm(cms.xid, cms.arm_id, cms.decision_id);
            activePageExperiments[cms.xid] = {
              arm_id: cms.arm_id,
              decision_id: cms.decision_id || getStickyDecisionId(cms.xid),
              preview_mode: false,
              cms_path: window.location.pathname
            };
          }
        }
      }

      // 3) Live URL query params (just-in-time ad/link params win & update persisted sessionVars)
      var qps = parseQueryPairs(window.location.search);
      var gclidVal = qps.gclid || qps.wbraid || qps.gbraid;
      if (gclidVal) { json.gaid = gclidVal; setStored('_ga_gclid', gclidVal, COOKIE_EXPIRY); }
      if (qps.fbclid) { json.fbid = qps.fbclid; setStored('_fbc', 'fb.1.' + Date.now() + '.' + qps.fbclid, COOKIE_EXPIRY); }
      if (qps.msclkid) { json.msid = qps.msclkid; setStored('_uetmsclkid', qps.msclkid, COOKIE_EXPIRY); }
      if (qps.oid && isUuid(qps.oid)) { setStored(C.ORG, qps.oid, VISITOR_EXPIRY); }
      Object.keys(qps).forEach(function (k) {
        if (EVENT_SCOPED_ONLY_KEYS[k]) {
          if (json[k] === undefined && k !== 'gu') json[k] = qps[k];
          return;
        }
        sessionVars[k] = qps[k];
      });

      // 4) Referrer chain & URL (uses C.LAST_URL = '__tr_last' so `?ref=<uuid>` referral param is never overwritten!)
      json.last = input.last || getStored(C.LAST_URL) || document.referrer || '';
      json.url = input.url || window.location.href;
      if (json.ename === 'load' || json.ename === 'page_view' || json.ename === 'reroute') {
        setStored(C.LAST_URL, json.url, 1);
      }

      // 5) Persist merged sessionVars & hydrate `json` across all subsequent clicks/pages
      saveSessionVars(sessionVars);
      Object.keys(sessionVars).forEach(function (k) {
        if (json[k] === undefined) json[k] = sessionVars[k];
      });

      // 6) Attach persistent Component ID (`cid` / `component_id`) & component map to EVERY event
      var effectiveCid = json.cid || json.component_id || getPrimaryComponentId();
      if (effectiveCid) {
        json.cid = String(effectiveCid);
        json.component_id = String(effectiveCid);
        var compEntry = storedComponents[effectiveCid];
        if (compEntry) {
          if (json.client_xid === compEntry.xid || (!json.xid && compEntry.xid)) {
            json.xid = compEntry.xid;
          }
          if (json.client_xid === compEntry.xid || (!json.arm_id && compEntry.arm_id)) {
            json.arm_id = compEntry.arm_id;
          }
          if (!json.decision_id && compEntry.decision_id) {
            json.decision_id = compEntry.decision_id;
          }
        }
      }
      if (json.client_xid && !json.xid) json.xid = json.client_xid;
      if (json.client_arm_id && !json.arm_id) json.arm_id = json.client_arm_id;
      if (json.xid && !json.ename) json.ename = json.xid;

      // 7) Session idle rotation, inter-event duration & Visitor ID (UUIDs)
      var now = Date.now();
      var la = Number(getStored(C.LAST_ACTIVE) || 0);
      json.afk = la ? Math.max(0, now - la) : 0;
      setStored(C.LAST_ACTIVE, String(now), VISITOR_EXPIRY);
      json.sid = la && json.afk < SESSION_TIMEOUT ? getSessionId() : rotateSessionId();
      json.vid = getOrSetVisitorId();
      if (json.created === undefined) json.created = now;
      var prevEventTs = Number(ssGet(LAST_EVENT_TS_KEY) || lsGet(LAST_EVENT_TS_KEY) || 0);
      if (input.duration === undefined) {
        json.duration = prevEventTs && prevEventTs <= now ? Math.max(0, now - prevEventTs) : 0;
      }
      ssSet(LAST_EVENT_TS_KEY, String(now));
      lsSet(LAST_EVENT_TS_KEY, String(now));

      // 8) User, Tenant OID & Sub-Org
      var uid = getStored(C.USER); if (uid && !json.uid) json.uid = uid;
      var oid = getEffectiveOid(); if (oid && !json.oid) { json.oid = oid; setStored(C.ORG, oid, VISITOR_EXPIRY); }
      var orgSlug = getEffectiveOrg(json.org); if (orgSlug && !json.org) json.org = orgSlug;

      if (!json.thost && TRACKER_HOST) json.thost = TRACKER_HOST;
      if (!json.shost && window.location && window.location.hostname) json.shost = window.location.hostname;
      if (DOMAIN_KEY && !json.dkey) json.dkey = DOMAIN_KEY;

      // 9) Ad-network click cookies & client environment
      var gaid = getStored('_ga_gclid') || getCookie('_ga'); if (gaid && !json.gaid) json.gaid = gaid;
      var fbid = getStored('_fbc') || getCookie('_fbp'); if (fbid && !json.fbid) json.fbid = fbid;
      var msid = getStored('_uetmsclkid') || getCookie('MUID'); if (msid && !json.msid) json.msid = msid;

      try { json.tz = Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC'; } catch (_) { json.tz = 'UTC'; }
      json.culture = navigator.language || 'en-US';
      json.device = detectDevice();
      json.os = detectOS();
      var br = detectBrowser();
      if (br && !json.browser) json.browser = br;
      json.w = window.innerWidth || 0;
      json.h = window.innerHeight || 0;
      setStored(C.DEVICE, json.device, COOKIE_EXPIRY);
      setStored(C.OS, json.os, COOKIE_EXPIRY);

      if (json.direction) { json.dir = json.direction; delete json.direction; }
      json.tv = TRACKER_VERSION;
      if (!json.app) {
        json.app = cfg.app || ds.app || orgSlug || getHostRoot().split('.')[0] || 'web';
      }
      if (cfg.release || ds.release) json.rv = cfg.release || ds.release;

      // 10) Enrich `params` with reused sessionVars, stored component attribution & active experiments
      var componentsSnap = getComponentsSnapshot();
      var extraParams = {};
      Object.keys(sessionVars).forEach(function (k) {
        if (!SENSITIVE_PARAM_DENYLIST[k] && sessionVars[k] != null && sessionVars[k] !== '') {
          extraParams[k] = sessionVars[k];
        }
      });
      Object.assign(extraParams, json.params || {});
      if (effectiveCid) {
        extraParams.cid = String(effectiveCid);
        extraParams.component_id = String(effectiveCid);
      }
      if (Object.keys(componentsSnap).length > 0) {
        extraParams.components = componentsSnap;
      }
      if (Object.keys(activePageExperiments).length > 0) {
        extraParams.client_experiments = activePageExperiments;
      }
      if (Object.keys(extraParams).length > 0) {
        json.params = extraParams;
      }

      // 10) Collect bandit reward targets for direct ClickHouse `bandit_events` write on tracker
      var banditTargets = collectBanditTargets(json);
      if (banditTargets.length > 0) {
        json.bandit_targets = banditTargets;
      }

      if (json.first) {
        var firstEvt = Object.assign({}, json, { ename: 'visited', etyp: 'session' });
        delete firstEvt.bandit_targets;
        send(firstEvt);
      }
      send(json);
      syncBanditFallbackIfNoTracker(json, banditTargets);
      return json;
    } catch (_) {
      return null;
    }
  }

  // ─── Viewport Impressions, Client Bandit `decide` & Headless CMS ────────────
  function observeViewportImpression(targetEl, xid, armId, decisionId, isPreview, cid) {
    if (!targetEl || !xid || !armId || isPreview) return;
    var dedupKey = (cid ? cid + ':' : '') + xid + ':' + armId;
    if (observedImpressions.has(dedupKey)) return;

    function fireImpression() {
      if (observedImpressions.has(dedupKey)) return;
      observedImpressions.add(dedupKey);
      track({
        ename: 'impression',
        etyp: 'view',
        cid: cid || undefined,
        client_xid: xid,
        client_arm_id: armId,
        decision_id: decisionId || '',
        sync_bandit: true
      });
    }

    if (typeof IntersectionObserver === 'function') {
      var obs = new IntersectionObserver(function (entries) {
        entries.forEach(function (entry) {
          if (entry.isIntersecting) {
            obs.disconnect();
            fireImpression();
          }
        });
      }, { threshold: 0.25 });
      obs.observe(targetEl);
    } else {
      fireImpression();
    }
  }

  function hydrateBanditSlot(slotEl, xid, decision) {
    var payload = decision.payload || {};
    slotEl.setAttribute('data-sfpl-arm', decision.selected_arm_id);
    slotEl.querySelectorAll('[data-sfpl-field], [data-sfpl-slot]').forEach(function (el) {
      var field = el.getAttribute('data-sfpl-slot') || el.getAttribute('data-sfpl-field');
      if (!field || !(field in payload)) return;
      var val = payload[field];
      var tag = (el.tagName || '').toLowerCase();
      if ((tag === 'img' || tag === 'video') && typeof val === 'string') {
        el.setAttribute('src', val);
      } else if (tag === 'a' && field === 'cta_url' && typeof val === 'string') {
        el.setAttribute('href', val);
      } else if (val != null) {
        el.textContent = String(val);
      }
    });

    observeViewportImpression(slotEl, xid, decision.selected_arm_id, decision.decision_id, false, '');

    slotEl.querySelectorAll('[data-sfpl-cta], a, button').forEach(function (btn) {
      if (btn.dataset.sfplBound === '1') return;
      btn.dataset.sfplBound = '1';
      btn.addEventListener('click', function () {
        btn.dataset.sfplHandledClick = '1';
        track({
          ename: 'click',
          etyp: 'engagement',
          client_xid: xid,
          client_arm_id: decision.selected_arm_id,
          decision_id: decision.decision_id,
          sync_bandit: true
        });
      });
    });
  }

  function decide(xid, options) {
    var opts = options || {};
    var oid = opts.oid || getEffectiveOid();
    if (!API_V1 || !oid || !xid) return Promise.resolve(null);

    var vid = getOrSetVisitorId();
    var effectiveThost = opts.thost || TRACKER_HOST;
    var effectiveShost = (window.location && window.location.hostname) || '';
    var effectiveDkey = opts.dkey || DOMAIN_KEY || undefined;
    var body = {
      xid: xid,
      vid: vid,
      uid: getStored(C.USER) || '',
      org: getEffectiveOrg(opts.org),
      dkey: effectiveDkey,
      thost: effectiveThost,
      shost: effectiveShost,
      sticky: opts.sticky !== false,
      force_resample: Boolean(opts.forceResample),
      record_impression: Boolean(opts.recordImpression),
      candidate_arms: opts.candidateArms || undefined,
      context: Object.assign({
        device: detectDevice(),
        os: detectOS(),
        tz: (function () { try { return Intl.DateTimeFormat().resolvedOptions().timeZone; } catch (_) { return ''; } })(),
        culture: navigator.language || '',
        url: window.location.href,
        path: window.location.pathname,
        source: getStored(C.SOURCE) || '',
        medium: getStored(C.MEDIUM) || '',
        campaign: getStored(C.CAMPAIGN) || '',
        mcid: getStored(C.MCID) || '',
        cid: getPrimaryComponentId() || '',
        thost: effectiveThost,
        shost: effectiveShost
      }, opts.context || {})
    };

    return window.fetch(API_V1 + '/client-bandit/' + encodeURIComponent(oid) + '/decide', {
      method: 'POST',
      headers: buildTenantHeaders({ 'Content-Type': 'application/json' }, effectiveThost, effectiveDkey),
      body: JSON.stringify(body),
      credentials: 'omit'
    }).then(function (res) {
      if (!res.ok) return null;
      return res.json();
    }).then(function (decision) {
      if (!decision || !decision.selected_arm_id) return decision;
      setStickyExpArm(xid, decision.selected_arm_id, decision.decision_id);
      activePageExperiments[xid] = {
        arm_id: decision.selected_arm_id,
        decision_id: decision.decision_id || '',
        preview_mode: false
      };
      var selector = opts.targetSelector || '[data-sfpl-xid="' + xid + '"]';
      var slotEl = document.querySelector(selector);
      if (slotEl && decision.payload) hydrateBanditSlot(slotEl, xid, decision);
      return decision;
    }).catch(function () { return null; });
  }

  function resolveCms(options) {
    var opts = options || {};
    var mountEl = opts.mountEl || document.querySelector(opts.selector || '[data-sfpl-cms-root]');
    if (!mountEl) return Promise.resolve(null);

    var oid = opts.oid || mountEl.getAttribute('data-sfpl-oid') || getEffectiveOid();
    if (!API_V1 || !oid) return Promise.resolve(null);

    var pathname = opts.path || mountEl.getAttribute('data-sfpl-path') || window.location.pathname || ROUTE_PREFIX;
    var previewArm = opts.previewArm || '';
    try { previewArm = previewArm || new URLSearchParams(window.location.search).get('preview_arm') || ''; } catch (_) {}
    var vid = getOrSetVisitorId();

    var controller = typeof AbortController === 'function' ? new AbortController() : null;
    var timer = controller ? setTimeout(function () { controller.abort(); }, CMS_TIMEOUT_MS) : null;

    var effectiveOrg = getEffectiveOrg(opts.org || mountEl.getAttribute('data-sfpl-org'));
    var effectiveThost = opts.thost || TRACKER_HOST;
    var effectiveShost = (window.location && window.location.hostname) || '';
    var effectiveDkey = opts.dkey || DOMAIN_KEY || '';
    var reqUrl = API_V1 + '/cms/' + encodeURIComponent(oid) + '/resolve?path=' + encodeURIComponent(pathname) + '&vid=' + encodeURIComponent(vid);
    if (effectiveOrg) reqUrl += '&org=' + encodeURIComponent(effectiveOrg);
    if (effectiveThost) reqUrl += '&thost=' + encodeURIComponent(effectiveThost);
    if (effectiveShost) reqUrl += '&shost=' + encodeURIComponent(effectiveShost);
    if (effectiveDkey) reqUrl += '&dkey=' + encodeURIComponent(effectiveDkey);
    if (previewArm) reqUrl += '&preview_arm=' + encodeURIComponent(previewArm);

    return window.fetch(reqUrl, {
      headers: buildTenantHeaders({}, effectiveThost, effectiveDkey),
      signal: controller ? controller.signal : undefined,
      credentials: 'omit'
    }).then(function (res) {
      if (timer) clearTimeout(timer);
      if (!res.ok) return null;
      return res.json();
    }).then(function (data) {
      if (!data || !data.arm) return null;
      var xid = data.xid;
      var armId = data.selected_arm_id;
      var decisionId = (data.decision && data.decision.decision_id) || '';
      var isPreview = Boolean(data.decision && data.decision.preview_mode);

      if (!isPreview) setStickyExpArm(xid, armId, decisionId);
      activePageExperiments[xid] = {
        arm_id: armId,
        decision_id: decisionId,
        preview_mode: isPreview,
        cms_path: data.content_path
      };

      if (data.arm.headline) {
        var siteName = (data.config && data.config.site_name) || '';
        document.title = siteName ? (data.arm.headline + ' | ' + siteName) : data.arm.headline;
      }
      if (data.canonical_url) {
        var linkCanonical = document.querySelector('link[rel="canonical"]');
        if (!linkCanonical) {
          linkCanonical = document.createElement('link');
          linkCanonical.setAttribute('rel', 'canonical');
          document.head.appendChild(linkCanonical);
        }
        linkCanonical.setAttribute('href', data.canonical_url);
      }
      if (data.arm.html) {
        mountEl.innerHTML = data.arm.html;
      }
      if (!isPreview && !(data.decision && data.decision.is_bot)) {
        observeViewportImpression(mountEl, xid, armId, decisionId, isPreview, '');
      }
      mountEl.querySelectorAll('[data-sfpl-cms-cta]').forEach(function (ctaBtn) {
        ctaBtn.addEventListener('click', function () {
          if (isPreview) return;
          track({
            ename: 'conversion',
            etyp: 'conversion',
            score: 1,
            client_xid: xid,
            client_arm_id: armId,
            decision_id: decisionId,
            sync_bandit: true
          });
        });
      });
      mountEl.querySelectorAll('video.x-cms-video, video[data-sfpl-video-arm]').forEach(function (videoEl) {
        var playedSent = false;
        var completedSent = false;
        videoEl.addEventListener('play', function () {
          if (playedSent || isPreview) return;
          playedSent = true;
          track({ ename: 'video_play', etyp: 'engagement', client_xid: xid, client_arm_id: armId, decision_id: decisionId, sync_bandit: true });
        });
        videoEl.addEventListener('ended', function () {
          if (completedSent || isPreview) return;
          completedSent = true;
          track({ ename: 'video_complete', etyp: 'engagement', score: 0.5, client_xid: xid, client_arm_id: armId, decision_id: decisionId, sync_bandit: true });
        });
      });
      return data;
    }).catch(function () {
      if (timer) clearTimeout(timer);
      return null;
    });
  }

  function autoHydrateBanditAndCms() {
    hydrateSsrComponentBandits();
    if (!API_V1) return;
    var cmsRoot = document.querySelector('[data-sfpl-cms-root]');
    if (cmsRoot) resolveCms({ mountEl: cmsRoot });
    document.querySelectorAll('[data-sfpl-xid]').forEach(function (el) {
      if (el.classList && el.classList.contains('x-cms-article')) return;
      var xid = el.getAttribute('data-sfpl-xid');
      if (xid) decide(xid, { targetSelector: '[data-sfpl-xid="' + xid + '"]' });
    });
  }

  function setTrackerUser(uid, subOrgOrOid, jwt) {
    if (uid) setStored(C.USER, uid, VISITOR_EXPIRY);
    var tenantOid = getEffectiveOid();
    if (tenantOid) setStored(C.ORG, tenantOid, VISITOR_EXPIRY);
    if (subOrgOrOid && subOrgOrOid !== tenantOid) {
      setStored(C.ORG_SLUG, subOrgOrOid, VISITOR_EXPIRY);
    }
    if (jwt) setCookie(C.AUTH, jwt, COOKIE_EXPIRY);
  }

  // ─── Scroll Depth, Active Dwell, Rage Clicks & Click Heatmap Telemetry ──────
  var pageEnterTs = 0;
  var lastActiveInputTs = 0;
  var activeEngagementMs = 0;
  var maxScrollPct = 0;
  var exitFlushedForUrl = '';
  var recentClicks = [];

  function computeScrollPct() {
    try {
      var doc = document.documentElement || document.body;
      var scrollTop = window.pageYOffset || (doc && doc.scrollTop) || 0;
      var viewportH = window.innerHeight || (doc && doc.clientHeight) || 0;
      var fullH = Math.max((doc && doc.scrollHeight) || 0, (document.body && document.body.scrollHeight) || 0, 1);
      if (fullH <= viewportH) return 100;
      return Math.min(100, Math.max(0, Math.round(((scrollTop + viewportH) / fullH) * 100)));
    } catch (_) {
      return 0;
    }
  }

  function recordUserActivity() {
    var now = Date.now();
    if (lastActiveInputTs > 0) {
      var delta = now - lastActiveInputTs;
      if (delta > 0 && delta < 30000) {
        activeEngagementMs += delta;
      }
    }
    lastActiveInputTs = now;
  }

  function resetPageEngagement() {
    var now = Date.now();
    pageEnterTs = now;
    lastActiveInputTs = now;
    activeEngagementMs = 0;
    maxScrollPct = computeScrollPct();
    exitFlushedForUrl = '';
  }

  function flushPageEngagement(exitUrl) {
    var targetUrl = exitUrl || window.location.href;
    if (!targetUrl || exitFlushedForUrl === targetUrl || !pageEnterTs) return;
    if (isSkippedPath(window.location.pathname)) return;
    recordUserActivity();
    var dwellMs = Math.max(0, Date.now() - pageEnterTs);
    if (dwellMs < 250) return;
    exitFlushedForUrl = targetUrl;
    var finalScroll = Math.max(maxScrollPct, computeScrollPct());
    track({
      ename: 'page_exit',
      etyp: 'engagement',
      url: targetUrl,
      duration: dwellMs,
      params: {
        max_scroll_pct: finalScroll,
        active_ms: Math.min(dwellMs, Math.round(activeEngagementMs))
      }
    });
  }

  // Find enclosing component (`[data-sfpl-cmp]`) even when `data-sfpl-cmp` is placed on a sibling `<h1>` inside `.hero`.
  function findClickedComponentMeta(el) {
    if (!el || typeof el.closest !== 'function') return null;
    var cmpEl = el.closest('[data-sfpl-cmp]');
    if (!cmpEl) {
      var heroScope = el.closest('.hero, section, header');
      if (heroScope) cmpEl = heroScope.querySelector('[data-sfpl-cmp]');
    }
    if (!cmpEl) return null;
    var cid = cmpEl.getAttribute('data-sfpl-cmp');
    if (!cid) return null;
    var interactive = el.closest('a, button, [role="button"], input[type="submit"], [data-sfpl-cta], [data-sfpl-slot="cta"], [data-sfpl-field="cta"]');
    if (!interactive) return null;
    loadStoredComponents();
    var stored = storedComponents[cid] || {};
    return {
      cid: cid,
      xid: cmpEl.getAttribute('data-sfpl-cmp-xid') || stored.xid || '',
      arm_id: cmpEl.getAttribute('data-sfpl-cmp-arm') || stored.arm_id || '',
      decision_id: cmpEl.getAttribute('data-sfpl-cmp-dec') || stored.decision_id || '',
      interactive: interactive
    };
  }

  var started = false;
  var lastTrackedUrl = '';

  function initTracker() {
    if (started) return;
    started = true;

    loadStoredComponents();
    consumeLegacyUrlCmpParam();
    hydrateSsrComponentBandits();

    if (!pageEnterTs) resetPageEngagement();
    setupWebSocket();

    if (!isSkippedPath(window.location.pathname) && isConsentAllowed()) {
      if (!getCookie(C.VISITOR) && !lsGet('sfpl_vid')) {
        var vid = getOrSetVisitorId();
        track({ ename: 'visited', etyp: 'cookie', vid: vid });
      }
      if (!MANUAL_PAGEVIEW && TRACKER_URL) {
        lastTrackedUrl = window.location.href;
        track({ ename: 'load', etyp: 'page', url: lastTrackedUrl });
        autoHydrateBanditAndCms();
      }
    }

    // SPA History / Popstate Navigation Hooks (when not manually driven by framework PageTracker)
    if (!MANUAL_PAGEVIEW && window.history) {
      var handleRouteChange = function () {
        setTimeout(function () {
          var nextUrl = window.location.href;
          if (!nextUrl || nextUrl === lastTrackedUrl) return;
          if (isSkippedPath(window.location.pathname)) {
            lastTrackedUrl = nextUrl;
            return;
          }
          var prev = lastTrackedUrl;
          if (prev) flushPageEngagement(prev);
          resetPageEngagement();
          lastTrackedUrl = nextUrl;
          track({ ename: prev ? 'reroute' : 'load', etyp: 'page', last: prev || document.referrer, url: nextUrl });
          autoHydrateBanditAndCms();
        }, 0);
      };
      var origPush = window.history.pushState;
      var origReplace = window.history.replaceState;
      if (typeof origPush === 'function') {
        window.history.pushState = function () {
          var ret = origPush.apply(this, arguments);
          handleRouteChange();
          return ret;
        };
      }
      if (typeof origReplace === 'function') {
        window.history.replaceState = function () {
          var ret = origReplace.apply(this, arguments);
          handleRouteChange();
          return ret;
        };
      }
      window.addEventListener('popstate', handleRouteChange);
    }

    window.addEventListener('scroll', function () {
      recordUserActivity();
      var pct = computeScrollPct();
      if (pct > maxScrollPct) maxScrollPct = pct;
    }, { passive: true });

    window.addEventListener('pointerdown', recordUserActivity, { passive: true });
    window.addEventListener('keydown', recordUserActivity, { passive: true });

    document.addEventListener('visibilitychange', function () {
      if (document.visibilityState === 'hidden') {
        flushPageEngagement(window.location.href);
      } else if (document.visibilityState === 'visible') {
        lastActiveInputTs = Date.now();
        exitFlushedForUrl = '';
      }
    });
    window.addEventListener('pagehide', function () {
      flushPageEngagement(window.location.href);
    });

    window.addEventListener('click', function (e) {
      if (isSkippedPath(window.location.pathname)) return;
      var el = e.target;
      if (!el) return;
      recordUserActivity();
      var tag = (el.tagName || '').toLowerCase();
      if (tag === 'canvas') return;

      var now = Date.now();
      var cx = Number(e.clientX || 0);
      var cy = Number(e.clientY || 0);
      recentClicks.push({ ts: now, cx: cx, cy: cy });
      while (recentClicks.length > 5) recentClicks.shift();
      var nearbyRapid = recentClicks.filter(function (c) {
        return now - c.ts <= 800 && Math.hypot(cx - c.cx, cy - c.cy) <= 30;
      }).length;
      var isRage = nearbyRapid >= 3;

      var text = (el.textContent || '').trim().substring(0, 50).toLowerCase();
      var trackEl = el.closest ? el.closest('[data-track]') : null;
      var trackData = trackEl && trackEl.dataset ? trackEl.dataset.track : '';
      var altEl = el.closest ? el.closest('[alt]') : null;
      var alt = altEl ? altEl.getAttribute('alt') : '';
      var label = trackData || text || alt || (isRage ? tag : '');

      var cmpMeta = findClickedComponentMeta(el);
      var cmpAlreadyFired = cmpMeta && cmpMeta.interactive && cmpMeta.interactive.dataset.sfplCmpJustClicked === '1';
      if (cmpAlreadyFired) {
        cmpMeta.interactive.dataset.sfplCmpJustClicked = '';
      }

      if (label || isRage || cmpMeta) {
        var vw = window.innerWidth || 0;
        var vh = window.innerHeight || 0;
        var clickParams = {
          firsttext: label || tag,
          x: Math.round(e.pageX || cx),
          y: Math.round(e.pageY || cy),
          vx: vw > 0 ? +(cx / vw).toFixed(4) : 0,
          vy: vh > 0 ? +(cy / vh).toFixed(4) : 0,
          tag: tag
        };
        var idOwner = el.id ? el : (el.closest ? el.closest('[id]') : null);
        if (idOwner && idOwner.id) clickParams.el_id = String(idOwner.id).substring(0, 64);
        var anchor = el.closest ? el.closest('a') : null;
        if (anchor && anchor.href) clickParams.href = String(anchor.href).substring(0, 300);
        if (isRage) clickParams.rage = 1;

        var evt = { ename: 'click', etyp: 'engagement', params: clickParams };
        if (cmpMeta && cmpMeta.xid && cmpMeta.arm_id && !cmpAlreadyFired) {
          evt.cid = cmpMeta.cid;
          evt.client_xid = cmpMeta.xid;
          evt.client_arm_id = cmpMeta.arm_id;
          evt.decision_id = cmpMeta.decision_id || '';
          evt.sync_bandit = true;
        }
        track(evt);
      }

      // SSR CMS article CTA click -> fire bandit conversion reward (avoiding duplicate if client resolveCms bound it)
      var cmsCtaEl = el.closest ? el.closest('[data-sfpl-cms-cta]') : null;
      if (cmsCtaEl && !(el.closest && el.closest('[data-sfpl-cms-root]'))) {
        var cmsDiv = document.querySelector('[data-sfpl-cms-tracking]');
        var cmsScr = !cmsDiv ? document.querySelector('script[type="application/sfpl+cms-tracking"]') : null;
        var raw = cmsDiv ? cmsDiv.getAttribute('data-sfpl-cms-tracking') : (cmsScr ? cmsScr.getAttribute('data') : '');
        if (raw) {
          try {
            var cms = JSON.parse(raw);
            if (cms && cms.xid && cms.arm_id) {
              track({
                ename: 'conversion',
                etyp: 'conversion',
                score: 1,
                client_xid: cms.xid,
                client_arm_id: cms.arm_id,
                decision_id: cms.decision_id || '',
                sync_bandit: true
              });
            }
          } catch (_) {}
        }
      }
    });
  }

  // ─── Attach Public SDK Methods & Drain Pre-Load Queue ───────────────────────
  track.__unified = true;
  track.version = TRACKER_VERSION;
  track.init = initTracker;
  track.decide = decide;
  track.resolveCms = resolveCms;
  track.autoHydrate = autoHydrateBanditAndCms;
  track.setUser = setTrackerUser;
  track.setConsent = setConsent;
  track.isConsentAllowed = isConsentAllowed;
  track.hasCookieDirective = function () { return HAS_COOKIE_DIRECTIVE; };
  track.getVisitorId = getOrSetVisitorId;
  track.getSessionId = getSessionId;
  track.rotateSessionId = rotateSessionId;
  track.rememberComponent = rememberComponent;
  track.getComponents = getComponentsSnapshot;
  track.getComponentId = getPrimaryComponentId;
  track.getSessionVars = loadSessionVars;
  track.setSessionVars = saveSessionVars;
  track.getAttribution = getAttribution;
  track.observeImpression = observeViewportImpression;
  track.resetPageEngagement = resetPageEngagement;
  track.flushPageEngagement = flushPageEngagement;
  track.getTrackerUrl = function () { return TRACKER_URL; };
  track.getTrackerHost = function () { return TRACKER_HOST; };
  track.getDomainKey = function () { return DOMAIN_KEY; };
  track.getEffectiveOrg = getEffectiveOrg;
  track.getEffectiveOid = getEffectiveOid;
  track.getActiveExperiments = function () { return Object.assign({}, activePageExperiments); };

  window.__SFPL_TR_LOADED__ = true;
  window.track = track;
  window._track = track;
  window._sfpl = Object.assign(window._sfpl || {}, {
    track: track,
    init: initTracker,
    decide: decide,
    resolveCms: resolveCms,
    autoHydrate: autoHydrateBanditAndCms,
    setUser: setTrackerUser,
    setConsent: setConsent,
    isConsentAllowed: isConsentAllowed,
    getVisitorId: getOrSetVisitorId,
    getSessionId: getSessionId,
    rotateSessionId: rotateSessionId,
    rememberComponent: rememberComponent,
    getComponents: getComponentsSnapshot,
    getComponentId: getPrimaryComponentId,
    getSessionVars: loadSessionVars,
    setSessionVars: saveSessionVars,
    getAttribution: getAttribution,
    resetPageEngagement: resetPageEngagement,
    flushPageEngagement: flushPageEngagement,
    getTrackerUrl: track.getTrackerUrl,
    getTrackerHost: track.getTrackerHost,
    getDomainKey: track.getDomainKey,
    getEffectiveOrg: getEffectiveOrg
  });

  initTracker();

  // Drain any queued calls placed before `tr.js` finished loading.
  if (preQueue.length) {
    preQueue.forEach(function (item) {
      try {
        if (Array.isArray(item)) {
          var method = item[0];
          var args = item.slice(1);
          if (typeof method === 'string' && typeof track[method] === 'function') {
            track[method].apply(null, args);
          } else if (typeof method === 'object' && method !== null) {
            track(method);
          }
        } else if (item && typeof item === 'object') {
          track(item);
        }
      } catch (_) {}
    });
  }
})(typeof window !== 'undefined' ? window : null, typeof document !== 'undefined' ? document : null);
