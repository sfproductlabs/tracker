/**
 * cmp.js — Universal Component A/B/Z Bandit Hydration & Attribution SDK
 * https://github.com/sfproductlabs/tracker
 *
 * Served from `https://tr.<tenant>/cmp.js` (and `/tr/v1/cmp.js`, aliased at `/sfpl-cmp.js`).
 * Works seamlessly alongside `tr.js` (or standalone) across SSR MPA sites, Next.js SPAs,
 * and static pages.
 *
 * Key behaviors:
 *   1. Reads SSR bootstrap (`<script type="application/sfpl+cmp" data="...">` or `window.__SFPL_CMP__`)
 *      or fetches `GET {tracker}/tr/v1/components/resolve?site=&page=&vid=`.
 *   2. Persists `{ cid, xid, arm_id, decision_id }` in `localStorage['sfpl_components']` + 1st-party
 *      cookies (`cid`, `_sfpl_cmp`, `_sfpl_exp_<xid>`) — NEVER mutates the URL with `?sfpl_cmp=`.
 *   3. Hydrates `[data-sfpl-slot]` AND `[data-sfpl-field]` (both wrapper containers and sibling
 *      hero elements) while preserving SSR-rendered inner markup when `data-sfpl-cmp-arm` already matches.
 *   4. Fires viewport impressions (`IntersectionObserver` 0.25) and delegates telemetry through `window.track`.
 */
(function (window, document) {
  'use strict';
  if (!window || !document) return;
  if (window.__SFPL_CMP_LOADED__) return;
  window.__SFPL_CMP_LOADED__ = true;

  var currentScript = document.currentScript || (function () {
    var scripts = document.querySelectorAll('script[src*="/cmp.js"], script[src*="/sfpl-cmp.js"]');
    return scripts.length ? scripts[scripts.length - 1] : null;
  })();

  var ds = (currentScript && currentScript.dataset) || {};
  var STYLE_ALLOWLIST = [
    'color', 'background-color', 'background', 'border-color', 'border-radius',
    'font-size', 'font-weight', 'letter-spacing', 'padding', 'text-transform'
  ];
  var UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
  var COMPONENTS_LS_KEY = 'sfpl_components';
  var COMPONENTS_COOKIE = '_sfpl_cmp';
  var COOKIE_EXPIRY = 30;
  var VISITOR_EXPIRY = 99999;
  var observedImpressions = {};

  function trimSlash(s) {
    return String(s || '').trim().replace(/\/+$/, '');
  }

  function uuid() {
    if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
      return crypto.randomUUID();
    }
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function (c) {
      var r = (Math.random() * 16) | 0;
      return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
    });
  }

  function getHostRoot() {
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

  function getCookie(name) {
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

  function lsGet(k) {
    try { return window.localStorage.getItem(k); } catch (_) { return null; }
  }

  function lsSet(k, v) {
    try {
      if (v == null || v === '') window.localStorage.removeItem(k);
      else window.localStorage.setItem(k, String(v));
    } catch (_) {}
  }

  function getOrSetVid() {
    if (window.track && typeof window.track.getVisitorId === 'function') {
      return window.track.getVisitorId();
    }
    var vid = getCookie('vid') || lsGet('sfpl_vid') || '';
    if (!UUID_RE.test(vid)) {
      vid = uuid();
    }
    setCookie('vid', vid, VISITOR_EXPIRY);
    lsSet('sfpl_vid', vid);
    return vid;
  }

  function resolveConfig() {
    var c = window.__SFPL_CMP_CONFIG__ || {};
    var sfpl = window._sfpl || {};
    var tracker = trimSlash(
      c.tracker ||
      sfpl.trackerUrl ||
      ds.trackerUrl ||
      ds.trackerHost ||
      (window.track && typeof window.track.getTrackerUrl === 'function' ? window.track.getTrackerUrl() : '')
    );
    if (tracker && !/^https?:\/\//i.test(tracker)) tracker = 'https://' + tracker;
    if (!tracker && currentScript && currentScript.src) {
      try {
        var u = new URL(currentScript.src, window.location.href);
        if (u.hostname && (u.hostname.indexOf('tr.') === 0 || u.origin !== window.location.origin)) {
          tracker = trimSlash(u.origin);
        }
      } catch (_) {}
    }
    if (!tracker) {
      var root = getHostRoot();
      if (root) tracker = 'https://tr.' + root;
    }
    var site = String(
      c.site ||
      ds.site ||
      ds.org ||
      sfpl.org ||
      (window.__SFPL_CMP__ && window.__SFPL_CMP__.site) ||
      (getHostRoot() ? getHostRoot().split('.')[0] : 'default')
    ).toLowerCase();
    var oid = String(c.oid || ds.oid || sfpl.oid || getCookie('oid') || lsGet('sfpl_oid') || '');
    return {
      tracker: tracker,
      site: site,
      oid: oid,
      page: c.page || window.location.pathname || '/'
    };
  }

  function isConsentAllowed() {
    if (window.track && typeof window.track.isConsentAllowed === 'function') {
      return window.track.isConsentAllowed();
    }
    var sfpl = window._sfpl || {};
    var trScript = document.querySelector('script[src*="/tr.js"]');
    var hasDirective = Boolean(
      sfpl.cookieDirective ||
      ds.cookieDirective === '1' ||
      ds.cookieDirective === 'true' ||
      (trScript && trScript.dataset && (trScript.dataset.cookieDirective === '1' || trScript.dataset.cookieDirective === 'true'))
    );
    if (!hasDirective) return true;
    var raw = String(getCookie('cookie_consent') || getCookie('CookieConsent') || lsGet('sfpl_cookie_consent') || '').trim().toLowerCase();
    return !(raw === 'false' || raw === '0' || raw === 'denied' || raw === 'opt_out' || raw === 'declined');
  }

  function persistComponentDecision(cid, xid, armId, decisionId, page) {
    if (!cid || !armId || !isConsentAllowed()) return;
    if (window.track && typeof window.track.rememberComponent === 'function') {
      window.track.rememberComponent(cid, {
        xid: xid || '',
        arm_id: armId,
        decision_id: decisionId || '',
        page: page || window.location.pathname || '/'
      });
      return;
    }
    var map = {};
    try { map = JSON.parse(lsGet(COMPONENTS_LS_KEY) || '{}') || {}; } catch (_) { map = {}; }
    map[cid] = {
      cid: String(cid),
      xid: String(xid || ''),
      arm_id: String(armId),
      decision_id: String(decisionId || ''),
      page: String(page || window.location.pathname || '/'),
      ts: Date.now()
    };
    lsSet(COMPONENTS_LS_KEY, JSON.stringify(map));
    lsSet('sfpl_cid', String(cid));
    setCookie('cid', String(cid), COOKIE_EXPIRY);
    var pairs = Object.keys(map).slice(-8).map(function (k) {
      return map[k] && map[k].arm_id ? (k + ':' + map[k].arm_id) : '';
    }).filter(Boolean);
    if (pairs.length) setCookie(COMPONENTS_COOKIE, pairs.join(';'), COOKIE_EXPIRY);
    if (xid) {
      setCookie('_sfpl_exp_' + xid, armId, COOKIE_EXPIRY);
      lsSet('_sfpl_exp_' + xid, armId);
      if (decisionId) {
        setCookie('_sfpl_dec_' + xid, decisionId, COOKIE_EXPIRY);
        lsSet('_sfpl_dec_' + xid, decisionId);
      }
    }
  }

  function sanitizeStyle(raw) {
    if (!raw || typeof raw !== 'string') return '';
    var out = [];
    raw.split(';').forEach(function (decl) {
      var idx = decl.indexOf(':');
      if (idx <= 0) return;
      var prop = decl.slice(0, idx).trim().toLowerCase();
      var val = decl.slice(idx + 1).trim();
      if (STYLE_ALLOWLIST.indexOf(prop) === -1) return;
      if (/url\s*\(|expression\s*\(|javascript:|@import|behavior\s*:/i.test(val)) return;
      out.push(prop + ':' + val);
    });
    return out.join(';');
  }

  function sanitizeHtml(raw) {
    if (!raw || typeof raw !== 'string') return '';
    var s = raw
      .replace(/<\s*(script|iframe|object|embed|form|style|link|meta)[^>]*>[\s\S]*?<\s*\/\s*\1\s*>/gi, '')
      .replace(/<\s*(script|iframe|object|embed|form|style|link|meta)[^>]*\/?>/gi, '');
    s = s.replace(/\son[a-z]+\s*=\s*("[^"]*"|'[^']*'|[^\s>]+)/gi, '');
    s = s.replace(/\s(href|src)\s*=\s*(['"])\s*javascript:[^'"]*\2/gi, '');
    return s;
  }

  function inferSlotKind(el, name) {
    var tag = (el.tagName || '').toLowerCase();
    if (tag === 'img' || tag === 'video') return 'image';
    if (tag === 'a' || name === 'cta' || name === 'cta_text') return 'cta';
    return 'text';
  }

  function applySlot(el, slotDef, value, payload) {
    if (value === undefined || value === null) return;
    var name = slotDef.name;
    var kind = slotDef.kind || inferSlotKind(el, name);
    var tag = (el.tagName || '').toLowerCase();

    if (kind === 'text') {
      el.textContent = String(value);
    } else if (kind === 'image') {
      if (typeof value === 'object') {
        if (value.src && (tag === 'img' || tag === 'video')) el.setAttribute('src', String(value.src));
        if (value.alt && tag === 'img') el.setAttribute('alt', String(value.alt));
      } else if (typeof value === 'string') {
        if (name.slice(-4) === '_alt' && tag === 'img') {
          el.setAttribute('alt', value);
        } else if (tag === 'img' || tag === 'video') {
          el.setAttribute('src', value);
        } else {
          el.textContent = value;
        }
      }
    } else if (kind === 'cta' || kind === 'link') {
      if (typeof value === 'object') {
        if (value.text != null) el.textContent = String(value.text);
        var targetHref = value.href || (payload && payload.cta_url);
        if (targetHref && /^(\/|https?:\/\/|mailto:|#)/i.test(String(targetHref))) {
          var anchorObj = tag === 'a' ? el : (el.closest ? el.closest('a') : null);
          if (anchorObj) anchorObj.setAttribute('href', String(targetHref));
        }
      } else {
        el.textContent = String(value);
        if (payload && payload.cta_url && /^(\/|https?:\/\/|mailto:|#)/i.test(String(payload.cta_url))) {
          var anchorEl = tag === 'a' ? el : (el.closest ? el.closest('a') : null);
          if (anchorEl) anchorEl.setAttribute('href', String(payload.cta_url));
        }
      }
    } else if (kind === 'style') {
      var clean = sanitizeStyle(typeof value === 'string' ? value : '');
      if (clean) {
        var prev = el.getAttribute('style') || '';
        el.setAttribute('style', (prev ? prev.replace(/;?\s*$/, ';') : '') + clean);
      }
    } else if (kind === 'html_block') {
      el.innerHTML = sanitizeHtml(String(value));
    }
  }

  function collectSlotNodes(root, cid) {
    var nodes = [];
    var seen = new Set();
    function addNode(el) {
      if (!el || seen.has(el)) return;
      var ownerCmp = el.closest ? el.closest('[data-sfpl-cmp]') : null;
      if (ownerCmp && ownerCmp !== root && ownerCmp.getAttribute('data-sfpl-cmp') !== cid) return;
      seen.add(el);
      nodes.push(el);
    }
    if (root.hasAttribute('data-sfpl-slot') || root.hasAttribute('data-sfpl-field')) {
      addNode(root);
    }
    root.querySelectorAll('[data-sfpl-slot], [data-sfpl-field]').forEach(addNode);

    // Support patterns where `data-sfpl-cmp` is placed directly on `<h1>` and `subheadline`/`cta`
    // are sibling elements inside the hero container (e.g. EvilPet `index.html`).
    var rootTag = (root.tagName || '').toLowerCase();
    if ((rootTag === 'h1' || rootTag === 'h2' || rootTag === 'h3' || nodes.length <= 1) && root.parentElement) {
      root.parentElement.querySelectorAll('[data-sfpl-slot], [data-sfpl-field]').forEach(addNode);
    }
    return nodes;
  }

  function emitTelemetry(evt) {
    if (!isConsentAllowed()) return;
    if (window.track && typeof window.track === 'function') {
      window.track(evt);
      return;
    }
    // If `tr.js` is still loading via `defer`, push onto `_sfplQueue` if other tr.js script exists
    var hasTrScript = Boolean(document.querySelector('script[src*="/tr.js"]'));
    if (hasTrScript) {
      window._sfplQueue = window._sfplQueue || [];
      window._sfplQueue.push(evt);
      return;
    }
    // Pure standalone fallback (when cmp.js is embedded without tr.js)
    var cfg = resolveConfig();
    if (!cfg.tracker) return;
    var vid = getOrSetVid();
    var payload = Object.assign({
      vid: vid,
      oid: cfg.oid || undefined,
      org: cfg.site || undefined,
      url: window.location.href,
      last: document.referrer || '',
      shost: window.location.hostname || ''
    }, evt);
    if (evt.client_xid && evt.client_arm_id) {
      payload.xid = evt.client_xid;
      payload.arm_id = evt.client_arm_id;
      payload.bandit_targets = [{
        xid: evt.client_xid,
        arm_id: evt.client_arm_id,
        decision_id: evt.decision_id || '',
        cid: evt.cid || ''
      }];
    }
    delete payload.client_xid;
    delete payload.client_arm_id;
    delete payload.sync_bandit;
    try {
      window.fetch(cfg.tracker + '/tr/v1/tr/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        keepalive: true,
        credentials: 'omit',
        mode: 'cors'
      }).catch(function () {});
    } catch (_) {}
  }

  function observeImpression(targetEl, cid, xid, armId, decisionId) {
    if (!targetEl || !xid || !armId) return;
    // Delegate to `tr.js` observer if available so `observedImpressions` is shared in one place
    if (window.track && typeof window.track.observeImpression === 'function') {
      window.track.observeImpression(targetEl, xid, armId, decisionId, false, cid);
      return;
    }
    var key = cid + ':' + xid + ':' + armId;
    if (observedImpressions[key]) return;

    function fire() {
      if (observedImpressions[key]) return;
      observedImpressions[key] = true;
      emitTelemetry({
        ename: 'impression',
        etyp: 'view',
        cid: cid,
        component_id: cid,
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
            fire();
          }
        });
      }, { threshold: 0.25 });
      obs.observe(targetEl);
    } else {
      fire();
    }
  }

  function hydrateComponent(cid, entry) {
    if (!entry || typeof entry !== 'object') return;
    var root = document.querySelector('[data-sfpl-cmp="' + cid + '"]');
    if (!root) return;

    var payload = entry.payload || {};
    var slotsList = Array.isArray(entry.slots) ? entry.slots : [];
    var slotMap = {};
    slotsList.forEach(function (s) {
      if (s && s.name) slotMap[s.name] = s;
    });

    var arm = entry.arm_id || '';
    var xid = entry.xid || '';
    var decisionId = entry.decision_id || '';
    var ssrArm = root.getAttribute('data-sfpl-cmp-arm') || root.getAttribute('data-sfpl-cmp-ssr-arm') || '';

    if (arm) root.setAttribute('data-sfpl-cmp-arm', arm);
    if (xid) root.setAttribute('data-sfpl-cmp-xid', xid);
    if (decisionId) root.setAttribute('data-sfpl-cmp-dec', decisionId);

    // Only overwrite DOM slot contents if SSR did not already render this exact arm
    if (!ssrArm || ssrArm !== arm) {
      var slotNodes = collectSlotNodes(root, cid);
      slotNodes.forEach(function (el) {
        var name = el.getAttribute('data-sfpl-slot') || el.getAttribute('data-sfpl-field');
        if (!name || !(name in payload)) return;
        var def = slotMap[name] || { name: name };
        applySlot(el, def, payload[name], payload);
      });
    }

    if (entry.mode === 'bot_canonical' || entry.mode === 'fallback' || !arm) return;

    persistComponentDecision(cid, xid, arm, decisionId, window.location.pathname || '/');

    var containerEl = (function () {
      var t = (root.tagName || '').toLowerCase();
      return (t === 'h1' || t === 'h2' || t === 'h3') && root.parentElement ? root.parentElement : root;
    })();

    if (xid) {
      observeImpression(containerEl, cid, xid, arm, decisionId);
    }

    // Bind fallback click handler ONLY when `tr.js` is NOT present on the page
    // (when `tr.js` is present, its unified click listener captures heatmap coords + component bandit click together).
    var hasUnifiedTr = Boolean(
      (window.track && window.track.__unified) ||
      document.querySelector('script[src*="/tr.js"]')
    );
    if (!hasUnifiedTr && xid && containerEl.dataset.sfplCmpFallbackClick !== '1') {
      containerEl.dataset.sfplCmpFallbackClick = '1';
      containerEl.addEventListener('click', function (ev) {
        var t = ev.target;
        if (!t || !t.closest) return;
        var hit = t.closest('[data-sfpl-cta], [data-sfpl-slot="cta"], [data-sfpl-field="cta"], a, button, input[type="submit"]');
        if (!hit) return;
        emitTelemetry({
          ename: 'click',
          etyp: 'engagement',
          cid: cid,
          component_id: cid,
          client_xid: xid,
          client_arm_id: arm,
          decision_id: decisionId || '',
          sync_bandit: true
        });
      }, { passive: true });
    }
  }

  function hydrateAll(data) {
    if (!data || !data.components) return;
    if (data.vid && UUID_RE.test(data.vid) && !getCookie('vid')) {
      setCookie('vid', data.vid, VISITOR_EXPIRY);
      lsSet('sfpl_vid', data.vid);
    }
    var comps = data.components;
    Object.keys(comps).forEach(function (cid) {
      hydrateComponent(cid, comps[cid]);
    });
  }

  function readBootstrapData() {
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

  function boot() {
    var bootData = readBootstrapData();
    if (bootData && bootData.components && Object.keys(bootData.components).length > 0) {
      hydrateAll(bootData);
      return;
    }
    if (!document.querySelector('[data-sfpl-cmp]')) return;

    var cfg = resolveConfig();
    if (!cfg.tracker) return;
    var vid = getOrSetVid();
    var q =
      'site=' + encodeURIComponent(cfg.site) +
      '&page=' + encodeURIComponent(window.location.pathname || cfg.page || '/') +
      '&vid=' + encodeURIComponent(vid);
    try {
      window.fetch(cfg.tracker + '/tr/v1/components/resolve?' + q, {
        method: 'GET',
        credentials: 'omit',
        mode: 'cors'
      }).then(function (r) {
        return r.ok ? r.json() : null;
      }).then(function (d) {
        if (d && d.components) {
          window.__SFPL_CMP__ = d;
          hydrateAll(d);
        }
      }).catch(function () {});
    } catch (_) {}
  }

  var api = {
    refresh: boot,
    hydrate: hydrateAll,
    getComponents: function () {
      if (window.track && typeof window.track.getComponents === 'function') {
        return window.track.getComponents();
      }
      try { return JSON.parse(lsGet(COMPONENTS_LS_KEY) || '{}') || {}; } catch (_) { return {}; }
    },
    track: function (ename, extra) {
      var ext = extra && typeof extra === 'object' ? extra : {};
      emitTelemetry(Object.assign({
        ename: ename || 'conversion',
        etyp: ename === 'purchase' ? 'purchase' : 'conversion',
        sync_bandit: true
      }, ext));
    }
  };

  window.cmp = api;
  window.sfplComponent = api;

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', boot);
  } else {
    boot();
  }
})(typeof window !== 'undefined' ? window : null, typeof document !== 'undefined' ? document : null);
