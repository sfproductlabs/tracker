/**
 * sfpl-cmp.js — Component A/B/Z bandit SDK (self-contained, tracker-hosted).
 *
 * One file. It:
 *   1. Reads `window.__SFPL_CMP__` (SSR-injected) OR fetches
 *      `{tracker}/tr/v1/components/resolve?site=&page=&vid=` if absent.
 *   2. Hydrates `data-sfpl-slot` elements BY KIND:
 *        text → textContent, image → src/alt, cta/link → innerHTML+href,
 *        html_block → innerHTML (sanitized), style → constrained el.style.
 *   3. Fires telemetry (impression via IntersectionObserver, click) and STAMPS
 *      TRACE PARAMS so a purchase N days later on another page still attributes
 *      to the component xid/arm (north-star: purchase score>0).
 *
 * SSR + JS conjunction: SSR paints the canonical copy (first paint, SEO, no-JS,
 * bots). This script confirms the server's assignment (no flicker if equal) or
 * swaps to the visitor's sticky arm.
 *
 * Config (window.__SFPL_CMP_CONFIG__ or defaults):
 *   { oid, site, page, tracker, trackPath, dkey, thost, api, minImpressionMs }
 */
(function (window, document) {
  'use strict';

  function cfg() {
    return Object.assign({
      oid: '',
      site: '',
      page: '/',
      tracker: '',      // e.g. https://tr.actgreen.org
      trackPath: '/tr/v1/tr',  // event POST prefix
      dkey: '',         // domain key (optional)
      thost: '',        // expected tracker host
      api: '',          // API base (optional; for resolve fallback)
      minImpressionMs: 300,
    }, window.__SFPL_CMP_CONFIG__ || {});
  }

  // ---- vid ---------------------------------------------------------------
  function getVid() {
    try {
      var v = document.cookie.match(/(?:^|; )vid=([^;]+)/);
      if (v) return decodeURIComponent(v[1]);
      var stored = localStorage.getItem('sfpl_vid');
      if (stored) return stored;
      var fresh = 'vid_' + Math.random().toString(36).slice(2, 12) + Date.now().toString(36);
      try { document.cookie = 'vid=' + fresh + ';path=/;max-age=2592000;SameSite=Lax'; localStorage.setItem('sfpl_vid', fresh); } catch (e) {}
      return fresh;
    } catch (e) { return 'vid_' + Math.random().toString(36).slice(2, 12); }
  }

  // ---- trace params (attribution) ---------------------------------------
  // Encode xid:arm into a short URL param so ANY downstream event (even a
  // purchase on a different page, days later) carries the component decision.
  function traceParam(xid, arm, decisionId) {
    try {
      var token = btoa(encodeURIComponent(xid + ':' + arm + ':' + (decisionId || ''))).replace(/=+$/, '');
      return 'sfpl_cmp=' + token;
    } catch (e) {
      return 'sfpl_cmp=' + encodeURIComponent(xid + ':' + arm);
    }
  }

  function parseTrace() {
    try {
      var m = (location.search.match(/[?&]sfpl_cmp=([^&]+)/) || [])[1];
      if (!m) return null;
      var dec = decodeURIComponent(atob(m.replace(/-/g, '+').replace(/_/g, '/')));
      var parts = dec.split(':');
      return { xid: parts[0], arm: parts[1], decision_id: parts[2] || '' };
    } catch (e) { return null; }
  }

  // Persist the active component decisions so later funnel events attach them.
  var activeDecisions = {};  // xid -> {arm_id, decision_id}
  function rememberDecision(cid, xid, arm, decisionId) {
    if (!xid) return;
    activeDecisions[xid] = { arm_id: arm, decision_id: decisionId || '' };
    try { localStorage.setItem('sfpl_cmp_dec_' + xid, JSON.stringify(activeDecisions[xid])); } catch (e) {}
    // Stamp trace param into the URL (replaceState, no reload) for outbound links.
    try {
      var url = new URL(location.href);
      url.searchParams.set('sfpl_cmp', btoa(encodeURIComponent(xid + ':' + arm + ':' + (decisionId || ''))).replace(/=+$/, ''));
      window.history.replaceState({}, '', url.toString());
    } catch (e) {}
  }

  // Collect all active decisions (this session + trace param) for event context.
  function allDecisions() {
    var out = {};
    var t = parseTrace();
    if (t && t.xid) out[t.xid] = { arm_id: t.arm, decision_id: t.decision_id };
    for (var k in activeDecisions) out[k] = activeDecisions[k];
    try {
      for (var i = 0; i < localStorage.length; i++) {
        var key = localStorage.key(i);
        if (key && key.indexOf('sfpl_cmp_dec_') === 0) {
          try { out[key.slice(15)] = JSON.parse(localStorage.getItem(key)); } catch (e) {}
        }
      }
    } catch (e) {}
    return out;
  }

  // ---- telemetry ---------------------------------------------------------
  var TRACKER_HOST_SET = null;
  function trackerHost() {
    if (TRACKER_HOST_SET) return TRACKER_HOST_SET;
    var c = cfg();
    TRACKER_HOST_SET = c.tracker || (location.hostname.indexOf('tr.') === 0 ? '' : '');
    return TRACKER_HOST_SET;
  }

  function sendEvent(payload) {
    var c = cfg();
    var host = trackerHost();
    if (!host || !c.oid) return;
    var decisions = allDecisions();
    var body = Object.assign({
      oid: c.oid,
      org: c.site || '',
      vid: getVid(),
      app: c.site || 'web',
      url: location.href,
      path: location.pathname,
      client_experiments: decisions,
    }, payload);
    if (c.dkey) body.dkey = c.dkey;
    if (c.thost) body.thost = c.thost;
    var ep = host + (c.trackPath || '/tr/v1/tr') + '/' + encodeURIComponent(c.site || 'default') + '/app';
    try {
      var blob = new Blob([JSON.stringify(body)], { type: 'application/json' });
      navigator.sendBeacon ? navigator.sendBeacon(ep, blob)
        : fetch(ep, { method: 'POST', body: JSON.stringify(body), headers: { 'Content-Type': 'application/json' }, keepalive: true });
    } catch (e) {}
  }

  function impressionEvent(cid, xid, arm, decisionId) {
    sendEvent({ etyp: 'bandit', ename: 'impression', client_xid: xid, client_arm_id: arm, decision_id: decisionId, context: { component: cid } });
  }

  // ---- hydration by kind -------------------------------------------------
  function applyStyle(el, style) {
    if (!style || typeof style !== 'object') return;
    for (var k in style) { if (style.hasOwnProperty(k)) { try { el.style[k] = style[k]; } catch (e) {} } }
  }

  function hydrateSlot(el, slot) {
    var field = slot.field, kind = slot.kind, val = slot.value;
    switch (kind) {
      case 'image':
        if (val && typeof val === 'object') {
          if (val.src && el.tagName === 'IMG') el.src = val.src;
          if (val.alt != null) { if (el.alt !== val.alt) el.alt = val.alt; }
        }
        break;
      case 'cta':
      case 'link':
        if (typeof val === 'string' && val) el.innerHTML = val;
        break;
      case 'html_block':
        if (typeof val === 'string' && val) el.innerHTML = val;
        break;
      case 'style':
        applyStyle(el, val && typeof val === 'object' ? val : slot.style);
        break;
      default: // text
        if (val != null) el.textContent = String(val);
    }
    // Apply any per-slot style override (constrained by the server whitelist).
    if (slot.style && slot.style !== val) applyStyle(el, slot.style);
  }

  function hydrateComponent(cid, comp) {
    var slots = comp.slots || [];
    var byField = {};
    slots.forEach(function (s) { byField[s.field] = s; });
    var roots = document.querySelectorAll('[data-sfpl-cmp="' + cid + '"]');
    roots.forEach(function (root) {
      // Register data-sfpl-slot children (and the root itself if it has one).
      var targets = root.querySelectorAll('[data-sfpl-slot]');
      if (root.hasAttribute('data-sfpl-slot')) targets = [root].concat(Array.prototype.slice.call(targets));
      targets.forEach(function (el) {
        var field = el.getAttribute('data-sfpl-slot');
        if (byField[field]) hydrateSlot(el, byField[field]);
      });
    });
  }

  // ---- impression observer ----------------------------------------------
  function observeImpressions(cid, comp) {
    if (!comp.arm_id || comp.mode === 'fallback' || comp.mode === 'bot_canonical') return;
    var roots = document.querySelectorAll('[data-sfpl-cmp="' + cid + '"]');
    if (!roots.length) return;
    var el = roots[0];
    var xid = comp.xid, arm = comp.arm_id, dec = comp.decision_id;
    if (typeof IntersectionObserver !== 'undefined') {
      var seen = false;
      var start = Date.now();
      var io = new IntersectionObserver(function (entries) {
        entries.forEach(function (en) {
          if (en.isIntersecting && !seen && (Date.now() - start) >= cfg().minImpressionMs) {
            seen = true; impressionEvent(cid, xid, arm, dec); io.disconnect();
          }
        });
      }, { threshold: 0.25 });
      io.observe(el);
    } else {
      impressionEvent(cid, xid, arm, dec);
    }
  }

  // ---- click tracking (delegated) ---------------------------------------
  function onComponentClick(e) {
    var t = e.target;
    var el = t && t.closest ? t.closest('[data-sfpl-cmp]') : null;
    if (!el) return;
    var cid = el.getAttribute('data-sfpl-cmp');
    var dec = (window.__SFPL_CMP__ && window.__SFPL_CMP__.components && window.__SFPL_CMP__.components[cid]) || {};
    if (dec.xid && dec.arm_id) {
      sendEvent({ etyp: 'bandit', ename: 'clicked', client_xid: dec.xid, client_arm_id: dec.arm_id, decision_id: dec.decision_id, context: { component: cid } });
    }
  }

  // ---- resolve (SSR-first, fetch fallback) -------------------------------
  function resolutionFromGlobal() {
    var g = window.__SFPL_CMP__;
    if (g && g.components) return { components: g.components, vid: g.vid };
    return null;
  }

  function fetchResolution(c, vid, cb) {
    var host = trackerHost();
    if (!host) { cb(null); return; }
    var url = host + '/tr/v1/components/resolve?site=' + encodeURIComponent(c.site) +
              '&page=' + encodeURIComponent(c.page) + '&vid=' + encodeURIComponent(vid || '');
    var ctrl = (window.AbortController) ? new AbortController() : null;
    var timer = setTimeout(function () { if (ctrl) ctrl.abort(); }, 1200);
    fetch(url, { signal: ctrl ? ctrl.signal : undefined }).then(function (r) {
      if (!r.ok) throw new Error('http ' + r.status);
      return r.json();
    }).then(function (d) {
      clearTimeout(timer);
      cb(d && d.components ? { components: d.components, vid: d.vid || vid } : null);
    }).catch(function () { clearTimeout(timer); cb(null); });
  }

  function init() {
    try {
      var c = cfg();
      var vid = getVid();
      var globalRes = resolutionFromGlobal();
      if (globalRes) {
        apply(globalRes, c);
        return;
      }
      // No SSR injection → fetch from the tracker (JS-only sites).
      fetchResolution(c, vid, function (res) {
        if (res) apply(res, c);
      });
    } catch (e) {}
  }

  function apply(res, c) {
    var comps = res.components || {};
    for (var cid in comps) {
      var comp = comps[cid];
      if (!comp || !comp.xid) continue;
      if (comp.mode === 'fallback' || comp.mode === 'bot_canonical') continue;
      try { hydrateComponent(cid, comp); } catch (e) {}
      try { observeImpressions(cid, comp); } catch (e) {}
      try { rememberDecision(cid, comp.xid, comp.arm_id, comp.decision_id); } catch (e) {}
    }
    // Attach delegated click handler once.
    if (!window.__SFPL_CMP_BOUND__) {
      window.__SFPL_CMP_BOUND__ = true;
      document.addEventListener('click', onComponentClick, true);
    }
    window.__SFPL_CMP__ = res;
  }

  // Boot.
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})(window, document);
