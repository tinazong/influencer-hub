/*
 * Supabase adapter for the Influencer Hub.
 *
 * The hub was written against a Firestore-shaped API (claude.use('db')). This file
 * provides the same small surface on top of Supabase, so the UI code stays untouched:
 *
 *   db.collection('campaigns').onSnapshot(cb)
 *   db.collection('campaigns').doc(id).update({...})
 *   db.collection('campaigns/<id>/creators').onSnapshot(cb)
 *   db.doc('settings/access').set({...})
 *   user.id() / user.isOwner() / user.can() / user.profiles(ids)
 *
 * Updates go through the hub_update() SQL function so two people editing different
 * fields of the same document do not overwrite each other.
 *
 * Live updates: short polling, paused while the tab is hidden. Realtime websockets
 * replace this before staff onboarding — polling is deliberately the boring choice
 * for launch night.
 */
(function () {
  'use strict';

  var CFG = {
    url: 'https://dmbpbhdyoxfiayongnqt.supabase.co',
    key: 'sb_publishable_llWQOvJjXGt1l_G4DvlKwg_OISY6ZpZ',
  };

  var SESSION_KEY = 'hub.session.v1';
  var POLL_MS = 15000;

  var session = null;

  // ---------- low level ----------

  function enc(v) {
    return encodeURIComponent(String(v));
  }

  function readSession() {
    try {
      var raw = localStorage.getItem(SESSION_KEY);
      return raw ? JSON.parse(raw) : null;
    } catch (e) {
      return null;
    }
  }

  function writeSession(s) {
    session = s;
    try {
      if (s) localStorage.setItem(SESSION_KEY, JSON.stringify(s));
      else localStorage.removeItem(SESSION_KEY);
    } catch (e) {}
  }

  async function authPost(path, body) {
    var res = await fetch(CFG.url + '/auth/v1/' + path, {
      method: 'POST',
      headers: { apikey: CFG.key, 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    var json = {};
    try {
      json = await res.json();
    } catch (e) {}
    if (!res.ok) {
      throw new Error(json.error_description || json.msg || json.message || 'Sign-in failed');
    }
    return json;
  }

  function adoptAuth(json) {
    var s = {
      access_token: json.access_token,
      refresh_token: json.refresh_token,
      expires_at: Date.now() + (json.expires_in || 3600) * 1000 - 60000,
      user: json.user || (session && session.user) || null,
    };
    writeSession(s);
    return s;
  }

  async function ensureSession() {
    if (!session) session = readSession();
    if (!session) return null;
    if (session.expires_at && Date.now() < session.expires_at) return session;
    try {
      var refreshed = await authPost('token?grant_type=refresh_token', {
        refresh_token: session.refresh_token,
      });
      if (!refreshed.user && session.user) refreshed.user = session.user;
      return adoptAuth(refreshed);
    } catch (e) {
      writeSession(null);
      return null;
    }
  }

  async function rest(path, opts) {
    opts = opts || {};
    var s = await ensureSession();
    var headers = {
      apikey: CFG.key,
      Authorization: 'Bearer ' + ((s && s.access_token) || CFG.key),
      'Content-Type': 'application/json',
    };
    if (opts.prefer) headers.Prefer = opts.prefer;
    var res = await fetch(CFG.url + '/rest/v1/' + path, {
      method: opts.method || 'GET',
      headers: headers,
      body: opts.body === undefined ? undefined : JSON.stringify(opts.body),
    });
    if (!res.ok) {
      var text = await res.text().catch(function () {
        return '';
      });
      // A dead session must ask the user to sign in again, never render as "no data".
      if (res.status === 401 || res.status === 403) {
        writeSession(null);
        session = null;
        try {
          if (!document.getElementById('hubLogin')) {
            document.body.insertAdjacentHTML('afterbegin',
              '<div id="hubExpired" style="position:fixed;left:0;right:0;top:0;z-index:99999;background:#b3261e;color:#fff;padding:10px 16px;font:600 14px Inter,system-ui,sans-serif;text-align:center">Your session expired — <a href="" style="color:#fff;text-decoration:underline">sign in again</a></div>');
          }
        } catch (e) {}
      }
      throw new Error('Database error ' + res.status + ': ' + text.slice(0, 240));
    }
    var out = await res.text();
    return out ? JSON.parse(out) : null;
  }


  // ---------- realtime ----------
  // Live updates over a websocket instead of asking every 15 seconds. On any change
  // event we simply re-fetch that one collection, so the data shape the UI receives is
  // identical to the polling version and correctness does not depend on decoding WAL
  // payloads. A slow 60s poll stays as a safety net if the socket drops.

  var RT = (function () {
    var ws = null;
    var refSeq = 0;
    var beat = null;
    var reopen = null;
    var subs = [];
    var joined = {};

    function socketUrl() {
      var base = CFG.url.replace(/^https:/, 'wss:').replace(/^http:/, 'ws:');
      return base + '/realtime/v1/websocket?apikey=' + enc(CFG.key) + '&vsn=1.0.0';
    }

    function send(frame) {
      if (ws && ws.readyState === 1) ws.send(JSON.stringify(frame));
    }

    function joinAll() {
      subs.forEach(function (sub) {
        if (joined[sub.topic]) return;
        joined[sub.topic] = true;
        send({
          topic: sub.topic,
          event: 'phx_join',
          payload: {
            config: { postgres_changes: sub.changes },
            access_token: session ? session.access_token : null,
          },
          ref: String(++refSeq),
        });
      });
    }

    function onMessage(ev) {
      var msg;
      try { msg = JSON.parse(ev.data); } catch (e) { return; }
      if (msg.event !== 'postgres_changes') return;
      subs.forEach(function (sub) {
        if (sub.topic !== msg.topic) return;
        try { sub.fn(msg.payload); } catch (e) {}
      });
    }

    function shutdown() {
      if (beat) { clearInterval(beat); beat = null; }
      joined = {};
      if (ws) {
        try { ws.onclose = null; ws.close(); } catch (e) {}
        ws = null;
      }
    }

    function scheduleReconnect() {
      if (reopen || !subs.length) return;
      reopen = setTimeout(function () { reopen = null; open(); }, 4000);
    }

    async function open() {
      if (!subs.length) return;
      if (ws && (ws.readyState === 0 || ws.readyState === 1)) return;
      var s = await ensureSession();
      if (!s) return;
      try {
        ws = new WebSocket(socketUrl());
      } catch (e) {
        scheduleReconnect();
        return;
      }
      ws.onopen = function () {
        joinAll();
        beat = setInterval(function () {
          send({ topic: 'phoenix', event: 'heartbeat', payload: {}, ref: String(++refSeq) });
        }, 25000);
      };
      ws.onmessage = onMessage;
      ws.onerror = function () { try { ws.close(); } catch (e) {} };
      ws.onclose = function () {
        if (beat) { clearInterval(beat); beat = null; }
        joined = {};
        ws = null;
        scheduleReconnect();
      };
    }

    var idSeq = 0;

    function subscribe(table, filter, fn) {
      var topic = 'realtime:' + table + ':' + (filter || 'all') + ':' + (++idSeq);
      var changes = [{ event: '*', schema: 'public', table: table }];
      if (filter) {
        // Realtime accepts a single equality filter; the refetch applies the full
        // condition set, so a coarser filter costs nothing but an extra read.
        var one = String(filter).split('&')[0];
        var parts = one.split('=');
        if (parts[0] && parts[1] === 'eq' && parts[2]) {
          changes[0].filter = parts[0] + '=eq.' + decodeURIComponent(parts[2]);
        }
      }
      var sub = { topic: topic, changes: changes, fn: fn };
      subs.push(sub);
      open();
      return function () {
        subs = subs.filter(function (x) { return x !== sub; });
        if (joined[topic]) {
          delete joined[topic];
          send({ topic: topic, event: 'phx_leave', payload: {}, ref: String(++refSeq) });
        }
        if (!subs.length) shutdown();
      };
    }

    return {
      subscribe: subscribe,
      state: function () {
        return { socket: ws ? ws.readyState : null, subs: subs.length, joined: Object.keys(joined).length };
      },
    };
  })();

  // ---------- path mapping ----------

  var SUBCOLLECTIONS = {
    creators: 'campaign_creators',
    log: 'campaign_log',
    changes: 'campaign_changes',
  };

  var ORDER_COLUMNS = { at: 'at_ms' };

  function mapPath(path) {
    var seg = String(path).split('/');
    if (seg[0] === 'campaigns' && seg.length === 4 && SUBCOLLECTIONS[seg[2]]) {
      return {
        table: SUBCOLLECTIONS[seg[2]],
        campaignId: seg[1],
        filter: 'campaign_id=eq.' + enc(seg[1]),
        id: seg[3],
      };
    }
    if (seg[0] === 'campaigns' && seg.length === 3 && SUBCOLLECTIONS[seg[2]]) {
      return {
        table: SUBCOLLECTIONS[seg[2]],
        campaignId: seg[1],
        filter: 'campaign_id=eq.' + enc(seg[1]),
      };
    }
    if (seg.length === 2) return { table: seg[0], id: seg[1] };
    return { table: seg[0] };
  }

  function uuid() {
    if (crypto && crypto.randomUUID) return crypto.randomUUID();
    return 'id-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 10);
  }

  function wrapRow(row) {
    return {
      id: row.id,
      data: function () {
        return row.data || {};
      },
    };
  }

  // ---------- references ----------

  function Collection(path, opts) {
    this.path = path;
    this.opts = opts || {};
  }

  Collection.prototype.orderBy = function (field, dir) {
    return new Collection(this.path, {
      order: ORDER_COLUMNS[field] || field,
      dir: dir === 'desc' ? 'desc' : 'asc',
      limit: this.opts.limit,
    });
  };

  Collection.prototype.limit = function (n) {
    return new Collection(this.path, {
      order: this.opts.order,
      dir: this.opts.dir,
      limit: n,
    });
  };

  Collection.prototype.doc = function (id) {
    return new Document(this.path + '/' + id);
  };


  Collection.prototype.add = async function (obj) {
    var m = mapPath(this.path);
    var id = obj && obj.id ? String(obj.id) : uuid();
    var row = { id: id, data: obj || {} };
    if (m.campaignId) row.campaign_id = m.campaignId;
    var res = await rest(m.table, { method: 'POST', body: [row], prefer: 'return=representation' });
    return { id: (res && res[0] && res[0].id) || id };
  };

  Collection.prototype.rows = async function () {
    var m = mapPath(this.path);
    var q = ['select=*'];
    if (m.filter) q.push(m.filter);
    if (this.opts.order) q.push('order=' + enc(this.opts.order) + '.' + (this.opts.dir || 'asc'));
    if (this.opts.limit) q.push('limit=' + this.opts.limit);
    return (await rest(m.table + '?' + q.join('&'))) || [];
  };

  Collection.prototype.onSnapshot = function (cb, onErr) {
    var self = this;
    var stopped = false;
    var timer = null;
    var last = '';

    async function tick() {
      if (stopped) return;
      if (typeof document !== 'undefined' && document.hidden) return; // no egress while hidden
      try {
        var rows = await self.rows();
        if (stopped) return;
        var sig = JSON.stringify(rows);
        if (sig !== last) {
          last = sig;
          cb({ docs: rows.map(wrapRow), metadata: { fromCache: false } });
        }
      } catch (e) {
        if (!stopped && onErr) onErr(e);
      }
    }

    async function add(obj) {
      var m = mapPath(self.path);
      var row = { id: obj.id && !m.campaignId ? obj.id : uuid(), data: obj };
      if (m.campaignId) row.campaign_id = m.campaignId;
      var res = await rest(m.table, {
        method: 'POST',
        body: [row],
        prefer: 'return=representation',
      });
      if (onErr) tick();
      return { id: (res && res[0] && res[0].id) || row.id };
    }

    var m = mapPath(this.path);
    var unsub = RT.subscribe(m.table, m.filter, function () { tick(); });

    tick();
    timer = setInterval(tick, 60000); // safety net only; realtime does the work
    if (typeof document !== 'undefined') {
      document.addEventListener('visibilitychange', function () {
        if (!document.hidden) tick();
      });
    }

    var snap = function () {
      stopped = true;
      if (timer) clearInterval(timer);
      unsub();
    };
    snap.add = add;
    snap.stop = snap;
    return snap;
  };

  function Document(path) {
    this.path = path;
  }

  Document.prototype.get = async function () {
    var m = mapPath(this.path);
    if (!m.id) throw new Error('Not a document path: ' + this.path);
    var q = ['select=*', 'id=eq.' + enc(m.id)];
    if (m.filter) q.push(m.filter);
    q.push('limit=1');
    var rows = await rest(m.table + '?' + q.join('&'));
    var row = rows && rows[0];
    return {
      id: m.id,
      exists: !!row,
      data: function () {
        return row ? row.data : undefined;
      },
    };
  };

  Document.prototype.onSnapshot = function (cb, onErr) {
    var self = this;
    var stopped = false;
    var timer = null;
    var last = '';

    async function tick() {
      if (stopped) return;
      if (typeof document !== 'undefined' && document.hidden) return;
      try {
        var snap = await self.get();
        if (stopped) return;
        var sig = JSON.stringify(snap.data());
        if (sig !== last) {
          last = sig;
          cb(snap);
        }
      } catch (e) {
        if (!stopped && onErr) onErr(e);
      }
    }

    var m = mapPath(this.path);
    var filter = m.filter ? m.filter + '&id=eq.' + m.id : 'id=eq.' + m.id;
    var unsub = RT.subscribe(m.table, filter, function () { tick(); });

    tick();
    timer = setInterval(tick, 60000);
    return function () {
      stopped = true;
      if (timer) clearInterval(timer);
      unsub();
    };
  };

  Document.prototype.set = async function (obj) {
    var m = mapPath(this.path);
    if (!m.id) throw new Error('Not a document path: ' + this.path);
    var current = await this.get();
    if (current.exists) return this.update(obj);
    var row = { id: m.id, data: obj };
    if (m.campaignId) row.campaign_id = m.campaignId;
    await rest(m.table, { method: 'POST', body: [row], prefer: 'return=minimal' });
    return true;
  };

  Document.prototype.update = async function (patch) {
    var m = mapPath(this.path);
    if (!m.id) throw new Error('Not a document path: ' + this.path);
    await rest('rpc/hub_update', {
      method: 'POST',
      body: {
        p_table: m.table,
        p_id: m.id,
        p_patch: patch,
        p_campaign: m.campaignId || null,
      },
    });
    return true;
  };

  // ---------- identity ----------

  var user = {
    id: function () {
      return session && session.user ? session.user.id : null;
    },
    email: function () {
      return session && session.user ? session.user.email : null;
    },
    isOwner: async function () {
      var s = await ensureSession();
      if (!s || !s.user) return false;
      var rows = await rest('staff?select=role&user_id=eq.' + enc(s.user.id) + '&limit=1');
      return !!(rows && rows[0] && rows[0].role === 'owner');
    },
    can: async function (perm) {
      var s = await ensureSession();
      if (!s || !s.user) return false;
      var rows = await rest('people?select=data&id=eq.' + enc(s.user.id) + '&limit=1');
      var me = (rows && rows[0] && rows[0].data) || {};
      if (me.viewer === true) return false;   // read-only partner: sees everything, changes nothing
      return true;
    },
    profiles: async function (ids) {
      var clean = (ids || []).filter(Boolean);
      if (!clean.length) return {};
      var list = clean.map(enc).join(',');
      var rows = await rest('people?select=*&id=in.(' + list + ')');
      var out = {};
      (rows || []).forEach(function (r) {
        out[r.id] = { name: (r.data && r.data.name) || '', email: (r.data && r.data.email) || '' };
      });
      return out;
    },
  };

  // ---------- sign-in UI ----------

  function overlay() {
    var wrap = document.createElement('div');
    wrap.id = 'hubLogin';
    wrap.style.cssText =
      'position:fixed;inset:0;z-index:99998;background:#f4f1ea;display:flex;align-items:center;justify-content:center;padding:24px;font:15px/1.5 Inter,system-ui,sans-serif;color:#111';
    wrap.innerHTML =
      '<form style="width:100%;max-width:380px;background:#fff;border:1.5px solid #111;border-radius:14px;padding:26px;box-shadow:6px 6px 0 #111">' +
      '<h1 style="margin:0 0 4px;font:800 22px/1.2 Archivo,system-ui,sans-serif">Influencer Hub</h1>' +
      '<p style="margin:0 0 18px;color:#666">Sign in to continue.</p>' +
      '<label style="display:block;font:600 12px/1.4 Inter,sans-serif;text-transform:uppercase;letter-spacing:.04em;margin:0 0 4px">Email</label>' +
      '<input name="email" type="email" required autocomplete="username" style="width:100%;box-sizing:border-box;padding:11px 12px;border:1.5px solid #111;border-radius:9px;font:15px Inter,sans-serif;margin:0 0 14px">' +
      '<label style="display:block;font:600 12px/1.4 Inter,sans-serif;text-transform:uppercase;letter-spacing:.04em;margin:0 0 4px">Password</label>' +
      '<input name="password" type="password" required autocomplete="current-password" style="width:100%;box-sizing:border-box;padding:11px 12px;border:1.5px solid #111;border-radius:9px;font:15px Inter,sans-serif;margin:0 0 6px">' +
      '<p data-err style="margin:6px 0 12px;color:#b3261e;font-size:13px;min-height:18px"></p>' +
      '<button type="submit" style="width:100%;padding:12px;border:0;border-radius:9px;background:#111;color:#fff;font:700 15px Inter,sans-serif;cursor:pointer">Sign in</button>' +
      '<p style="margin:14px 0 0;color:#888;font-size:12px">No account yet? Ask Tina to add you.</p>' +
      '</form>';
    return wrap;
  }

  async function signIn(email, password) {
    var json = await authPost('token?grant_type=password', { email: email, password: password });
    if (!json.user && json.access_token) {
      var payload = json.access_token.split('.')[1];
      json.user = JSON.parse(atob(payload.replace(/-/g, '+').replace(/_/g, '/')));
      json.user.id = json.user.sub;
    }
    adoptAuth(json);
    return session;
  }

  async function ensureSignedIn() {
    var s = await ensureSession();
    if (s) return s;

    await new Promise(function (resolve) {
      var el = overlay();
      document.body.appendChild(el);
      var form = el.querySelector('form');
      var err = el.querySelector('[data-err]');
      var btn = el.querySelector('button');
      form.addEventListener('submit', async function (ev) {
        ev.preventDefault();
        err.textContent = '';
        btn.disabled = true;
        btn.textContent = 'Signing in…';
        try {
          await signIn(form.email.value.trim(), form.password.value);
          el.remove();
          resolve();
        } catch (e) {
          err.textContent = e.message || 'Could not sign in.';
          btn.disabled = false;
          btn.textContent = 'Sign in';
        }
      });
      form.email.focus();
    });
    return session;
  }

  // Register the person on first sign-in so the team list is not empty.
  async function ensurePerson() {
    var s = await ensureSession();
    if (!s || !s.user) return;
    var rows = await rest('people?select=id&id=eq.' + enc(s.user.id) + '&limit=1');
    if (rows && rows.length) return;
    await rest('people', {
      method: 'POST',
      body: [
        {
          id: s.user.id,
          data: { name: s.user.email, email: s.user.email, seen: Date.now() },
        },
      ],
      prefer: 'return=minimal',
    });
  }




  // ---------- model ----------
  // Sample from DeepSeek through the server function. The key stays server-side;
  // the browser only ever sees the JSON answer.

  async function sampleJson(prompt) {
    var s = await ensureSession();
    if (!s) throw new Error('not signed in');
    var res = await fetch(CFG.url + '/functions/v1/ai', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer ' + s.access_token,
        apikey: CFG.key,
      },
      body: JSON.stringify({ prompt: String(prompt || '') }),
    });
    var body = null;
    try { body = await res.json(); } catch (e) {}
    if (!res.ok || !body || !body.ok) {
      throw new Error((body && body.error) || ('ai ' + res.status));
    }
    return body.json;
  }

  var sample = { json: sampleJson };

  // ---------- alerts ----------
  // The hub's existing "ping" call sites now reach a person instead of Claude.

  async function notify(text) {
    var s = await ensureSession();
    if (!s) throw new Error('not signed in');
    // Email is sent by the database, not by an edge function: Cloudflare blocks the
    // edge runtime's requests to the email provider.
    var res = await fetch(CFG.url + '/rest/v1/rpc/alert_now', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer ' + s.access_token,
        apikey: CFG.key,
      },
      body: JSON.stringify({
        p_subject: 'Influencer Hub',
        p_body: String(text || '').slice(0, 900),
      }),
    });
    if (!res.ok) {
      var detail = '';
      try { detail = await res.text(); } catch (e) {}
      throw new Error('alert ' + res.status + ': ' + detail.slice(0, 120));
    }
    return 'emailed to Tina';
  }

  var comments = {
    anchorFor: async function () { return null; },
    canSendToClaude: async function () { return 'available'; },
    sendToClaude: async function (o) { return notify(o && o.text); },
    create: async function (o) { return notify(o && o.text); },
  };

  // ---------- backup ----------
  // Free Supabase has no automatic backups, so the hub carries its own: one click,
  // every table, a file you keep. Cheap insurance against the only copy going missing.

  function mountBackupButton() {
    if (document.getElementById('hubBackup')) return;
    var b = document.createElement('button');
    b.id = 'hubBackup';
    b.type = 'button';
    b.textContent = 'Download backup';
    b.title = 'Save a copy of every campaign, creator and log line';
    b.style.cssText =
      'position:fixed;right:14px;bottom:14px;z-index:9000;padding:9px 13px;' +
      'border:1.5px solid #111;border-radius:9px;background:#fff;color:#111;' +
      'font:600 12px Inter,system-ui,sans-serif;cursor:pointer;box-shadow:3px 3px 0 #111';
    b.onclick = async function () {
      var label = b.textContent;
      b.disabled = true;
      b.style.opacity = '0.6';
      b.textContent = 'Packing…';
      try {
        var tables = ['clients', 'people', 'campaigns', 'campaign_creators',
                      'campaign_log', 'campaign_changes', 'settings'];
        var out = { exportedAt: new Date().toISOString(), project: CFG.url, tables: {} };
        for (var i = 0; i < tables.length; i++) {
          out.tables[tables[i]] = await rest(tables[i] + '?select=*');
        }
        var blob = new Blob([JSON.stringify(out, null, 1)], { type: 'application/json' });
        var a = document.createElement('a');
        a.href = URL.createObjectURL(blob);
        a.download = 'hub-backup-' + new Date().toISOString().slice(0, 10) + '.json';
        document.body.appendChild(a);
        a.click();
        a.remove();
        b.textContent = 'Saved';
        setTimeout(function () { b.textContent = label; b.disabled = false; b.style.opacity = ''; }, 2500);
      } catch (e) {
        b.textContent = 'Backup failed';
        setTimeout(function () { b.textContent = label; b.disabled = false; b.style.opacity = ''; }, 3500);
        throw e;
      }
    };
    document.body.appendChild(b);
  }

  // ---------- public ----------

  window.Hub = {
    ready: async function () {
      if (!CFG.url || CFG.url.indexOf('__') === 0) {
        throw new Error('Supabase is not configured yet.');
      }
      await ensureSignedIn();
      try {
        await rest('rpc/hub_bootstrap', { method: 'POST', body: {} });
      } catch (e) {
        // Not fatal: the owner row may already exist, or the project may not have
        // the bootstrap function yet.
      }
      await ensurePerson();
      mountBackupButton();
      return {
        db: {
          collection: function (p) {
            return new Collection(p);
          },
          doc: function (p) {
            return new Document(p);
          },
        },
        user: user,
        sample: sample,
        cm: comments, // alerts now go by email, via the database
      };
    },
    signOut: function () {
      writeSession(null);
      location.reload();
    },
    // Introspection, for diagnosing whether live updates are actually connected.
    realtime: function () {
      return RT.state();
    },
    pollMs: POLL_MS,
  };
})();
