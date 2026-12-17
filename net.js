// Связь: два независимых бесплатных MQTT-серверов одновременно, содержимое зашифровано ключом из ссылки.
const Net = (() => {
  const te = new TextEncoder(), td = new TextDecoder();
  const b64 = u => { let s = ''; for (const b of u) s += String.fromCharCode(b); return btoa(s); };
  const un = s => Uint8Array.from(atob(s), c => c.charCodeAt(0));
  const sha = async s => new Uint8Array(await crypto.subtle.digest('SHA-256', te.encode(s)));
  const key = async s => crypto.subtle.importKey('raw', await sha(s), 'AES-GCM', false, ['encrypt', 'decrypt']);
  const hex = async s => [...await sha(s)].map(b => b.toString(16).padStart(2, '0')).join('');
  const dec = async (k, s) => { const u = un(s); return JSON.parse(td.decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: u.slice(0, 12) }, k, u.slice(12)))); };
  const enc = async (k, o) => { const iv = crypto.getRandomValues(new Uint8Array(12)), c = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, k, te.encode(JSON.stringify(o)))), u = new Uint8Array(12 + c.length); u.set(iv); u.set(c, 12); return b64(u); };
  const BROKERS = { emqx: 'wss://broker.emqx.io:8084/mqtt', hivemq: 'wss://broker.hivemq.com:8884/mqtt' };
  async function bus(secrets, onMsg, onStatus) {
    const ch = []; for (const s of secrets) ch.push({ s, k: await key(s), t: 'nyq' + (await hex('topic:' + s)).slice(0, 28) });
    const by = Object.fromEntries(ch.map(c => [c.t, c])), seen = new Set(), st = {}, me = Math.random().toString(36).slice(2, 10), echo = {};
    const status = (n, v) => { if (st[n] !== v) { st[n] = v; onStatus({ ...st }); } };
    async function got(topic, payload, live) {
      const c = by[topic]; if (!c || !payload || seen.has(payload)) return; seen.add(payload);
      try { onMsg(c.s, await dec(c.k, payload), Date.now(), live); } catch (e) { console.warn('skip', e); }
    }
    const cs = Object.entries(BROKERS).map(([n, u]) => {
      status(n, false);
      const c = mqtt.connect(u, { connectTimeout: 8000, reconnectPeriod: 3000, keepalive: 100 }), pt = ch[0].t + '/ping/' + me;
      // канал считается рабочим, только если наше собственное сообщение вернулось обратно
      const ping = () => { if (c.connected) c.publish(pt, 'p'); if (Date.now() - (echo[n] || 0) > 35000) status(n, false); };
      const wake = () => { if (document.hidden) return; if (!c.connected) { c.reconnect(); return; } const t = Date.now(); ping(); setTimeout(() => { if (!document.hidden && (echo[n] || 0) < t) c.reconnect(); }, 5000); };
      document.addEventListener('visibilitychange', wake); addEventListener('online', wake); setInterval(() => { if (c.connected && !document.hidden && Date.now() - (echo[n] || 0) > 40000) wake(); }, 15000);
      c.on('connect', () => c.subscribe([...ch.map(x => x.t + '/m/#'), pt], { qos: 1 }, e => { if (!e) ping(); }));
      c.on('close', () => status(n, false)); c.on('error', () => {}); setInterval(ping, 12000);
      c.on('message', (t, m, pk) => { if (t === pt) { echo[n] = Date.now(); status(n, true); } else got(t.split('/')[0], m.toString(), !pk.retain); }); return c;
    });
    return {
      // sub — имя ячейки: последнее сообщение в ней хранится на сервере для тех, кто подключится позже
      async pub(secret, obj, { sub = 'x', retain = true } = {}) {
        const c = ch.find(x => x.s === secret), body = await enc(c.k, obj); seen.add(body);
        cs.forEach(m => m.connected && m.publish(c.t + '/m/' + sub, body, { qos: 1, retain }));
      }
    };
  }
  const open = async (k, buf) => crypto.subtle.decrypt({ name: 'AES-GCM', iv: buf.slice(0, 12) }, k, buf.slice(12));
  // когда команде открылся каждый вопрос: по расписанию или сразу после первой отправки предыдущего
  const opens = (s, first, n) => Array.from({ length: n }, (_, i) => Math.min(s.t0 + s.lead + i * s.step, i && first[i - 1] ? first[i - 1] : Infinity, s.all || Infinity));
  return { bus, key, dec, hex, open, opens };
})();
