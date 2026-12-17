// Связь: три независимых бесплатных канала одновременно, содержимое зашифровано ключом из ссылки.
const Net = (() => {
  const te = new TextEncoder(), td = new TextDecoder();
  const b64 = u => { let s = ''; for (const b of u) s += String.fromCharCode(b); return btoa(s); };
  const un = s => Uint8Array.from(atob(s), c => c.charCodeAt(0));
  const sha = async s => new Uint8Array(await crypto.subtle.digest('SHA-256', te.encode(s)));
  const key = async s => crypto.subtle.importKey('raw', await sha(s), 'AES-GCM', false, ['encrypt', 'decrypt']);
  const hex = async s => [...await sha(s)].map(b => b.toString(16).padStart(2, '0')).join('');
  const dec = async (k, s) => { const u = un(s); return JSON.parse(td.decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: u.slice(0, 12) }, k, u.slice(12)))); };
  const enc = async (k, o) => { const iv = crypto.getRandomValues(new Uint8Array(12)), c = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, k, te.encode(JSON.stringify(o)))), u = new Uint8Array(12 + c.length); u.set(iv); u.set(c, 12); return b64(u); };
  const BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  async function bus(secrets, onMsg, onStatus) {
    const ch = []; for (const s of secrets) ch.push({ s, k: await key(s), t: 'nyq' + (await hex('topic:' + s)).slice(0, 28) });
    const by = Object.fromEntries(ch.map(c => [c.t, c])), seen = new Set(), st = { ntfy: false, emqx: false, hivemq: false };
    const status = (n, v) => { if (st[n] !== v) { st[n] = v; onStatus({ ...st }); } };
    async function got(topic, payload, at) {
      const c = by[topic]; if (!c || !payload || seen.has(payload)) return; seen.add(payload);
      try { onMsg(c.s, await dec(c.k, payload), at); } catch (e) { console.warn('skip', e); }
    }
    let es, last = 0;
    function sse() {
      es && es.close(); es = new EventSource('https://ntfy.sh/' + ch.map(c => c.t).join(',') + '/sse?since=' + (last || '12h'));
      es.onopen = () => status('ntfy', true);
      es.onmessage = e => { const m = JSON.parse(e.data); if (m.event === 'message') { last = m.time - 5; got(m.topic, m.message, m.time * 1000); } };
      es.onerror = () => { status('ntfy', false); if (es.readyState === 2) setTimeout(sse, 5000); };
    }
    sse();
    const cs = BROKERS.map((u, i) => {
      const n = i ? 'hivemq' : 'emqx', c = mqtt.connect(u, { connectTimeout: 8000, reconnectPeriod: 3000, keepalive: 30 });
      c.on('connect', () => { status(n, true); c.subscribe(ch.map(x => x.t + '/#'), { qos: 1 }); });
      c.on('close', () => status(n, false)); c.on('error', () => {});
      c.on('message', (t, m) => got(t.split('/')[0], m.toString(), Date.now())); return c;
    });
    return {
      // sub — имя ячейки: последнее сообщение в ней хранится на брокере для тех, кто подключится позже
      async pub(secret, obj, { sub = 'x', retain = true, ntfy = true } = {}) {
        const c = ch.find(x => x.s === secret), body = await enc(c.k, obj); seen.add(body);
        cs.forEach(m => m.connected && m.publish(c.t + '/' + sub, body, { qos: 1, retain }));
        if (ntfy) fetch('https://ntfy.sh/' + c.t, { method: 'POST', body }).catch(() => {});
      }
    };
  }
  return { bus, key, dec, hex };
})();
