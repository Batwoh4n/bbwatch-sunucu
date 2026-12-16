// BBwatch sunucusu: odaları ve profilleri tutar, video olaylarını ve sohbeti odadakilere iletir.
//
// Senkron mantığı: Odada en son oynat/durdur/sar yapan kişi "lider"dir. Herkesin eklentisi 5 saniyede
// bir video konumunu bildirir ("tick"); sunucu sadece liderin bildirimini diğerlerine iletir. Böylece
// saatlerce izlerken biri takılıp geride kalsa bile kendiliğinden lidere yetişir.
//
// Sohbet kaydı: Mesajlar ve "kim ne yaptı" satırları (oynattı, durdurdu, ileri/geri sardı, katıldı,
// ayrıldı, ismini değiştirdi…) odanın kaydında tutulur; sonradan gelen de hepsini görür.
//
// Anlık bildirimler (kayda girmez): "Ali yazıyor…", "Veli eşitleniyor…" ve ekranda uçan emojiler.
// Mesajlar başka bir mesaja yanıt olabilir; herkes kendi mesajını silebilir (yerinde "silindi" kalır).
// "Herkesi bekle": birinin videosu 3 sn'den uzun takılırsa (wait) herkes durur, yüklenince (resume) devam.
//
// Sesli / görüntülü görüşme: ses ve görüntü kişiler arasında doğrudan (WebRTC, eşler arası) gider; sunucu
// sadece kimin görüşmede olduğunu tutar ve bağlantı kurmak için gereken kısa mesajları ("signal") iletir.
// Doğrudan bağlantıya izin vermeyen ağlar için bir TURN sunucusu ayarlanabilir (TURN_URLS, TURN_USERNAME,
// TURN_CREDENTIAL ortam değişkenleri); sunucu bunu odadaki herkese verir.
//
// Davet linki: /katil/ODA sayfası. Eklentisi kurulu biri tıklayınca odaya katılır ve odayı kuranın açık
// olduğu video sayfasına gelir (her üye hangi sayfada olduğunu bildirir: "page").
// Silinen mesaj 2 dakika içinde geri alınabilir (metni o süre boyunca sadece bellekte tutulur).
const http = require('http');
const { WebSocketServer } = require('ws');
const VERSION = require('./package.json').version;

const PORT = process.env.PORT || 8080;
const MAX_ROOM_SIZE = 20;
const MAX_CALL_SIZE = 8;   // herkes herkese doğrudan bağlanır; daha kalabalıkta ev internetleri zorlanır
const HISTORY_SIZE = 1000;
const UNDO_MS = Number(process.env.BBWATCH_UNDO_MS) || 120000; // silinen mesaj bu süre içinde geri alınabilir

// TURN (isteğe bağlı): TURN_URLS="turn:a.example.com:3478,turns:a.example.com:443"
const ICE = (() => {
  const urls = String(process.env.TURN_URLS || '').split(/[\s,]+/).filter((u) => /^turns?:/i.test(u));
  if (!urls.length) return [];
  const out = { urls };
  if (process.env.TURN_USERNAME) out.username = process.env.TURN_USERNAME;
  if (process.env.TURN_CREDENTIAL) out.credential = process.env.TURN_CREDENTIAL;
  return [out];
})();
// wait: birinin videosu 3 sn'den uzun takıldı, herkes onu bekliyor (durur)
// resume: takılan kişinin videosu yüklendi, herkes birlikte devam eder
const ACTIONS = new Set(['play', 'pause', 'seek', 'sync', 'tick', 'wait', 'resume']);
const LOGGED_ACTIONS = new Set(['play', 'pause', 'seek', 'sync', 'wait', 'resume']);
const VIDEO_STATES = new Set(['syncing', 'buffering', 'synced', 'ok', 'ad']);
const DEFAULT_COLOR = '#ff4d6d';
// Tek bir emoji (ten rengi, birleşik emoji 👨‍👩‍👧 ve ❤️ gibi varyantlar dahil)
const ONE_EMOJI = /^\p{Extended_Pictographic}(?:️|\p{Emoji_Modifier})?(?:‍\p{Extended_Pictographic}(?:️|\p{Emoji_Modifier})?)*$/u;

// oda kodu -> { clients: Set<ws>, leader: id|null, history: [], owners: Map<mesaj id, sahibin kalıcı kimliği> }
const rooms = new Map();
let nextId = 1;
let nextMsgId = 1;
// Mesaj numaraları sunucu yeniden başlasa da çakışmasın diye açılış anı eklenir.
const BOOT = Date.now().toString(36);

const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);

// Davet sayfası: eklentisi kurulu olanı odaya katar (eklenti sayfadaki bilgiyi okur), kurulu olmayana ne
// yapacağını anlatır. Sayfada hiç betik yoktur.
function invitePage(code) {
  const room = rooms.get(code);
  const info = { v: 1, room: code, open: !!room, count: room ? room.clients.size : 0, url: '', title: '', host: null };
  if (room) {
    const clients = [...room.clients];
    const owner = clients.find((c) => c.cid && c.cid === room.creatorCid) || clients[0];
    const withPage = [owner, ...clients].find((c) => c && c.page);
    if (owner) info.host = { name: owner.name, avatar: owner.avatar, color: owner.color };
    if (withPage) { info.url = withPage.page.url; info.title = withPage.page.title; }
  }
  let site = '';
  try { site = info.url ? new URL(info.url).hostname.replace(/^www\./, '') : ''; } catch (e) {}
  const json = JSON.stringify(info).replace(/</g, '\\u003c');
  const who = info.host ? `<span class="av" style="background:${esc(info.host.color)}">${esc(info.host.avatar)}</span> <b>${esc(info.host.name)}</b> seni izlemeye çağırıyor` : 'BBwatch odasına davet';
  const body = info.open ? `
    <h1>${who}</h1>
    <p class="room">Oda <b>${esc(code)}</b> · ${info.count} kişi</p>
    ${info.url ? `<p class="film">🎬 ${esc(info.title || site)}<br><small>${esc(site)}</small></p>` : '<p class="film">Odayı kuran şu an bir video sayfasında değil.</p>'}
    <p class="wait">BBwatch eklentin kuruluysa birkaç saniye içinde odaya katılıyorsun…</p>
    <div class="box">
      <b>Eklenti kurulu değil mi?</b>
      <ol><li>Odayı kuran arkadaşından <b>BBwatch-eklenti.zip</b>'i iste ve kur (README'de adım adım).</li>
      <li>Bu linke tekrar tıkla.</li></ol>
      ${info.url ? `<a class="btn" href="${esc(info.url)}" rel="noreferrer">Videonun sayfasını aç</a>` : ''}
    </div>` : `
    <h1>Bu oda şu an kapalı</h1>
    <p>Odada kimse kalmamış olabilir. Odayı kuran arkadaşından yeni bir davet linki iste.</p>`;
  return `<!DOCTYPE html><html lang="tr" data-bbwatch="invite"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><meta name="robots" content="noindex">
<title>BBwatch daveti · ${esc(code)}</title>
<style>body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#121218;color:#eee;font:16px system-ui,'Segoe UI',sans-serif}
main{max-width:460px;padding:28px;text-align:center}.logo{font-weight:800;font-size:22px;margin-bottom:18px}.logo span{color:#ff4d6d}
h1{font-size:21px;line-height:1.5}.av{display:inline-flex;width:38px;height:38px;border-radius:50%;align-items:center;justify-content:center;font-size:22px;vertical-align:middle}
.room{color:#9aa}.film{background:#1f1f29;border-radius:10px;padding:12px}.film small{color:#9aa}.wait{color:#06d6a0}
.box{margin-top:22px;border-top:1px solid #2a2a36;padding-top:14px;text-align:left;font-size:14px;color:#bbb}
.btn{display:inline-block;margin-top:6px;padding:10px 14px;border-radius:8px;background:#2a2a36;color:#fff;text-decoration:none}</style></head>
<body><main><div class="logo">BB<span>watch</span></div>${body}</main>
<script type="application/json" id="bbwatch-invite">${json}</script></body></html>`;
}

const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  const m = /^\/(?:katil|j)\/([A-Za-z0-9]{3,12})\/?$/.exec(path);
  if (m && (req.method === 'GET' || req.method === 'HEAD')) {
    res.writeHead(200, {
      'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer',
      'X-Content-Type-Options': 'nosniff',
      'Content-Security-Policy': "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
    });
    res.end(req.method === 'HEAD' ? '' : invitePage(m[1].toUpperCase()));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(`BBwatch sunucusu calisiyor · surum ${VERSION}`);
});
// Görüşme kurulurken giden bağlantı tarifleri (SDP) birkaç KB olabilir.
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

// ---------------------------------------------------------------- yardımcılar
function send(ws, msg) {
  if (ws.readyState === 1) ws.send(JSON.stringify(msg));
}

function broadcast(room, msg, except) {
  const data = JSON.stringify(msg);
  for (const c of room.clients) if (c !== except && c.readyState === 1) c.send(data);
}

function profileOf(ws) {
  return { id: ws.id, name: ws.name, avatar: ws.avatar, color: ws.color };
}

function sendMembers(room) {
  broadcast(room, { type: 'members', members: [...room.clients].map(profileOf), leader: room.leader });
}

// Görüşmedekiler: [{ id, muted, cam }]
const callState = (room) => ({ type: 'call', members: [...room.call].map(([id, s]) => ({ id, muted: s.muted, cam: s.cam })) });
const sendCall = (room) => broadcast(room, callState(room));

// Görüşmeden çıkar (kendisi ayrıldı ya da bağlantısı koptu). log: sohbete yazılsın mı
function leaveCall(room, ws, log) {
  if (!room.call.delete(ws.id)) return;
  if (log) systemLine(room, profileOf(ws), 'görüşmeden ayrıldı 📴');
  sendCall(room);
}

// Odanın kaydına bir satır ekler ve herkese (yapan dahil) gönderir.
function addLine(room, entry, owner) {
  const line = { id: `${BOOT}-${nextMsgId++}`, at: Date.now(), ...entry };
  room.history.push(line);
  if (owner) room.owners.set(line.id, owner);
  if (room.history.length > HISTORY_SIZE) room.owners.delete(room.history.shift().id);
  if (!owner) {
    broadcast(room, line);
  } else {
    // Sahibine "mine" işaretiyle gider (panel "🗑 Sil" düğmesini sadece kendi mesajlarında gösterir).
    const data = JSON.stringify(line);
    const mineData = JSON.stringify({ ...line, mine: true });
    for (const c of room.clients) if (c.readyState === 1) c.send(ownerKey(c) === owner ? mineData : data);
  }
  return line;
}

// Mesajın sahibini sayfa yenilense ya da internet kopup gelse de tanımak için kalıcı kimlik.
const ownerKey = (ws) => (ws.cid ? `c:${ws.cid}` : `w:${ws.id}`);

function findChat(room, id) {
  return typeof id === 'string' ? room.history.find((h) => h.type === 'chat' && h.id === id) : undefined;
}

// Yanıtlanan mesajın kısa bir kopyası (mesajın içinde saklanır, sonradan gelen de görür).
function replySnapshot(target) {
  if (!target) return undefined;
  if (target.deleted) return { id: target.id, from: target.from, deleted: true };
  return { id: target.id, from: target.from, text: target.text.length > 120 ? target.text.slice(0, 120) + '…' : target.text };
}

function systemLine(room, from, text) {
  return addLine(room, { type: 'system', from, text });
}

function cleanText(v, max) {
  return String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, max);
}

function cleanAvatar(v) {
  const chars = [...cleanText(v, 40)];
  const a = chars.slice(0, 8).join('');
  return a && !/[<>&"'`]/.test(a) ? a : '🙂';
}

function cleanColor(v) {
  return /^#[0-9a-f]{6}$/i.test(String(v)) ? String(v).toLowerCase() : DEFAULT_COLOR;
}

function uniqueName(room, wanted, self) {
  const taken = new Set([...room.clients].filter((c) => c !== self).map((c) => c.name));
  if (!taken.has(wanted)) return wanted;
  let i = 2;
  while (taken.has(`${wanted} ${i}`)) i++;
  return `${wanted} ${i}`;
}

// "a", "a ve b", "a, b ve c"
function joinTr(parts) {
  return parts.length < 2 ? parts.join('') : parts.slice(0, -1).join(', ') + ' ve ' + parts[parts.length - 1];
}

// Basit hız sınırı: her türde belirli sürede en fazla N mesaj.
function allow(ws, kind, max, perMs) {
  const now = Date.now();
  const list = (ws.rate[kind] = (ws.rate[kind] || []).filter((t) => now - t < perMs));
  if (list.length >= max) return false;
  list.push(now);
  return true;
}

// how: 'left' (kendisi ayrıldı) | 'dropped' (bağlantısı koptu)
function leave(ws, how) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  room.clients.delete(ws);
  if (room.clients.size === 0) {
    rooms.delete(ws.roomCode);
    return;
  }
  if (room.leader === ws.id) room.leader = [...room.clients][0].id;
  leaveCall(room, ws, true);
  systemLine(room, profileOf(ws), how === 'left' ? 'odadan ayrıldı' : 'bağlantıdan düştü');
  sendMembers(room);
}

// ---------------------------------------------------------------- bağlantılar
wss.on('connection', (ws) => {
  ws.id = nextId++;
  ws.isAlive = true;
  ws.rate = {};
  ws.typing = false;
  ws.typingAt = 0;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.type === 'ping') return;

    if (m.type === 'join') {
      const code = cleanText(m.room, 32).toUpperCase();
      if (!code) return;
      leave(ws, 'left');
      const cid = cleanText(m.cid, 40);
      let room = rooms.get(code);

      // İnternet kısa süre kesilip geri gelince aynı kişinin eski bağlantısı odada kalmış olabilir:
      // sessizce onun yerine geç (yoksa "Ali 2" olurdu ve "ayrıldı" yazardı).
      let old = null;
      if (room && cid) old = [...room.clients].find((c) => c.cid === cid) || null;
      if (old) {
        room.clients.delete(old);
        old.room = null;
        if (room.call.delete(old.id)) sendCall(room); // yeni bağlantısıyla görüşmeye kendisi geri katılır
        try { old.terminate(); } catch {}
      }

      if (room && room.clients.size >= MAX_ROOM_SIZE) {
        send(ws, { type: 'system', text: 'Oda dolu.' });
        return;
      }
      if (!room) {
        room = { clients: new Set(), leader: null, history: [], owners: new Map(), call: new Map(), trash: new Map(), creatorCid: cid };
        rooms.set(code, room);
      }
      ws.cid = cid;
      ws.avatar = cleanAvatar(m.avatar);
      ws.color = cleanColor(m.color);
      ws.name = uniqueName(room, cleanText(m.name, 24) || 'Misafir', ws);
      ws.room = room;
      ws.roomCode = code;
      room.clients.add(ws);
      if (room.leader == null || (old && room.leader === old.id)) room.leader = ws.id;

      send(ws, { type: 'welcome', me: profileOf(ws), room: code, version: VERSION, ice: ICE });
      if (room.history.length) {
        const mine = ownerKey(ws);
        const now = Date.now();
        send(ws, {
          type: 'history',
          messages: room.history.map((h) => {
            if (room.owners.get(h.id) !== mine) return h;
            const t = h.deleted && room.trash.get(h.id);
            return t ? { ...h, mine: true, undoMs: Math.max(0, UNDO_MS - (now - t.at)) } : { ...h, mine: true };
          }),
        });
      }
      systemLine(room, profileOf(ws), old || m.rejoin ? 'yeniden bağlandı' : 'odaya katıldı');
      sendMembers(room);
      if (room.call.size) send(ws, callState(room));
      // Odadakilerden o anki video konumunu iste; cevap sadece yeni gelene gider.
      broadcast(room, { type: 'request-state', to: ws.id }, ws);
      return;
    }

    const room = ws.room;
    if (!room) return;

    switch (m.type) {
      case 'leave':
        leave(ws, 'left');
        return;

      case 'profile': {
        const before = profileOf(ws);
        const avatar = cleanAvatar(m.avatar);
        const color = cleanColor(m.color);
        const name = m.name != null ? uniqueName(room, cleanText(m.name, 24) || ws.name, ws) : ws.name;
        ws.avatar = avatar;
        ws.color = color;
        ws.name = name;
        send(ws, { type: 'welcome', me: profileOf(ws), room: ws.roomCode, version: VERSION, ice: ICE });
        const parts = [];
        if (name !== before.name) parts.push(`ismini "${name}" olarak`);
        if (avatar !== before.avatar) parts.push(`emojisini ${avatar} olarak`);
        if (color !== before.color) parts.push('rengini');
        if (parts.length) systemLine(room, before, joinTr(parts) + ' değiştirdi');
        sendMembers(room);
        return;
      }

      case 'chat': {
        const text = cleanText(m.text, 500);
        if (!text) return;
        if (!allow(ws, 'chat', 6, 4000)) {
          send(ws, { type: 'system', text: 'Çok hızlı yazıyorsun, biraz yavaşla 🙂' });
          return;
        }
        ws.typing = false; // mesaj gidince alıcılar "yazıyor"u kendileri siler
        ws.typingAt = Date.now();
        const entry = { type: 'chat', from: profileOf(ws), text };
        const reply = replySnapshot(findChat(room, m.replyTo));
        if (reply) entry.reply = reply;
        addLine(room, entry, ownerKey(ws));
        return;
      }

      // Kendi mesajını silme: mesajın yerinde "🗑 Bu mesaj silindi" kalır (kimin sildiği belli olsun diye).
      case 'delete': {
        const target = findChat(room, m.id);
        if (!target || target.deleted || room.owners.get(target.id) !== ownerKey(ws)) return;
        if (!allow(ws, 'delete', 10, 10000)) return;
        // Yanlışlıkla silindiyse geri alınabilsin: metin kısa bir süre sadece bellekte tutulur.
        const timer = setTimeout(() => room.trash.delete(target.id), UNDO_MS);
        if (timer.unref) timer.unref();
        room.trash.set(target.id, { text: target.text, reply: target.reply, at: Date.now(), timer });
        delete target.text;
        delete target.reply;
        target.deleted = true;
        // Bu mesaja verilmiş yanıtlardaki alıntı da silinsin.
        for (const h of room.history) {
          if (h.reply && h.reply.id === target.id) h.reply = { id: target.id, from: target.from, deleted: true };
        }
        broadcast(room, { type: 'deleted', id: target.id, by: profileOf(ws), undoMs: UNDO_MS });
        return;
      }

      // Silmeyi geri al (sadece mesajın sahibi, 2 dakika içinde): mesaj ve alıntıları eski hâline döner.
      case 'undelete': {
        const target = typeof m.id === 'string' ? room.history.find((h) => h.type === 'chat' && h.id === m.id) : undefined;
        const saved = target && room.trash.get(target.id);
        if (!saved || !target.deleted || room.owners.get(target.id) !== ownerKey(ws)) return;
        if (!allow(ws, 'undelete', 10, 10000)) return;
        clearTimeout(saved.timer);
        room.trash.delete(target.id);
        target.text = saved.text;
        if (saved.reply) target.reply = saved.reply;
        delete target.deleted;
        const snap = replySnapshot(target);
        for (const h of room.history) if (h.reply && h.reply.id === target.id) h.reply = snap;
        const out = { type: 'restored', id: target.id, text: target.text, by: profileOf(ws) };
        if (target.reply) out.reply = target.reply;
        broadcast(room, out);
        return;
      }

      // Hangi sayfadayım (davet linkine tıklayan buraya gelir). Sadece http(s) adresleri.
      case 'page': {
        if (!allow(ws, 'page', 20, 10000)) return;
        try {
          const u = new URL(String(m.url || ''));
          if (!/^https?:$/.test(u.protocol) || u.href.length > 2000) return;
          ws.page = { url: u.href, title: cleanText(m.title, 120) };
        } catch { /* geçersiz adres */ }
        return;
      }

      // Mesaj kutusunda en az bir karakter varken on:true (birkaç saniyede bir tazelenir), boşalınca on:false.
      case 'typing': {
        const on = !!m.on;
        const now = Date.now();
        if (on === ws.typing && now - ws.typingAt < 2500) return; // aynı durumu sık tazeleme
        // "Bıraktı" hiç atılmaz (yoksa "yazıyor…" takılı kalır); hızlı yazışmada "yazıyor" da kaybolmasın diye sınır geniş.
        if (!on && !ws.typing) return; // zaten yazmıyor
        if (on && !allow(ws, 'typing', 40, 6000)) return;
        ws.typing = on;
        ws.typingAt = now;
        broadcast(room, { type: 'typing', from: profileOf(ws), on }, ws);
        return;
      }

      // Video eşitlenirken / yüklenirken herkese bilgi: "🔄 Veli eşitleniyor… (1,4 sn geride)"
      case 'vstatus': {
        if (!VIDEO_STATES.has(m.state)) return;
        if (!allow(ws, 'vstatus', 20, 10000)) return;
        const out = { type: 'vstatus', from: profileOf(ws), state: m.state };
        if (Number.isFinite(m.lag)) out.lag = Math.max(-360000, Math.min(360000, m.lag));
        broadcast(room, out, ws);
        return;
      }

      // Ekranda uçan emoji (kayda girmez; art arda gönderilebilir). Eklenti de aynı sınırla gönderir
      // (saniyede ~11), böylece gönderenin ekranında uçan her emoji diğerlerinde de uçar.
      case 'reaction': {
        const emoji = cleanText(m.emoji, 16);
        if (!ONE_EMOJI.test(emoji)) return;
        if (!allow(ws, 'reactionBurst', 16, 1000) || !allow(ws, 'reaction', 70, 5000)) return;
        broadcast(room, { type: 'reaction', from: profileOf(ws), emoji }, ws);
        return;
      }

      // ---- sesli / görüntülü görüşme ----
      case 'call-join': {
        const was = room.call.get(ws.id);
        if (!was && room.call.size >= MAX_CALL_SIZE) {
          send(ws, { type: 'call-full', max: MAX_CALL_SIZE });
          return;
        }
        if (!allow(ws, 'call', 20, 10000)) return;
        const st = { muted: !!m.muted, cam: !!m.cam };
        room.call.set(ws.id, st);
        if (!was) {
          systemLine(room, profileOf(ws), m.again ? 'görüşmeye yeniden bağlandı 📞'
            : st.cam ? 'görüntülü görüşmeye katıldı 📹' : 'sesli görüşmeye katıldı 🎙️');
        }
        sendCall(room);
        return;
      }

      case 'call-state': {
        const st = room.call.get(ws.id);
        if (!st || !allow(ws, 'callState', 30, 10000)) return;
        const cam = !!m.cam;
        if (cam !== st.cam) systemLine(room, profileOf(ws), cam ? 'kamerasını açtı 📷' : 'kamerasını kapattı');
        st.cam = cam;
        st.muted = !!m.muted;
        sendCall(room);
        return;
      }

      case 'call-leave':
        leaveCall(room, ws, true);
        return;

      // Bağlantı kurma mesajı (offer / answer / ICE adayı): sadece görüşmedeki iki kişi arasında iletilir.
      case 'signal': {
        if (!room.call.has(ws.id) || !room.call.has(m.to) || !m.data || typeof m.data !== 'object') return;
        if (!allow(ws, 'signal', 400, 10000)) return;
        const target = [...room.clients].find((c) => c.id === m.to);
        if (target) send(target, { type: 'signal', from: ws.id, data: m.data });
        return;
      }

      case 'video': {
        if (!ACTIONS.has(m.action) || !Number.isFinite(m.time) || m.time < 0) return;
        if (!allow(ws, 'video', 30, 5000)) return;
        const out = { type: 'video', action: m.action, paused: !!m.paused, time: m.time, from: profileOf(ws), state: !!m.state };
        if (m.action === 'tick') {
          // Sadece liderin konum bildirimi diğerlerine gider.
          if (room.leader === ws.id) broadcast(room, out, ws);
          return;
        }
        if (m.to) {
          const target = [...room.clients].find((c) => c.id === m.to);
          if (target) send(target, out);
          return;
        }
        if (room.leader !== ws.id) {
          room.leader = ws.id;
          sendMembers(room);
        }
        broadcast(room, out, ws);
        if (LOGGED_ACTIONS.has(m.action) && !m.state) {
          const entry = { type: 'activity', from: profileOf(ws), action: m.action, time: m.time };
          if (m.action === 'seek' && Number.isFinite(m.prev) && m.prev >= 0) entry.prev = m.prev;
          if ((m.action === 'wait' || m.action === 'resume') && m.reason === 'ad') entry.reason = 'ad'; // reklam yüzünden
          addLine(room, entry);
        }
        return;
      }
    }
  });

  ws.on('close', () => leave(ws, 'dropped'));
});

// Kopan bağlantıları temizle.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => console.log(`BBwatch sunucusu ${PORT} portunda çalışıyor`));
