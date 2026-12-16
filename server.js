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
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_ROOM_SIZE = 20;
const MAX_CALL_SIZE = 8;   // herkes herkese doğrudan bağlanır; daha kalabalıkta ev internetleri zorlanır
const HISTORY_SIZE = 1000;
// wait: birinin videosu 3 sn'den uzun takıldı, herkes onu bekliyor (durur)
// resume: takılan kişinin videosu yüklendi, herkes birlikte devam eder
const ACTIONS = new Set(['play', 'pause', 'seek', 'sync', 'tick', 'wait', 'resume']);
const LOGGED_ACTIONS = new Set(['play', 'pause', 'seek', 'sync', 'wait', 'resume']);
const VIDEO_STATES = new Set(['syncing', 'buffering', 'synced', 'ok']);
const DEFAULT_COLOR = '#ff4d6d';
// Tek bir emoji (ten rengi, birleşik emoji 👨‍👩‍👧 ve ❤️ gibi varyantlar dahil)
const ONE_EMOJI = /^\p{Extended_Pictographic}(?:️|\p{Emoji_Modifier})?(?:‍\p{Extended_Pictographic}(?:️|\p{Emoji_Modifier})?)*$/u;

// oda kodu -> { clients: Set<ws>, leader: id|null, history: [], owners: Map<mesaj id, sahibin kalıcı kimliği> }
const rooms = new Map();
let nextId = 1;
let nextMsgId = 1;
// Mesaj numaraları sunucu yeniden başlasa da çakışmasın diye açılış anı eklenir.
const BOOT = Date.now().toString(36);

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('BBwatch sunucusu calisiyor');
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
        room = { clients: new Set(), leader: null, history: [], owners: new Map(), call: new Map() };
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

      send(ws, { type: 'welcome', me: profileOf(ws), room: code });
      if (room.history.length) {
        const mine = ownerKey(ws);
        send(ws, { type: 'history', messages: room.history.map((h) => (room.owners.get(h.id) === mine ? { ...h, mine: true } : h)) });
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
        send(ws, { type: 'welcome', me: profileOf(ws), room: ws.roomCode });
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
        delete target.text;
        delete target.reply;
        target.deleted = true;
        // Bu mesaja verilmiş yanıtlardaki alıntı da silinsin.
        for (const h of room.history) {
          if (h.reply && h.reply.id === target.id) h.reply = { id: target.id, from: target.from, deleted: true };
        }
        broadcast(room, { type: 'deleted', id: target.id, by: profileOf(ws) });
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
