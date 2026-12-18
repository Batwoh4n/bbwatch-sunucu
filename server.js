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
// Doğrudan bağlantıya izin vermeyen ağlar (çoğu ev interneti, mobil hat, aynı modemin arkasındaki iki bilgisayar)
// için aracı sunucu (TURN) gerekir. Önerilen: Cloudflare TURN (ayda 1.000 GB ücretsiz) → CLOUDFLARE_TURN_KEY_ID ve
// CLOUDFLARE_TURN_KEY_TOKEN; sunucu 24 saatlik geçici şifre alır ve odadakilere verir. Ya da iceServers listesi
// döndüren bir adres (Metered / Open Relay): TURN_CREDENTIALS_URL. Ya da sabit bilgiler: TURN_URLS, TURN_USERNAME,
// TURN_CREDENTIAL.
//
// Davet linki: /katil/ODA sayfası. Eklentisi kurulu biri tıklayınca odaya katılır ve odayı kuranın açık
// olduğu video sayfasına gelir (her üye hangi sayfada olduğunu bildirir: "page").
// Silinen mesaj 2 dakika içinde geri alınabilir (metni o süre boyunca sadece bellekte tutulur).
//
// Bölüm geçişi: biri başka bölüme geçince ("episode") aynı bölümü izleyenlere duyurulur; eklentileri aynı
// sitede o bölüme geçer. Video komutları hangi bölümden geldiğini taşır (k).
//
// Herkese açık bir sunucuda kötüye kullanıma karşı: bozuk ya da çok büyük mesaj sunucuyu çökertmez (sadece o
// bağlantı kapanır), web sitelerinden gelen bağlantılar reddedilir (sadece tarayıcı eklentileri bağlanır),
// IP başına bağlantı, oda kurma, odaya katılma ve davet sayfası sınırları vardır.
//
// Oda sahibi (👑): odayı kuran. Ayrılırsa (ya da bağlantısı kopup geri gelmezse) odadaki en eski kişi sahip olur.
// Oda şifresi: sahibi koyar/değiştirir/kaldırır. Şifre sunucuda düz metin olarak tutulmaz (tuzlu özet). Odaya bir
// kez girmiş biri (bağlantısı kopup gelince) şifreyi yeniden sormadan döner. Yanlış şifre denemesi sınırlıdır.
// Kumanda kilidi (🔒): açıkken sadece kumandası olan (önce sahibi; sahibi başkasına verebilir) oynatır, durdurur,
// sarar. Diğerlerinin hareketi iletilmez; videoları kumandadakinin konumuna geri getirilir. "Herkesi bekle"
// (birinin videosu takılınca) ve reklam beklemesi kilitliyken de çalışır.
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const VERSION = require('./package.json').version;

const PORT = process.env.PORT || 8080;
const MAX_ROOM_SIZE = 20;
const MAX_CALL_SIZE = 8;   // herkes herkese doğrudan bağlanır; daha kalabalıkta ev internetleri zorlanır
const HISTORY_SIZE = 1000;
const env = (k, d) => (Number(process.env[k]) > 0 ? Number(process.env[k]) : d);
const MAX_ROOMS = env('BBWATCH_MAX_ROOMS', 2000);
const MAX_CONNECTIONS = env('BBWATCH_MAX_CONNECTIONS', 5000);
const MAX_PER_IP = env('BBWATCH_MAX_PER_IP', 30);
const JOINS_PER_IP = env('BBWATCH_JOINS_PER_IP', 40); // dakikada
const MAX_TIME = 7 * 24 * 3600;            // bir videonun saniyesi bundan büyük olamaz (7 gün)
const ROOM_RE = /^[A-Z0-9]{3,12}$/;
// Render gibi bir vekil sunucunun arkasındaysa gerçek IP X-Forwarded-For'dadır (başka yerde sahtelenebilir).
const TRUST_PROXY = !!(process.env.RENDER || process.env.TRUST_PROXY === '1');
// Sadece tarayıcı eklentileri bağlanabilir (web sayfaları bağlanıp odaları dolduramasın). Origin'i olmayan
// istemciler (testler, komut satırı) kabul edilir; BBWATCH_ALLOW_WEB=1 ile web sayfalarına da izin verilir.
const ALLOW_WEB = process.env.BBWATCH_ALLOW_WEB === '1';
const EXT_ORIGIN = /^(chrome|moz|safari-web|ms-browser)-extension:\/\//i;
const UNDO_MS = Number(process.env.BBWATCH_UNDO_MS) || 120000; // silinen mesaj bu süre içinde geri alınabilir
// Sahibi ya da kumandası olan bağlantıdan düşerse bu süre içinde dönmezse yetki başkasına geçer.
const GRACE_MS = Number(process.env.BBWATCH_GRACE_MS) || 45000;
const USER_ACTIONS = new Set(['play', 'pause', 'seek', 'sync']); // kilitliyken sadece kumandadaki yapabilir

// TURN (isteğe bağlı): TURN_URLS="turn:a.example.com:3478,turns:a.example.com:443"
const ICE = (() => {
  const urls = String(process.env.TURN_URLS || '').split(/[\s,]+/).filter((u) => /^turns?:/i.test(u));
  if (!urls.length) return [];
  const out = { urls };
  if (process.env.TURN_USERNAME) out.username = process.env.TURN_USERNAME;
  if (process.env.TURN_CREDENTIAL) out.credential = process.env.TURN_CREDENTIAL;
  return [out];
})();

// Aracı sunucu için geçici şifre (Cloudflare TURN ya da iceServers döndüren bir adres). Anahtar sunucuda kalır;
// eklentilere sadece 24 saatlik şifre gider.
const CF_TURN_ID = String(process.env.CLOUDFLARE_TURN_KEY_ID || '').trim();
const CF_TURN_TOKEN = String(process.env.CLOUDFLARE_TURN_KEY_TOKEN || process.env.CLOUDFLARE_TURN_KEY_API_TOKEN || '').trim();
const CF_API = String(process.env.BBWATCH_CF_API || 'https://rtc.live.cloudflare.com').replace(/\/+$/, ''); // testler sahte API verir
const TURN_URL = String(process.env.TURN_CREDENTIALS_URL || '').trim();
const TURN_TTL = Number(process.env.BBWATCH_TURN_TTL) || 86400; // sn
const turn = { list: [], at: 0, busy: null, error: '', failAt: 0, okCount: 0 };
const turnEnabled = () => !!((CF_TURN_ID && CF_TURN_TOKEN) || TURN_URL);
const turnFresh = () => turn.list.length > 0 && Date.now() - turn.at < (TURN_TTL - Math.min(3600, TURN_TTL / 4)) * 1000;

function cleanIce(list) {
  const arr = Array.isArray(list) ? list : list && typeof list === 'object' ? [list] : [];
  const out = [];
  for (const srv of arr.slice(0, 6)) {
    if (!srv || typeof srv !== 'object') continue;
    // 53 numaralı kapı tarayıcılarda engelli: o adresi denemek sadece zaman kaybettirir.
    const urls = (Array.isArray(srv.urls) ? srv.urls : [srv.urls])
      .filter((u) => typeof u === 'string' && u.length < 200 && /^(stun|turns?):/i.test(u) && !/:53(\?|$)/.test(u)).slice(0, 8);
    if (!urls.length) continue;
    const e = { urls };
    if (typeof srv.username === 'string') e.username = srv.username.slice(0, 400);
    if (typeof srv.credential === 'string') e.credential = srv.credential.slice(0, 400);
    out.push(e);
  }
  return out;
}

function refreshTurn() {
  if (!turnEnabled()) return Promise.resolve();
  if (turn.busy) return turn.busy;
  if (turn.failAt && Date.now() - turn.failAt < 60000) return Promise.resolve(); // hata verdi: dakikada bir dene
  turn.busy = (async () => {
    try {
      const signal = AbortSignal.timeout(8000);
      const r = CF_TURN_ID && CF_TURN_TOKEN
        ? await fetch(`${CF_API}/v1/turn/keys/${encodeURIComponent(CF_TURN_ID)}/credentials/generate-ice-servers`, {
          method: 'POST', signal,
          headers: { Authorization: `Bearer ${CF_TURN_TOKEN}`, 'Content-Type': 'application/json' },
          body: JSON.stringify({ ttl: TURN_TTL, customIdentifier: 'bbwatch' }),
        })
        : await fetch(TURN_URL, { signal });
      if (!r.ok) throw new Error(`HTTP ${r.status}${r.status === 401 || r.status === 403 ? ' (anahtar ya da sifre yanlis)' : ''}`);
      const j = await r.json();
      const list = cleanIce(Array.isArray(j) ? j : j && j.iceServers);
      if (!list.some((x) => x.urls.some((u) => /^turns?:/i.test(u)))) throw new Error('cevapta TURN adresi yok');
      turn.list = list;
      turn.at = Date.now();
      turn.error = '';
      turn.failAt = 0;
      if (turn.okCount++ === 0) console.log(`Görüşme aracı (TURN) hazır: ${list.map((x) => x.urls.length).reduce((a, b) => a + b, 0)} adres`);
    } catch (e) {
      turn.failAt = Date.now();
      turn.error = String((e && e.name === 'TimeoutError') ? 'zaman asimi' : (e && e.message) || e).slice(0, 120);
      console.warn('Görüşme aracı (TURN) bilgisi alınamadı: ' + turn.error);
    } finally {
      turn.busy = null;
    }
  })();
  return turn.busy;
}

// Eklentiye verilecek liste: sabit TURN + geçici şifreli TURN (eskiyse arka planda yenilenir).
function iceNow() {
  if (turnEnabled() && !turnFresh() && !turn.busy) refreshTurn();
  return [...ICE, ...(turnFresh() ? turn.list : [])];
}
function turnStatus() {
  if (!turnEnabled()) return ICE.length ? 'acik (sabit)' : 'kapali';
  if (turnFresh()) return 'acik';
  return turn.error ? 'hata: ' + turn.error.replace(/[^\x20-\x7e]/g, '') : 'hazirlaniyor';
}
if (turnEnabled()) {
  refreshTurn();
  setInterval(() => { if (!turnFresh() || Date.now() - turn.at > TURN_TTL * 500) refreshTurn(); }, 10 * 60 * 1000).unref();
}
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
// Davet sayfasının dili: tarayıcı Türkçe istiyorsa Türkçe, yoksa İngilizce.
const INVITE_EN = {
  'seni izlemeye çağırıyor': 'invites you to watch', 'BBwatch odasına davet': 'Invitation to a BBwatch room',
  'Oda': 'Room', 'kişi': 'people', 'Odayı kuran şu an bir video sayfasında değil.': 'The host is not on a video page right now.',
  'BBwatch eklentin kuruluysa birkaç saniye içinde odaya katılıyorsun…': 'If you have the BBwatch extension, you will join the room in a few seconds…',
  'Eklenti kurulu değil mi?': "Don't have the extension?",
  "Odayı kuran arkadaşından <b>BBwatch-eklenti.zip</b>'i iste ve kur (README'de adım adım).": 'Ask the host for <b>BBwatch-eklenti.zip</b> and install it (step by step in the README).',
  'Bu linke tekrar tıkla.': 'Click this link again.', 'Videonun sayfasını aç': 'Open the video page',
  'Bu oda şu an kapalı': 'This room is closed right now',
  'Odada kimse kalmamış olabilir. Odayı kuran arkadaşından yeni bir davet linki iste.': 'Everyone may have left. Ask the host for a new invite link.',
  'BBwatch daveti': 'BBwatch invite', '🔑 Bu oda şifreli. Şifre linkte yoksa odayı kurandan iste.': '🔑 This room has a password. If the link does not include it, ask the host.',
  '✓ BBwatch eklentin linki gördü, katılma sayfası açılıyor…': '✓ Your BBwatch extension saw the link, opening the join page…',
  'Hâlâ bu sayfada mısın? BBwatch bu tarayıcıda linki göremedi:': 'Still on this page? BBwatch could not see the link in this browser:',
  "Linki BBwatch'ın kurulu olduğu tarayıcıda aç: linki kopyala, o tarayıcının adres çubuğuna yapıştır. (WhatsApp gibi uygulamalar linki bilgisayarın varsayılan tarayıcısında açar.)": 'Open the link in the browser where BBwatch is installed: copy it and paste it into that browser\'s address bar. (Apps like WhatsApp open links in the default browser.)',
  "Eklenti eski olabilir: eklentiler sayfasında BBwatch'ın sürümüne bak, odayı kuranla aynı olmalı. Değilse yeni <b>BBwatch-eklenti.zip</b>'i kur.": 'The extension may be old: check BBwatch\'s version on the extensions page, it must match the host\'s. If not, install the new <b>BBwatch-eklenti.zip</b>.',
  "Eklentiler sayfasında BBwatch → <b>Ayrıntılar</b> → site erişimi <b>Tüm sitelerde</b> olmalı.": 'On the extensions page, BBwatch → <b>Details</b> → site access must be <b>On all sites</b>.',
  'Aynı BBwatch iki kez kuruluysa eskisini kaldır.': 'If BBwatch is installed twice, remove the old one.',
  "⚠️ BBwatch bu daveti okuyamadı. Eklentini güncelle (odayı kuranla aynı sürüm).": '⚠️ BBwatch could not read this invite. Update your extension (same version as the host).',
};
function invitePage(code, lang) {
  const L = (t) => (lang === 'en' && INVITE_EN[t]) || t;
  const room = rooms.get(code);
  const info = { v: 1, room: code, open: !!room, count: room ? room.clients.size : 0, url: '', title: '', host: null, password: !!(room && room.pass) };
  if (room) {
    const clients = [...room.clients];
    const owner = findByKey(room, room.owner) || clients[0];
    const withPage = [owner, ...clients].find((c) => c && c.page);
    if (owner) info.host = { name: owner.name, avatar: owner.avatar, color: owner.color };
    // Şifreli odada hangi videonun izlendiği linki bilen herkese gösterilmez (eklenti katılınca öğrenir).
    if (withPage && !room.pass) { info.url = withPage.page.url; info.title = withPage.page.title; }
  }
  let site = '';
  try { site = info.url ? new URL(info.url).hostname.replace(/^www\./, '') : ''; } catch (e) {}
  const json = JSON.stringify(info).replace(/</g, '\\u003c');
  const who = info.host ? `<span class="av" style="background:${esc(info.host.color)}">${esc(info.host.avatar)}</span> <b>${esc(info.host.name)}</b> ${L('seni izlemeye çağırıyor')}` : L('BBwatch odasına davet');
  const film = info.password ? `<p class="film">${L('🔑 Bu oda şifreli. Şifre linkte yoksa odayı kurandan iste.')}</p>`
    : info.url ? `<p class="film">🎬 ${esc(info.title || site)}<br><small>${esc(site)}</small></p>` : `<p class="film">${L('Odayı kuran şu an bir video sayfasında değil.')}</p>`;
  const body = info.open ? `
    <h1>${who}</h1>
    <p class="room">${L('Oda')} <b>${esc(code)}</b> · ${info.count} ${L('kişi')}</p>
    ${film}
    <p class="wait">${L('BBwatch eklentin kuruluysa birkaç saniye içinde odaya katılıyorsun…')}</p>
    <p class="seen">${L('✓ BBwatch eklentin linki gördü, katılma sayfası açılıyor…')}</p>
    <p class="bad">${L("⚠️ BBwatch bu daveti okuyamadı. Eklentini güncelle (odayı kuranla aynı sürüm).")}</p>
    <div class="late"><b>${L('Hâlâ bu sayfada mısın? BBwatch bu tarayıcıda linki göremedi:')}</b><ol>
      <li>${L("Linki BBwatch'ın kurulu olduğu tarayıcıda aç: linki kopyala, o tarayıcının adres çubuğuna yapıştır. (WhatsApp gibi uygulamalar linki bilgisayarın varsayılan tarayıcısında açar.)")}</li>
      <li>${L("Eklenti eski olabilir: eklentiler sayfasında BBwatch'ın sürümüne bak, odayı kuranla aynı olmalı. Değilse yeni <b>BBwatch-eklenti.zip</b>'i kur.")}</li>
      <li>${L("Eklentiler sayfasında BBwatch → <b>Ayrıntılar</b> → site erişimi <b>Tüm sitelerde</b> olmalı.")}</li>
      <li>${L('Aynı BBwatch iki kez kuruluysa eskisini kaldır.')}</li></ol></div>
    <div class="box">
      <b>${L('Eklenti kurulu değil mi?')}</b>
      <ol><li>${L("Odayı kuran arkadaşından <b>BBwatch-eklenti.zip</b>'i iste ve kur (README'de adım adım).")}</li>
      <li>${L('Bu linke tekrar tıkla.')}</li></ol>
      ${info.url ? `<a class="btn" href="${esc(info.url)}" rel="noreferrer">${L('Videonun sayfasını aç')}</a>` : ''}
    </div>` : `
    <h1>${L('Bu oda şu an kapalı')}</h1>
    <p>${L('Odada kimse kalmamış olabilir. Odayı kuran arkadaşından yeni bir davet linki iste.')}</p>`;
  return `<!DOCTYPE html><html lang="${lang === 'en' ? 'en' : 'tr'}" data-bbwatch="invite"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><meta name="robots" content="noindex">
<title>${L('BBwatch daveti')} · ${esc(code)}</title>
<style>body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#121218;color:#eee;font:16px system-ui,'Segoe UI',sans-serif}
main{max-width:460px;padding:28px;text-align:center}.logo{font-weight:800;font-size:22px;margin-bottom:18px}.logo span{color:#ff4d6d}
h1{font-size:21px;line-height:1.5}.av{display:inline-flex;width:38px;height:38px;border-radius:50%;align-items:center;justify-content:center;font-size:22px;vertical-align:middle}
.room{color:#9aa}.film{background:#1f1f29;border-radius:10px;padding:12px}.film small{color:#9aa}.wait{color:#06d6a0}
.box{margin-top:22px;border-top:1px solid #2a2a36;padding-top:14px;text-align:left;font-size:14px;color:#bbb}
.btn{display:inline-block;margin-top:6px;padding:10px 14px;border-radius:8px;background:#2a2a36;color:#fff;text-decoration:none}
.seen,.bad{display:none}.bb-ext .seen{display:block;color:#06d6a0}.bb-ext .wait,.bb-ext .late,.bb-ext-err .seen{display:none}.bb-ext-err .bad{display:block;color:#ffd166}
.late{text-align:left;font-size:14px;color:#ffd166;background:#2a2418;border-radius:10px;padding:2px 14px;max-height:0;opacity:0;overflow:hidden;animation:late 0s 8s forwards}
@keyframes late{to{max-height:700px;opacity:1;padding:10px 14px}}</style></head>
<body><main><div class="logo">BB<span>watch</span></div>${body}</main>
<script type="application/json" id="bbwatch-invite">${json}</script></body></html>`;
}

const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  const m = /^\/(?:katil|j)\/([A-Za-z0-9]{3,12})\/?$/.exec(path);
  if (m && (req.method === 'GET' || req.method === 'HEAD')) {
    // Oda kodları tek tek denenip açık odalar bulunamasın.
    if (!ipAllow(clientIp(req), 'invite', 60, 60000)) {
      res.writeHead(429, { 'Content-Type': 'text/plain; charset=utf-8', 'Retry-After': '60' });
      res.end('Cok fazla istek, biraz sonra tekrar dene.');
      return;
    }
    res.writeHead(200, {
      'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer',
      'X-Content-Type-Options': 'nosniff',
      'Content-Security-Policy': "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
    });
    const lang = /^\s*tr\b/i.test(String(req.headers['accept-language'] || '')) || !req.headers['accept-language'] ? 'tr' : 'en';
    res.end(req.method === 'HEAD' ? '' : invitePage(m[1].toUpperCase(), lang));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'X-Content-Type-Options': 'nosniff' });
  res.end(`BBwatch sunucusu calisiyor · surum ${VERSION} · gorusme araci (TURN): ${turnStatus()}`);
});
server.on('clientError', (err, socket) => { try { socket.destroy(); } catch {} });
// Görüşme kurulurken giden bağlantı tarifleri (SDP) birkaç KB olabilir.
const wss = new WebSocketServer({
  server,
  maxPayload: 64 * 1024,
  // Bağlantı kurulmadan önce: eklenti mi, sunucu dolu mu, bu IP'den çok bağlantı var mı?
  verifyClient: (info, done) => {
    const origin = info.origin || info.req.headers.origin || '';
    if (origin && !ALLOW_WEB && !EXT_ORIGIN.test(origin)) return done(false, 403, 'Sadece BBwatch eklentisi baglanabilir');
    if (wss.clients.size >= MAX_CONNECTIONS) return done(false, 503, 'Sunucu dolu');
    const ip = clientIp(info.req);
    if ((ipConns.get(ip) || 0) >= MAX_PER_IP) return done(false, 429, 'Bu adresten cok fazla baglanti');
    done(true);
  },
});
wss.on('error', (e) => console.error('WebSocket sunucu hatası:', e.message));

// ---------------------------------------------------------------- yardımcılar
// Sayaçlar (BBWATCH_STATS=1 ile her 5 saniyede bir yazılır)
const stats = { in: 0, out: 0 };
let connSeq = 0;

// Toplu gönderim: aynı turda bir kişiye giden mesajlar tek seferde yazılır.
// (Sunucunun zamanının çoğu ağa yazma çağrılarıyla geçiyordu; kalabalıkta bunlar 3-10 kat azalır.
//  Mesajlar bekletilmez: tur biter bitmez, aynı milisaniye içinde gider.)
const corked = new Set();
function flushCorked() {
  for (const s of corked) s.uncork();
  corked.clear();
}
function deliver(ws, data) {
  const s = ws._socket;
  if (s && !corked.has(s)) {
    s.cork();
    corked.add(s);
    if (corked.size === 1) setImmediate(flushCorked);
  }
  ws.send(data);
  stats.out++;
}

function send(ws, msg) {
  if (ws.readyState === 1) deliver(ws, JSON.stringify(msg));
}

function broadcast(room, msg, except) {
  const data = JSON.stringify(msg);
  for (const c of room.clients) if (c !== except && c.readyState === 1) deliver(c, data);
}

function profileOf(ws) {
  return { id: ws.id, name: ws.name, avatar: ws.avatar, color: ws.color };
}

// Kalıcı kimliğiyle (sayfa yenilense de aynı kalır) odadaki bağlantıyı bul.
function findByKey(room, key) {
  if (!key) return null;
  for (const c of room.clients) if (ownerKey(c) === key) return c;
  return null;
}

// Oda sahibi, kumanda kilidi ve şifre var mı (şifrenin kendisi asla gönderilmez).
function roomInfo(room) {
  const owner = findByKey(room, room.owner);
  const ctrl = room.locked ? findByKey(room, room.controller) : null;
  return { owner: owner ? owner.id : null, locked: !!room.locked, controller: ctrl ? ctrl.id : null, password: !!room.pass };
}

function sendMembers(room) {
  broadcast(room, { type: 'members', members: [...room.clients].map(profileOf), leader: room.leader, ...roomInfo(room) });
}

// ---- oda şifresi (tuzlu SHA-256; düz metin tutulmaz) ----
function makePass(pw) {
  const salt = crypto.randomBytes(16).toString('hex');
  return { salt, hash: crypto.createHash('sha256').update(salt + '\u0000' + pw).digest() };
}
function checkPass(pass, pw) {
  if (!pass) return true;
  const h = crypto.createHash('sha256').update(pass.salt + '\u0000' + String(pw || '')).digest();
  return crypto.timingSafeEqual(h, pass.hash);
}
const cleanPass = (v) => (typeof v === 'string' ? v.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 64) : '');

// Sahibi odada değilse (ayrıldı / bağlantısı kopup dönmedi) en eski üye sahip olur; kumanda da sahibine döner.
function ensureOwner(room) {
  if (!room.clients.size) return;
  let changed = false;
  if (!findByKey(room, room.owner)) {
    const next = room.clients.values().next().value;
    room.owner = ownerKey(next);
    systemLine(room, profileOf(next), 'artık odanın sahibi 👑', { key: 'owner' });
    changed = true;
  }
  if (room.locked && !findByKey(room, room.controller)) {
    room.controller = room.owner;
    const o = findByKey(room, room.owner);
    room.leader = o.id;
    systemLine(room, profileOf(o), 'kumandayı geri aldı 🎮', { key: 'control-back' });
    changed = true;
  }
  if (changed) sendMembers(room);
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
    for (const c of room.clients) if (c.readyState === 1) deliver(c, ownerKey(c) === owner ? mineData : data);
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

// extra: { key, args } (eklenti satırı kendi dilinde yazabilsin diye; text Türkçe hâlidir)
function systemLine(room, from, text, extra) {
  return addLine(room, { type: 'system', from, text, ...(extra || {}) });
}

// İstemciden gelen değer: sadece yazı ya da sayı kabul edilir. (Nesneyi yazıya çevirmek, toString'i bozuk
// bir nesneyle hata verdirebiliyordu; sunucu düşmüyordu ama mesaj işlenmiyordu.)
const str = (v) => (typeof v === 'string' ? v : typeof v === 'number' && Number.isFinite(v) ? String(v) : '');
function cleanText(v, max) {
  return str(v).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, max);
}

function cleanAvatar(v) {
  const chars = [...cleanText(v, 40)];
  const a = chars.slice(0, 8).join('');
  return a && !/[<>&"'`]/.test(a) ? a : '🙂';
}

function cleanColor(v) {
  return /^#[0-9a-f]{6}$/i.test(str(v)) ? str(v).toLowerCase() : DEFAULT_COLOR;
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
// Kayan pencere: zamanlar sıralı olduğu için eskiler baştan atılır (her mesajda yeni dizi kurulmaz).
function slide(list, now, perMs) {
  let i = 0;
  while (i < list.length && now - list[i] >= perMs) i++;
  if (i) list.splice(0, i);
  return list;
}
function allow(ws, kind, max, perMs) {
  const now = Date.now();
  const list = slide(ws.rate[kind] || (ws.rate[kind] = []), now, perMs);
  if (list.length >= max) return false;
  list.push(now);
  return true;
}

// IP başına sınırlar (bir kişi çok sayıda bağlantı açarak sınırları aşamasın).
const ipConns = new Map(); // ip -> açık bağlantı sayısı
const ipRates = new Map(); // ip -> { tür: [zamanlar] }
function ipAllow(ip, kind, max, perMs) {
  const now = Date.now();
  let r = ipRates.get(ip);
  if (!r) ipRates.set(ip, (r = {}));
  const list = slide(r[kind] || (r[kind] = []), now, perMs);
  if (list.length >= max) return false;
  list.push(now);
  return true;
}
function ipCount(ip, kind, perMs) {
  const r = ipRates.get(ip);
  return r && r[kind] ? slide(r[kind], Date.now(), perMs).length : 0;
}
function clientIp(req) {
  const remote = (req.socket && req.socket.remoteAddress) || '?';
  // Render ve cloudflared tüneli arkasında gerçek adres başlıklarda gelir.
  const local = remote === '127.0.0.1' || remote === '::1' || remote === '::ffff:127.0.0.1';
  if (TRUST_PROXY || local) {
    // Cloudflare (Render'ın ve cloudflared tünelinin önünde) gerçek adresi bu başlıkla verir; istemcinin
    // kendi yazdığını siler, yani uydurulamaz.
    const cf = String(req.headers['cf-connecting-ip'] || '').trim();
    if (cf) return cf.slice(0, 64);
    // Yoksa X-Forwarded-For'un EN SAĞINDAKİ adres: bize en yakın vekilin gördüğü. Soldakileri istemci uydurabilir
    // (1.8'e kadar en soldaki alınıyordu: sahte başlıkla IP sınırları ve yanlış şifre sınırı aşılabiliyordu).
    const parts = String(req.headers['x-forwarded-for'] || '').split(',').map((x) => x.trim()).filter(Boolean);
    if (parts.length) return parts[parts.length - 1].slice(0, 64);
  }
  return remote;
}
// Eskiyen hız kayıtlarını temizle (bellek büyümesin).
setInterval(() => {
  const now = Date.now();
  for (const [ip, r] of ipRates) {
    for (const k of Object.keys(r)) { r[k] = r[k].filter((t) => now - t < 120000); if (!r[k].length) delete r[k]; }
    if (!Object.keys(r).length) ipRates.delete(ip);
  }
}, 60000).unref();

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
  const key = ownerKey(ws);
  const hadPower = key === room.owner || (room.locked && key === room.controller);
  if (room.leader === ws.id) {
    const ctrl = room.locked ? findByKey(room, room.controller) : null;
    room.leader = ctrl ? ctrl.id : [...room.clients][0].id;
  }
  leaveCall(room, ws, true);
  systemLine(room, profileOf(ws), how === 'left' ? 'odadan ayrıldı' : 'bağlantıdan düştü');
  sendMembers(room);
  if (!hadPower) return;
  // Sahibi / kumandası olan: kendisi ayrıldıysa yetki hemen geçer; bağlantısı koptuysa dönmesi beklenir.
  if (how === 'left') { ensureOwner(room); return; }
  const code = ws.roomCode;
  const t = setTimeout(() => { if (rooms.get(code) === room) ensureOwner(room); }, GRACE_MS);
  if (t.unref) t.unref();
}

// ---------------------------------------------------------------- bağlantılar
wss.on('connection', (ws, req) => {
  ws.id = nextId++;
  ws.isAlive = true;
  ws.pingSlot = connSeq++ % 30; // hangi saniyede yoklanacağı (aşağıda PING_SLOTS)
  ws.rate = {};
  ws.typing = false;
  ws.typingAt = 0;
  ws.ip = clientIp(req);
  ipConns.set(ws.ip, (ipConns.get(ws.ip) || 0) + 1);
  ws.on('pong', () => { ws.isAlive = true; });
  // Bozuk ya da çok büyük mesaj: sadece bu bağlantı kapanır (dinleyici olmasa bütün sunucu çökerdi).
  ws.on('error', () => {});

  ws.on('message', (raw) => {
    try {
      onMessage(ws, raw);
    } catch (e) {
      console.error('Mesaj işlenirken hata:', e && e.message); // tek bir mesaj sunucuyu düşürmesin
    }
  });

  ws.on('close', () => {
    const n = (ipConns.get(ws.ip) || 1) - 1;
    if (n > 0) ipConns.set(ws.ip, n); else ipConns.delete(ws.ip);
    leave(ws, 'dropped');
  });
});

function onMessage(ws, raw) {
    stats.in++;
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    // Eklentinin yoklaması: cevap verilir ki internet sessizce kesildiğinde (uyku, Wi-Fi gitti) eklenti anlasın.
    // Cevapta sunucunun saati de var: eklenti saat farkını ölçer, komutların yolda geçen süresini hesaba katar.
    if (m.type === 'ping') {
      if (allow(ws, 'ping', 8, 10000)) send(ws, { type: 'pong', t: Date.now(), c: Number.isFinite(m.c) ? m.c : undefined });
      return;
    }

    // Davet linkiyle şifreli odaya gelen: katılmadan önce şifre doğru mu ve odayı kuran hangi videoda?
    if (m.type === 'peek') {
      const code = cleanText(m.room, 32).toUpperCase();
      if (!ROOM_RE.test(code) || !allow(ws, 'join', 8, 30000) || !ipAllow(ws.ip, 'join', JOINS_PER_IP, 60000)) return;
      const room = rooms.get(code);
      if (!room) { send(ws, { type: 'peek-result', open: false }); return; }
      if (room.pass) {
        if (ipCount(ws.ip, 'badpass', 600000) >= 10) { send(ws, { type: 'join-error', reason: 'rate', room: code }); return; }
        const pw = cleanPass(m.password);
        if (!checkPass(room.pass, pw)) {
          ipAllow(ws.ip, 'badpass', 1000, 600000);
          send(ws, { type: 'join-error', reason: pw ? 'password' : 'password-needed', room: code });
          return;
        }
      }
      const clients = [...room.clients];
      const owner = findByKey(room, room.owner);
      const withPage = [owner, ...clients].find((c) => c && c.page);
      send(ws, { type: 'peek-result', open: true, url: withPage ? withPage.page.url : '', title: withPage ? withPage.page.title : '' });
      return;
    }

    if (m.type === 'join') {
      const code = cleanText(m.room, 32).toUpperCase();
      if (!ROOM_RE.test(code)) {
        send(ws, { type: 'system', text: 'Oda kodu geçersiz (3-12 harf ya da rakam).' });
        return;
      }
      // Oda kodu tahmin edilmeye çalışılmasın, odalar katıl-çık ile doldurulmasın.
      if (!allow(ws, 'join', 8, 30000) || !ipAllow(ws.ip, 'join', JOINS_PER_IP, 60000)) {
        // Eklenti bunu görünce: kendiliğinden yeniden bağlanıyorsa biraz sonra yine dener, yeni katılıyorsa sebebi gösterir.
        send(ws, { type: 'join-error', reason: 'busy', room: code });
        return;
      }
      if (!rooms.has(code) && rooms.size >= MAX_ROOMS) {
        send(ws, { type: 'join-error', reason: 'server-full', room: code });
        return;
      }
      const cid = cleanText(m.cid, 40);
      const key = cid ? `c:${cid}` : `w:${ws.id}`;
      const pw = cleanPass(m.password);
      let room = rooms.get(code);
      // Şifreli oda: bu odaya daha önce girmiş biri (bağlantısı kopup dönen) şifresiz döner.
      if (room && room.pass && !room.allowed.has(key)) {
        if (ipCount(ws.ip, 'badpass', 600000) >= 10) {
          send(ws, { type: 'join-error', reason: 'rate', room: code });
          return;
        }
        if (!checkPass(room.pass, pw)) {
          ipAllow(ws.ip, 'badpass', 1000, 600000); // yanlış denemeyi say (10 dakikada 10 yanlış hakkı)
          send(ws, { type: 'join-error', reason: pw ? 'password' : 'password-needed', room: code });
          return;
        }
      }
      leave(ws, 'left');
      room = rooms.get(code);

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
        send(ws, { type: 'join-error', reason: 'full', room: code, max: MAX_ROOM_SIZE });
        return;
      }
      if (!room) {
        room = {
          clients: new Set(), leader: null, history: [], owners: new Map(), call: new Map(), trash: new Map(),
          owner: key, locked: false, controller: null, pass: pw ? makePass(pw) : null, allowed: new Set(),
        };
        rooms.set(code, room);
      }
      room.allowed.add(key);
      ws.cid = cid;
      ws.avatar = cleanAvatar(m.avatar);
      ws.color = cleanColor(m.color);
      ws.name = uniqueName(room, cleanText(m.name, 24) || 'Misafir', ws);
      ws.room = room;
      ws.roomCode = code;
      room.clients.add(ws);
      if (room.leader == null || (old && room.leader === old.id)) room.leader = ws.id;

      send(ws, { type: 'welcome', me: profileOf(ws), room: code, version: VERSION, ice: iceNow(), vseq: room.vseq || 0, features: ['seq'] });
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
      ws.joinedAt = Date.now();
      systemLine(room, profileOf(ws), old || m.rejoin ? 'yeniden bağlandı' : 'odaya katıldı');
      if (room.locked && key === room.controller) room.leader = ws.id; // kumanda onda: konum onun videosundan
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

      case 'get-ice': { // görüşmeye girerken taze aracı sunucu şifresi
        if (!allow(ws, 'getIce', 6, 60000)) return;
        const reply = () => { if (ws.readyState === 1) send(ws, { type: 'ice', ice: iceNow() }); };
        if (turnEnabled() && !turnFresh()) refreshTurn().then(reply); else reply();
        return;
      }

      case 'profile': {
        if (!allow(ws, 'profile', 6, 30000)) return; // sohbet "ismini değiştirdi" ile dolmasın
        const before = profileOf(ws);
        const avatar = cleanAvatar(m.avatar);
        const color = cleanColor(m.color);
        const name = m.name != null ? uniqueName(room, cleanText(m.name, 24) || ws.name, ws) : ws.name;
        ws.avatar = avatar;
        ws.color = color;
        ws.name = name;
        send(ws, { type: 'welcome', me: profileOf(ws), room: ws.roomCode, version: VERSION, ice: iceNow() });
        const parts = [];
        if (name !== before.name) parts.push(`ismini "${name}" olarak`);
        if (avatar !== before.avatar) parts.push(`emojisini ${avatar} olarak`);
        if (color !== before.color) parts.push('rengini');
        if (parts.length) {
          systemLine(room, before, joinTr(parts) + ' değiştirdi', {
            key: 'profile', args: { name: name !== before.name ? name : undefined, avatar: avatar !== before.avatar ? avatar : undefined, color: color !== before.color },
          });
        }
        sendMembers(room);
        return;
      }

      case 'chat': {
        const text = cleanText(m.text, 500);
        if (!text) return;
        // Kötü internette mesajlar sunucuya toplu varabilir: kısa süreli yığılmaya izin ver, uzun süreli seli durdur.
        if (!allow(ws, 'chat', 10, 6000)) {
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

      // Uykudan uyandım / sekmem dondurulmuştu: odadakilerden o anki konumu iste (cevap sadece bana gelir).
      case 'want-state':
        if (allow(ws, 'wantState', 3, 10000)) broadcast(room, { type: 'request-state', to: ws.id }, ws);
        return;

      // Hangi sayfadayım (davet linkine tıklayan buraya gelir). Sadece http(s) adresleri.
      case 'page': {
        if (!allow(ws, 'page', 20, 10000)) return;
        try {
          const u = new URL(str(m.url));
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
        if (!allow(ws, 'call', 8, 10000)) return;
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
        if (!allow(ws, 'callLeave', 8, 10000)) return;
        leaveCall(room, ws, true);
        return;

      // ---- oda sahibinin ayarları ----
      case 'set-lock': {
        if (ownerKey(ws) !== room.owner) { send(ws, { type: 'denied', reason: 'owner' }); return; }
        if (!allow(ws, 'admin', 20, 10000)) return;
        const on = !!m.on;
        if (on === !!room.locked) return;
        room.locked = on;
        room.controller = on ? room.owner : null;
        if (on) room.leader = ws.id;
        systemLine(room, profileOf(ws), on ? 'kumanda kilidini açtı 🔒 Sadece kumandası olan oynatıp durdurabilir.'
          : 'kumanda kilidini kapattı 🔓 Herkes oynatıp durdurabilir.', { key: on ? 'lock-on' : 'lock-off' });
        sendMembers(room);
        return;
      }

      case 'give-control': {
        if (ownerKey(ws) !== room.owner) { send(ws, { type: 'denied', reason: 'owner' }); return; }
        if (!room.locked || !allow(ws, 'admin', 20, 10000)) return;
        const target = [...room.clients].find((c) => c.id === m.to);
        if (!target || ownerKey(target) === room.controller) return;
        room.controller = ownerKey(target);
        room.leader = target.id;
        systemLine(room, profileOf(ws), `kumandayı ${target.avatar} ${target.name} kişisine verdi 🎮`, { key: 'give', args: { to: profileOf(target) } });
        sendMembers(room);
        return;
      }

      case 'set-password': {
        if (ownerKey(ws) !== room.owner) { send(ws, { type: 'denied', reason: 'owner' }); return; }
        if (!allow(ws, 'admin', 20, 10000)) return;
        const pw = cleanPass(m.password);
        const had = !!room.pass;
        if (!pw && !had) return;
        room.pass = pw ? makePass(pw) : null;
        for (const c of room.clients) room.allowed.add(ownerKey(c)); // odadakiler şifre sorulmadan kalır
        systemLine(room, profileOf(ws), !pw ? 'oda şifresini kaldırdı 🔓' : had ? 'oda şifresini değiştirdi 🔑' : 'odaya şifre koydu 🔑',
          { key: !pw ? 'pass-off' : had ? 'pass-change' : 'pass-on' });
        send(ws, { type: 'password-set', on: !!pw });
        sendMembers(room);
        return;
      }

      // Başka bölüme geçti: aynı bölümü izleyenlerin eklentisi de (aynı sitede) o bölüme geçer.
      case 'episode': {
        if (!allow(ws, 'episode', 6, 30000)) return;
        if (room.locked && ownerKey(ws) !== room.controller) { // kilitliyken bölümü sadece kumandadaki değiştirir
          try { const u = new URL(str(m.url)); if (/^https?:$/.test(u.protocol)) ws.page = { url: u.href.slice(0, 2000), title: cleanText(m.title, 120) }; } catch {}
          return;
        }
        let u;
        try { u = new URL(str(m.url)); } catch { return; }
        if (!/^https?:$/.test(u.protocol) || u.href.length > 2000) return;
        const title = cleanText(m.title, 120);
        ws.page = { url: u.href, title };
        ws.episodeAt = Date.now();
        broadcast(room, { type: 'episode', from: profileOf(ws), url: u.href, title, prev: cleanText(m.prev, 300) }, ws);
        addLine(room, { type: 'activity', from: profileOf(ws), action: 'episode', title });
        return;
      }

      // Bağlantı kurma mesajı (offer / answer / ICE adayı): sadece görüşmedeki iki kişi arasında iletilir.
      case 'signal': {
        if (!room.call.has(ws.id) || !room.call.has(m.to) || !m.data || typeof m.data !== 'object') return;
        if (!allow(ws, 'signal', 400, 10000)) return;
        const target = [...room.clients].find((c) => c.id === m.to);
        if (target) send(target, { type: 'signal', from: ws.id, data: m.data });
        return;
      }

      case 'video': {
        // Kişinin kendi hareketi (konum bildirimi ya da "konumum şu" cevabı değil) sırasının işlendiğini öğrenir:
        // ondan önce yola çıkmış eski komutlar onun hareketini geri almasın (kötü internette geç gelebilirler).
        const own = m.action !== 'tick' && !m.state;
        const ack = () => { if (own) send(ws, { type: 'vack', seq: room.vseq || 0 }); };
        if (!ACTIONS.has(m.action) || !Number.isFinite(m.time) || m.time < 0 || m.time > MAX_TIME) { ack(); return; }
        if (!allow(ws, 'video', 30, 5000)) { ack(); return; }
        const out = { type: 'video', action: m.action, paused: !!m.paused, time: m.time, from: profileOf(ws), state: !!m.state };
        if (typeof m.k === 'string' && m.k && m.k.length <= 300) out.k = m.k; // hangi bölümden
        // Gönderenin (sunucu saatine çevrilmiş) saati: alan, komutun yolda ne kadar kaldığını hesaplar.
        if (Number.isFinite(m.sat) && Math.abs(m.sat - Date.now()) < 60000) out.sat = m.sat;
        const blocked = room.locked && ownerKey(ws) !== room.controller;
        if (blocked && USER_ACTIONS.has(m.action) && !m.to) {
          ack();
          // Kumanda kilitli: iletilmez. Kumandadakinden bu kişiye o anki konum istenir (videosu geri gelir).
          const ctrl = findByKey(room, room.controller);
          if (allow(ws, 'deniedNote', 2, 4000)) send(ws, { type: 'denied', reason: 'lock', controller: ctrl ? profileOf(ctrl) : null });
          if (ctrl && allow(ws, 'deniedState', 6, 5000)) send(ctrl, { type: 'request-state', to: ws.id });
          return;
        }
        if (m.action === 'tick') {
          // Sadece liderin konum bildirimi diğerlerine gider.
          out.seq = room.vseq || 0;
          if (room.leader === ws.id) broadcast(room, out, ws);
          return;
        }
        if (m.to) {
          out.seq = room.vseq || 0;
          // Tek kişiye giden mesaj sadece "konumum şu" cevabı olabilir (yeni gelene ya da kumandadan geri getirilene).
          // Yoksa kilitliyken bile biri, tek tek kişilerin videosunu durdurup sarabilirdi.
          if (!m.state) return;
          const target = [...room.clients].find((c) => c.id === m.to);
          if (!target) return;
          if (blocked) {
            // Kumandası olmayan sadece az önce gelene cevap verebilir, o da kumandadaki odada değilse.
            const fresh = Date.now() - (target.joinedAt || 0) < 15000;
            if (!fresh || findByKey(room, room.controller)) return;
          }
          send(target, out);
          return;
        }
        if (room.leader !== ws.id && !blocked) {
          room.leader = ws.id;
          sendMembers(room);
        }
        room.vseq = (room.vseq || 0) + 1;
        out.seq = room.vseq;
        ack();
        broadcast(room, out, ws);
        // Bölüm değiştirince yeni bölümün başlaması ("0:00'a sardı") ayrıca yazılmaz.
        if (LOGGED_ACTIONS.has(m.action) && !m.state && !(ws.episodeAt && Date.now() - ws.episodeAt < 5000)) {
          const entry = { type: 'activity', from: profileOf(ws), action: m.action, time: m.time };
          if (m.action === 'seek' && Number.isFinite(m.prev) && m.prev >= 0 && m.prev <= MAX_TIME) entry.prev = m.prev;
          if ((m.action === 'wait' || m.action === 'resume') && m.reason === 'ad') entry.reason = 'ad'; // reklam yüzünden
          if (m.action === 'resume' && m.reason === 'giveup') entry.reason = 'giveup'; // videosu yüklenemedi, onsuz devam
          addLine(room, entry);
        }
        return;
      }
    }
}

// Kopan bağlantıları temizle. Herkese aynı anda değil, her saniye 1/30'una sorulur
// (binlerce kişide sunucu bir anda takılmasın); yine her bağlantı 30 saniyede bir yoklanır.
const PING_SLOTS = 30;
let pingSlot = 0;
setInterval(() => {
  const slot = pingSlot++ % PING_SLOTS;
  for (const ws of wss.clients) {
    if (ws.pingSlot !== slot) continue;
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000 / PING_SLOTS);

server.listen(PORT, () => console.log(`BBwatch sunucusu ${PORT} portunda çalışıyor`));

// İsteğe bağlı ölçüm kaydı (yük testleri ve Render günlükleri için): BBWATCH_STATS=1
if (process.env.BBWATCH_STATS === '1') {
  const { monitorEventLoopDelay } = require('perf_hooks');
  const loop = monitorEventLoopDelay({ resolution: 10 });
  loop.enable();
  let lastCpu = process.cpuUsage();
  let lastAt = Date.now();
  setInterval(() => {
    const now = Date.now();
    const cpu = process.cpuUsage(lastCpu);
    const sec = (now - lastAt) / 1000;
    const mem = process.memoryUsage();
    console.log('STATS ' + JSON.stringify({
      conns: wss.clients.size, rooms: rooms.size,
      inPerSec: Math.round(stats.in / sec), outPerSec: Math.round(stats.out / sec),
      cpu: Math.round((cpu.user + cpu.system) / 10000 / sec), // %, tek çekirdeğe göre
      rssMB: Math.round(mem.rss / 1048576), heapMB: Math.round(mem.heapUsed / 1048576),
      loopP50: Math.round(loop.percentile(50) / 1e6), loopP99: Math.round(loop.percentile(99) / 1e6), loopMax: Math.round(loop.max / 1e6),
    }));
    stats.in = 0; stats.out = 0; lastCpu = process.cpuUsage(); lastAt = now; loop.reset();
  }, 5000).unref();
}
