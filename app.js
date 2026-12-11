// Friendship Lamp remote: sends light to your friend's lamp from anywhere.
//
// It speaks the lamps' own MQTT protocol (firmware/lib/core/src/protocol.h)
// over a secure WebSocket to the same broker, and publishes as *your* lamp:
//   flamp/<pairKey>/msg/<you>      retained {"type":"touch"|"reply","c":"#rrggbb","t":<unix s>}
// It listens to
//   flamp/<pairKey>/msg/<friend>   what your friend sent
//   flamp/<pairKey>/status/<friend> "online" / "offline" (their lamp's last will)
//   flamp/<pairKey>/msg/<you>      what you sent, from here or from your lamp
// Each phone uses its own broker login (never a lamp's), kept in localStorage.
// The home screen is copied from firmware/web/index.html: keep them in step.
'use strict';
const $ = id => document.getElementById(id);
const PALETTE = ['#ff6a00','#ff2d55','#ff9ec7','#b44dff','#3d6bff','#00c2ff','#00e0a0','#7cff3d','#ffd400','#ffffff'];
const N = 16;
const STORE = 'flamp.remote.v1', RECENT = 'flamp.remote.recent.v1';
const WS_PORT = 8084, WS_PATH = '/mqtt';      // EMQX Cloud's secure WebSocket endpoint (default port)
const SEND_TIMEOUT_MS = 8000;

// ------------------------------------------------------------------ storage --
function readJson(k, fallback){ try { return JSON.parse(localStorage.getItem(k)) ?? fallback; } catch(e){ return fallback; } }
let C = readJson(STORE, null);   // {lampId, myName, friendName, pairKey, host, wsPort, user, pass, holdMinutes, myColor}
const save = () => localStorage.setItem(STORE, JSON.stringify(C));

// --------------------------------------------------------------- validation --
// The same rules as firmware/lib/core/src/validate.cpp, so the page accepts
// exactly what a lamp accepts.
const utf8len = s => new TextEncoder().encode(s).length;
function checkName(s){ if (utf8len(s) > 24) return 'Names can be 24 characters at most.';
  if (/[\x00-\x1f\x7f]/.test(s)) return 'Names can\'t contain control characters.'; }
function checkPairKey(s){ if (!s) return 'Enter the pair key: the same one both lamps use.';
  if (s.length < 6 || s.length > 64) return 'The pair key is 6 to 64 characters long.';
  if (!/^[A-Za-z0-9._-]+$/.test(s)) return 'The pair key uses only letters, digits, - _ and .'; }
function checkHost(s){ if (!s) return 'Enter the broker address.';
  if (s.length > 253 || !/^[A-Za-z0-9.-]+$/.test(s) || /^[.-]|[.-]$/.test(s))
    return 'The broker address looks wrong. It\'s like xxxxxxxx.ala.eu-central-1.emqxsl.com, without wss:// or a port.'; }
const checkPort = p => Number.isInteger(p) && p >= 1 && p <= 65535 ? '' : 'The WebSocket port is a number from 1 to 65535 (EMQX: 8084).';
const portOf = cfg => cfg.wsPort || WS_PORT;   // set-ups saved before the port setting existed

// ----------------------------------------------------------------- protocol --
const other = () => C.lampId === 'A' ? 'B' : 'A';
const topicMsg = id => `flamp/${C.pairKey}/msg/${id}`;
const topicStatus = id => `flamp/${C.pairKey}/status/${id}`;
// Like core::decodeMessage: a missing type means touch; a bad colour is rejected.
function decode(payload){
  let j; try { j = JSON.parse(new TextDecoder().decode(payload)); } catch(e){ return null; }
  if (!j || typeof j !== 'object') return null;
  const type = j.type === undefined ? 'touch' : j.type;
  if (type !== 'touch' && type !== 'reply') return null;
  if (typeof j.c !== 'string' || !/^#[0-9a-fA-F]{6}$/.test(j.c)) return null;
  const t = Number.isInteger(j.t) && j.t > 0 ? j.t : 0;
  return {type, c: j.c.toLowerCase(), t, rx: Date.now()};
}
// When it was sent, in ms. Unknown sender time ("t" missing) = when we got it,
// like core::remainingShowMs, which treats such a message as fresh.
const sentAt = m => m.t ? m.t*1000 : m.rx;
const ageMs = m => Math.max(0, Date.now() - sentAt(m));
const holdMs = () => C.holdMinutes * 60000;
const fresh = m => !!m && ageMs(m) < holdMs();

// ------------------------------------------------------------------- state --
let client = null;
let conn = 'idle';            // idle | connecting | up | down | auth
let friendOnline = null;      // null = not heard yet
let fromFriend = null, fromMe = null;
let sendingUntil = 0;

// What the lamps are showing, worked out from the two retained messages.
function scene(){
  if (!fresh(fromFriend)) return 'off';
  if (fromMe && sentAt(fromMe) >= sentAt(fromFriend)) return fromMe.type === 'reply' ? 'both' : 'off';
  return fromFriend.type === 'reply' ? 'both' : 'friend';
}

// ------------------------------------------------------------------ recent --
// Kept in this browser (the lamps' own Recent lists are separate).
let recent = readJson(RECENT, []);
function addRecent(incoming, m){
  const key = `${incoming?1:0}|${m.type}|${m.c}|${m.t}`;
  if (recent.some(r => r.key === key)) return;
  recent.unshift({key, in: incoming, reply: m.type === 'reply', c: m.c, at: sentAt(m)});
  const week = Date.now() - 7*86400e3;
  recent = recent.filter(r => r.at > week).sort((a,b) => b.at - a.at).slice(0, 20);
  localStorage.setItem(RECENT, JSON.stringify(recent));
}

// --------------------------------------------------------------------- mqtt --
function randomId(n){ const a = new Uint8Array(n); crypto.getRandomValues(a); return [...a].map(x => x.toString(16).padStart(2,'0')).join(''); }
const isAuthError = e => !!e && [4, 5, 134, 135].includes(e.code);   // MQTT 3.1.1 and 5 "bad login" codes

// Opens a connection with config `cfg`. Returns the client at once, and
// `first`: a promise of the first outcome, {ok:true} on connect or
// {ok:false, why:'auth'|'unreachable'}. The client keeps reconnecting on its
// own after that (unless the login was refused). Its events only change the
// page once adopt() has made it *the* client.
function openClient(cfg){
  let settled = false, resolve;
  const first = new Promise(r => resolve = r);
  const c = mqtt.connect(`wss://${cfg.host}:${portOf(cfg)}${WS_PATH}`, {
    clientId: 'flamp-web-' + randomId(6),   // never the lamp's id: that would kick the lamp off
    username: cfg.user, password: cfg.pass,
    protocolVersion: 4, clean: true, keepalive: 30,
    reconnectPeriod: 5000, connectTimeout: 10000, resubscribe: false,
  });
  const timer = setTimeout(() => done({ok: false, why: 'unreachable'}), 12000);
  function done(r){ if (!settled) { settled = true; clearTimeout(timer); resolve(r); } }
  c.on('connect', () => { done({ok: true}); if (client === c) onUp(c); });
  c.on('error', e => { if (!isAuthError(e)) return;
    done({ok: false, why: 'auth'});   // first: end() fires 'close', which would claim 'unreachable'
    c.end(true);
    if (client === c) { conn = 'auth'; render(); } });
  c.on('close', () => { done({ok: false, why: 'unreachable'});
    if (client === c && conn !== 'auth') { conn = 'down'; friendOnline = null; render(); } });
  c.on('message', (topic, payload) => { if (client === c) onMessage(topic, payload); });
  return {c, first};
}
function onUp(c){
  conn = 'up';
  c.subscribe([topicStatus(other()), topicMsg(other()), topicMsg(C.lampId)], {qos: 1});
  render();
}
function adopt(c){
  if (client && client !== c) client.end(true);
  client = c; friendOnline = null; fromFriend = null; fromMe = null;
  if (c.connected) onUp(c); else { conn = 'connecting'; render(); }
}
function onMessage(topic, payload){
  if (topic === topicStatus(other())) { friendOnline = new TextDecoder().decode(payload) === 'online'; return render(); }
  const m = decode(payload);
  if (!m) return;
  if (topic === topicMsg(other())) { fromFriend = m; if (fresh(m)) addRecent(true, m); }
  else if (topic === topicMsg(C.lampId)) { fromMe = m; if (fresh(m)) addRecent(false, m); }
  render();
}

// ------------------------------------------------------------------ helpers --
function toast(m){ const t=$('toast'); t.textContent=m; t.classList.add('show'); clearTimeout(toast.h); toast.h=setTimeout(()=>t.classList.remove('show'),2800); }
const friend = cap => (C && C.friendName) || (cap ? 'Your friend' : 'your friend');
const friendLamp = () => (C && C.friendName) ? C.friendName+"'s lamp" : "your friend's lamp";
const cap1 = t => t.charAt(0).toUpperCase()+t.slice(1);
function ago(s){ if(s<0) return ''; if(s<45) return 'just now'; if(s<3600) return Math.round(s/60)+' min ago';
  if(s<86400) return Math.round(s/3600)+' h ago'; return Math.round(s/86400)+' d ago'; }
const alpha = (c,a) => c + Math.round(a*255).toString(16).padStart(2,'0');
function seg(el, v){ el.dataset.v=v; el.querySelectorAll('button').forEach(b=>b.classList.toggle('on', b.dataset.v===v)); }
$('lampId').querySelectorAll('button').forEach(b => b.onclick = () => seg($('lampId'), b.dataset.v));

// --------------------------------------------------------------- navigation --
function show(view){
  document.body.dataset.view = view;
  $('back').hidden = view === 'home' || !C;
  $('gear').hidden = view !== 'home';
  if (view === 'settings') fillForm();
  window.scrollTo(0, 0);
}
function route(){ show(!C || location.hash === '#settings' ? 'settings' : 'home'); render(); }
window.addEventListener('hashchange', route);
$('back').onclick = () => { location.hash = ''; };
$('gear').onclick = () => { location.hash = '#settings'; };

// ---------------------------------------------------------------- the ring --
const dots = [];
for (let i=0;i<N;i++){ const d=document.createElement('i'); d.className='dot';
  const a = i/N*2*Math.PI - Math.PI/2; d.style.left=(50+44*Math.cos(a))+'%'; d.style.top=(50+44*Math.sin(a))+'%';
  $('dots').appendChild(d); dots.push(d); }
const DARK='#2b241c';
function paint(mode, mine, theirs){
  const box=$('dots'); box.className='dots';
  let halo='transparent';
  dots.forEach((d,i)=>{
    let c=DARK;
    if (mode==='friend'){ c=theirs; halo=alpha(theirs,.35); }
    else if (mode==='both'){ c = i < N/2 ? mine : theirs; halo=alpha(theirs,.25); }
    else if (mode==='sending'){ const k=(N-i)%N; if (k<6) c=alpha(mine,1-k/6); halo=alpha(mine,.2); }
    else if (mode==='idle'){ c=alpha(mine,.25); }
    d.style.background=c; d.style.boxShadow = c===DARK ? 'none' : '0 0 10px '+c;
  });
  if (mode==='friend') box.classList.add('breathe');
  if (mode==='both') box.classList.add('spin');
  if (mode==='sending') box.classList.add('comet');
  $('halo').style.setProperty('--halo', halo);
}

// ------------------------------------------------------------------- render --
function setMine(c){ document.documentElement.style.setProperty('--mine', c);
  document.querySelectorAll('.sw[data-c]').forEach(s=>s.classList.toggle('sel', s.dataset.c===c)); }
function chip(cls, text){ $('chip').className='chip '+cls; $('chip').lastElementChild.textContent=text; }
function problem(text, linkText){
  const b = $('problem'); b.hidden = !text; if (!text) return;
  b.replaceChildren(text);
  if (linkText) { const a=document.createElement('a'); a.href='#settings'; a.textContent=' '+linkText; b.append(a); }
}

function render(){
  if (!C) { $('title').textContent = 'Friendship Lamp'; chip('', 'Not set up'); problem(''); return; }
  const mine = C.myColor, sc = scene(), theirs = fromFriend ? fromFriend.c : DARK;
  $('title').textContent = C.myName ? C.myName+"'s lamp" : 'My lamp';

  if (!navigator.onLine) { chip('bad', 'Offline'); problem('This phone is offline.'); }
  else if (conn === 'auth') { chip('bad', 'Login refused'); problem("The broker refused this phone's user or password.", 'Check them ›'); }
  else if (conn === 'down') { chip('bad', 'Reconnecting…'); problem("Can't reach the broker right now. Trying again…"); }
  else if (conn !== 'up') { chip('warn', 'Connecting…'); problem(''); }
  else { problem('');
    if (friendOnline === true) chip('ok', cap1(friendLamp())+' is on');
    else if (friendOnline === false) chip('', cap1(friendLamp())+' is off');
    else chip('ok', 'Connected'); }

  const send = $('send');
  send.classList.toggle('offline', conn !== 'up');   // still tappable: the hint then says why it can't send
  send.textContent = sc==='friend' ? 'Reply' : 'Send';
  send.setAttribute('aria-label', (sc==='friend' ? 'Send your light back to ' : 'Send your light to ')+friend());
  if (!$('hint').dataset.hold) $('hint').textContent = sc==='friend'
      ? 'Tap to answer: both lamps show your two colours.'
      : 'Tap to light up '+friendLamp()+'.';
  $('incoming').hidden = sc==='off';
  if (sc!=='off') {
    $('incoming').style.setProperty('--fc', theirs);
    $('inTitle').textContent = sc==='both' ? 'You two are connected' : friend(true)+' is thinking of you';
    $('inSub').textContent = 'Sent '+ago(Math.round(ageMs(fromFriend)/1000))+'.';
    $('replyBtn').hidden = sc==='both';
  }
  if (Date.now() > sendingUntil) paint(sc!=='off' ? sc : 'idle', mine, theirs);
  setMine(mine);

  $('recentCard').hidden = !recent.length;
  $('recent').replaceChildren(...recent.map(r=>{ const li=document.createElement('li');
    const i=document.createElement('i'); i.style.background=r.c; i.style.boxShadow='0 0 8px '+r.c;
    const sp=document.createElement('span');
    sp.textContent = r.in ? friend(true)+(r.reply ? ' answered' : ' sent light') : (r.reply ? 'You answered' : 'You sent light');
    const t=document.createElement('time'); t.textContent=ago(Math.round((Date.now()-r.at)/1000));
    li.append(i,sp,t); return li; }));
}

// ------------------------------------------------------------------- home --
function hint(text, cls, ms){ const h=$('hint'); h.textContent=text; h.className='hint '+(cls||''); h.dataset.hold=1;
  clearTimeout(hint.t); hint.t=setTimeout(()=>{ delete h.dataset.hold; h.className='hint'; render(); }, ms||5000); }

// Publishes as our lamp: retained, so a lamp that's off gets it when it's back.
// QoS 1: the broker's acknowledgement is what "Sent ✓" means.
function publish(m){
  return new Promise(resolve => {
    const to = setTimeout(() => resolve(false), SEND_TIMEOUT_MS);
    client.publish(topicMsg(C.lampId), JSON.stringify(m), {qos: 1, retain: true}, err => { clearTimeout(to); resolve(!err); });
  });
}
async function send(){
  if (!client || conn !== 'up') { hint("Can't send right now: not connected to the broker.", 'bad'); return; }
  const b=$('send'); b.disabled = true; navigator.vibrate?.(25);
  const m = {type: scene()==='friend' ? 'reply' : 'touch', c: C.myColor, t: Math.floor(Date.now()/1000)};
  sendingUntil = Date.now()+1600; paint('sending', C.myColor);
  if (await publish(m)) {
    fromMe = {...m, rx: Date.now()}; addRecent(false, fromMe);
    hint(friendOnline === false ? 'Sent ✓ '+cap1(friendLamp())+" is off right now. It'll light up when it's back on."
       : friendOnline === true ? 'Sent ✓ '+cap1(friendLamp())+' is lighting up.'
       : 'Sent ✓', 'ok');
  } else { sendingUntil = 0; hint("Couldn't send: the broker didn't answer. Try again.", 'bad'); }
  b.disabled = false; render();
}
$('send').onclick = send;
$('replyBtn').onclick = send;

function pickColour(c){ C.myColor = c; save(); setMine(c); render(); }
PALETTE.forEach(c=>{ const s=document.createElement('button'); s.type='button'; s.className='sw'; s.style.background=c; s.dataset.c=c;
  s.setAttribute('aria-label','Colour '+c); s.onclick=()=>pickColour(c); $('swatches').appendChild(s); });
{ const s=document.createElement('label'); s.className='sw custom'; s.title='Any colour';
  const inp=document.createElement('input'); inp.type='color'; inp.setAttribute('aria-label','Pick any colour');
  inp.onchange=e=>pickColour(e.target.value.toLowerCase()); s.appendChild(inp); $('swatches').appendChild(s); }

// ----------------------------------------------------------- invite links --
// A link that fills in this form on another phone: #join=<base64url JSON>.
// It carries names, lamp, pair key and broker address, but never a password.
// The part after # is not sent to the web server.
const b64u = s => btoa(String.fromCharCode(...new TextEncoder().encode(s))).replace(/\+/g,'-').replace(/\//g,'_').replace(/=+$/,'');
const unb64u = s => new TextDecoder().decode(Uint8Array.from(atob(s.replace(/-/g,'+').replace(/_/g,'/')), ch => ch.charCodeAt(0)));
let pending = null;   // values from a #join link, shown in the form until saved
function readJoinLink(){
  const h = location.hash;
  if (!h.startsWith('#join=')) return;
  history.replaceState(null, '', location.pathname + location.search + '#settings');
  try {
    const j = JSON.parse(unb64u(h.slice(6)));
    if (j.v !== 1) throw 0;
    const p = {lampId: j.id, myName: j.me || '', friendName: j.friend || '', pairKey: j.key, host: j.host,
               wsPort: j.port === undefined ? WS_PORT : j.port, holdMinutes: +j.hold || 30};
    if (!['A','B'].includes(p.lampId) || checkPairKey(p.pairKey) || checkHost(p.host) || checkPort(p.wsPort)
        || checkName(p.myName) || checkName(p.friendName)) throw 0;
    pending = p;
  } catch(e) { toast("That link didn't work. Fill the form in by hand."); }
}
function inviteLink(){
  const j = {v: 1, id: other(), me: C.friendName, friend: C.myName, key: C.pairKey, host: C.host, port: portOf(C), hold: C.holdMinutes};
  return location.origin + location.pathname + '#join=' + b64u(JSON.stringify(j));
}
$('invite').onclick = async () => {
  const url = inviteLink(), text = `Send light to ${C.myName || 'me'} from anywhere. You'll also need a broker user and password: ask me.`;
  try {
    if (navigator.share) await navigator.share({title: 'Friendship Lamp', text, url});
    else { await navigator.clipboard.writeText(url); toast('Link copied. Send the password separately.'); }
  } catch(e) { if (e.name !== 'AbortError') toast("Couldn't copy the link."); }
};

// ---------------------------------------------------------------- settings --
function fillForm(){
  const v = pending || C || {};
  $('intro').hidden = !!C && !pending;
  $('introLink').hidden = !pending;
  $('manage').hidden = !C;
  $('myName').value = v.myName || ''; $('friendName').value = v.friendName || '';
  seg($('lampId'), v.lampId || '');
  $('pairKey').value = v.pairKey || ''; $('host').value = v.host || ''; $('wsPort').value = v.wsPort || WS_PORT;
  $('user').value = pending ? '' : (v.user || ''); $('pass').value = pending ? '' : (v.pass || '');
  const hs = $('holdMinutes'), hm = v.holdMinutes || 30;
  if (![...hs.options].some(o => +o.value === hm)) hs.add(new Option(hm+' minutes', hm));
  hs.value = hm;
  $('formErr').textContent = '';
  if (C) $('inviteText').textContent = `Send ${C.friendName || 'your friend'} a link to this page with everything filled in except the password.`;
}
function readForm(){
  let host = $('host').value.trim().replace(/^(wss?|https?|mqtts?):\/\//i, '').replace(/[:/].*$/, '');
  return {lampId: $('lampId').dataset.v, myName: $('myName').value.trim(), friendName: $('friendName').value.trim(),
          pairKey: $('pairKey').value.trim(), host, wsPort: +$('wsPort').value, user: $('user').value.trim(), pass: $('pass').value,
          holdMinutes: +$('holdMinutes').value, myColor: (C && C.myColor) || PALETTE[0]};
}
function checkForm(f){
  return checkName(f.myName) || checkName(f.friendName)
    || (!['A','B'].includes(f.lampId) ? 'Choose which lamp is yours: A or B.' : '')
    || checkPairKey(f.pairKey) || checkHost(f.host) || checkPort(f.wsPort)
    || (!f.user || !f.pass ? 'Enter this phone\'s broker user and password.' : '');
}
$('connect').onclick = async () => {
  const f = readForm(), err = checkForm(f), btn = $('connect');
  $('formErr').textContent = err || '';
  if (err) return;
  btn.disabled = true; btn.textContent = 'Connecting…';
  // Try the new settings on a second connection; the current one keeps
  // running until the new one has proved itself.
  const o = openClient(f), r = await o.first;
  btn.disabled = false; btn.textContent = 'Connect';
  if (r.ok) {
    C = f; pending = null; save(); recentFor(f); adopt(o.c);
    history.replaceState(null, '', location.pathname + location.search);   // no hashchange on first run
    route(); toast('Connected');
  } else {
    o.c.end(true);
    $('formErr').textContent = r.why === 'auth'
      ? 'The broker refused this user or password. Check them in EMQX → Access Control → Authentication.'
      : `Can't reach the broker at ${f.host}:${f.wsPort}. Check the address, the WebSocket port and this phone's internet connection.`;
  }
};
// Recent belongs to one pairing: start it afresh when the pairing changes.
function recentFor(f){
  const id = f.pairKey + '/' + f.lampId;
  if (localStorage.getItem(RECENT + '.pair') !== id) { recent = []; localStorage.setItem(RECENT, '[]'); localStorage.setItem(RECENT + '.pair', id); }
}
$('forget').onclick = () => {
  if (!confirm('Forget this phone? The broker login and Recent list are deleted from this browser. The lamps are not changed.')) return;
  if (client) client.end(true);
  client = null; conn = 'idle'; C = null; recent = [];
  [STORE, RECENT, RECENT + '.pair'].forEach(k => localStorage.removeItem(k));
  history.replaceState(null, '', location.pathname + location.search);
  route();
};

// --------------------------------------------------------------------- boot --
// Phones freeze background tabs and drop the socket: reconnect on return.
document.addEventListener('visibilitychange', () => {
  if (!document.hidden && client && !client.connected && conn !== 'auth') client.reconnect();
  render();
});
window.addEventListener('online', render);
window.addEventListener('offline', render);
setInterval(render, 1000);   // ages, and the friend's light expiring

readJoinLink();
if (C) adopt(openClient(C).c);
route();
