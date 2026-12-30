import { instalarControlPortal } from './itinerario-tiempo-real.js?v=20261219-resumen2';
import { filasDia, proyeccion } from './itinerario-cambios-core.js?v=2026121501';
import { crearBotonSeguroMedico } from './seguro-medico-portal.js';
import { mostrarResultadosEncuesta } from './resultados-encuesta-portal.js';
const RESULTADOS_PORTAL_COORDINADORES = false;
import { mostrarCaja } from './coordinacion-general-caja.js?v=20261219-delegados-v2';
/* COORDINADORES.JS — PORTAL COORDINADORES RT */

import { app, db, auth, storage } from './firebase-init-portal.js';
import { onAuthStateChanged, signOut }
  from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-auth.js';
import {
  collection, collectionGroup, getDocs, getDoc, doc, updateDoc, addDoc, setDoc, getDocsFromServer, getDocFromServer,
  serverTimestamp, query, where, orderBy, limit, deleteField, deleteDoc, startAfter, writeBatch, runTransaction
} from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-firestore.js';
import { ref as sRef, uploadBytes, getDownloadURL, listAll, deleteObject }
  from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-storage.js';

// === CORREO POR GAS (CONFIG) ===
const GAS_URL = 'https://script.google.com/macros/s/AKfycbwRMaUfZ0gJq015HIJ0yKyqu6_rkfmBkOp3oQH0wh4RSpjNxYTxmAf55Pv9pXQ64fUy/exec';
const GAS_KEY = '1GN4C10P4ST0RP1N0-P1N0P4ST0R1GN4C10';   // misma KEY que en Apps Script

// === MAIL HELPERS (GAS) ============================================
const MAIL_TIMEOUT_MS = 15000;

function buildMailto({ to, cc, subject, htmlBody }) {
  // Versión texto plano rápida para fallback (quita tags simples)
  const text = htmlBody
    .replace(/<br\s*\/?>/gi, '\n')
    .replace(/<\/p>/gi, '\n\n')
    .replace(/<[^>]+>/g, '')
    .trim();
  const qp = encodeURIComponent;
  let url = `mailto:${encodeURIComponent(to)}?subject=${qp(subject)}&body=${qp(text)}`;
  if (cc) url += `&cc=${encodeURIComponent(cc)}`;
  return url;
}

async function sendMailViaGAS(payload, { retries = 1 } = {}) {
  // Siempre mandamos origin tanto en query como en body (GAS no puede leer headers)
  const qp  = encodeURIComponent;
  const url = `${GAS_URL}?origin=${qp(location.origin)}&key=${qp(GAS_KEY)}`;

  const finalPayload = {
    key: GAS_KEY,
    origin: location.origin,                 // 👈 IMPORTANTE para tu whitelist del GAS
    replyTo: payload.replyTo ?? 'operaciones@raitrai.cl',
    ...payload
  };

  // 1) Intento "cors" (si el webapp devolviera ACAO alguna vez)
  try {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), MAIL_TIMEOUT_MS);

    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'text/plain;charset=utf-8' }, // simple → sin preflight
      body: JSON.stringify(finalPayload),
      mode: 'cors',
      credentials: 'omit',
      cache: 'no-store',
      signal: ctrl.signal
    });

    clearTimeout(t);

    const raw = await res.text().catch(() => '');
    let json = {};
    try { json = raw ? JSON.parse(raw) : {}; } catch (_) {}
    if (res.ok && json.ok) return json;

    throw new Error(json.error || `HTTP ${res.status} ${res.statusText || ''}`);
  } catch (e) {
    // 2) Fallback "no-cors": el navegador no exigirá CORS y la petición llega al GAS.
    // No podemos leer la respuesta (opaque), así que si no explota la red lo damos por OK.
    try {
      await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain;charset=utf-8' },
        body: JSON.stringify(finalPayload),
        mode: 'no-cors',
        credentials: 'omit',
        cache: 'no-store'
      });
      return { ok: true, opaque: true };
    } catch (e2) {
      if (retries > 0) return sendMailViaGAS(payload, { retries: retries - 1 });
      throw e2;
    }
  }
}

// === Colapsa listas a los últimos 5 elementos con botón VER MÁS / VER MENOS ===
function applyCollapse5(container, toggleBtn){
  if (!container) return;
  const items = Array.from(container.children || []);
  const MAX = 5;
  if (items.length <= MAX){
    if (toggleBtn) toggleBtn.style.display = 'none';
    return;
  }
  let expanded = false;
  const sync = () => {
    const start = Math.max(0, items.length - MAX);
    items.forEach((el, idx) => {
      el.style.display = expanded || idx >= start ? '' : 'none';
    });
    if (toggleBtn){
      const ocultos = items.length - MAX;
      toggleBtn.style.display = '';
      toggleBtn.textContent = expanded ? 'VER MENOS' : `VER MÁS (${ocultos})`;
    }
  };
  sync();
  if (toggleBtn){
    toggleBtn.onclick = () => { expanded = !expanded; sync(); };
  }
}

// ==== Compat: algunos módulos usan "formatCL" en vez de "fmtCL" ====
if (typeof formatCL === 'undefined') {
  var formatCL = (v) => (typeof fmtCL === 'function'
    ? fmtCL(v)
    : Number(v || 0).toLocaleString('es-CL'));
}

// Fecha y hora legible desde milisegundos (ms)
function fmtFechaHoraMs(ms){
  try{
    return new Date(ms).toLocaleString('es-CL', { hour12: false }).toUpperCase();
  }catch(_){
    return '';
  }
}

// ====== DEDUP HOTELES (último asignado gana) ======
function collapseHotelAssignments(assigns){
  if (!Array.isArray(assigns) || !assigns.length) return [];

  const toISOday = (v)=>{
    if (!v) return null;
    const d = (v instanceof Date) ? v : new Date(v);
    if (isNaN(d)) return null;
    const y = d.getFullYear();
    const m = String(d.getMonth()+1).padStart(2,'0');
    const dd= String(d.getDate()).padStart(2,'0');
    return `${y}-${m}-${dd}`;
  };
  const addDays = (iso, n)=>{
    const d = new Date(iso+'T00:00:00');
    d.setDate(d.getDate()+n);
    return toISOday(d);
  };

  // preferimos updatedAt; si no hay, createdAt; si tampoco, 0 (y usamos el índice como desempate)
  const tsOf = (x)=>{
    const u = x?.updatedAt?.seconds ? x.updatedAt.seconds*1000 :
              x?.updatedAt?.toMillis ? x.updatedAt.toMillis() :
              (x?.updatedAt instanceof Date ? x.updatedAt.getTime() : null);
    const c = x?.createdAt?.seconds ? x.createdAt.seconds*1000 :
              x?.createdAt?.toMillis ? x.createdAt.toMillis() :
              (x?.createdAt instanceof Date ? x.createdAt.getTime() : null);
    return Number(u ?? c ?? 0);
  };
  const getStart = (x)=> toISOday(x.checkIn || x.fechaInicio || x.inicio || x.start);
  const getEnd   = (x)=> toISOday(x.checkOut|| x.fechaFin    || x.fin    || x.end);

  // orden estable: por timestamp asc, y en empate por índice original asc
  const ordered = assigns
    .map((a,i)=>({a,i,ts:tsOf(a)}))
    .sort((p,q)=> (p.ts - q.ts) || (p.i - q.i))
    .map(z=>z.a);

  // “pintamos” noche por noche: el ÚLTIMO que pase por un día lo sobrescribe
  const dayMap = new Map(); // ISO -> asignación final
  for (const a of ordered){
    const ini = getStart(a), out = getEnd(a);
    if (!ini || !out) continue;
    let d = ini;
    while (d && d < out){
      dayMap.set(d, a);        // ← último gana
      d = addDays(d, 1);
    }
  }

  // compactamos días consecutivos con la misma asignación final
  const days = [...dayMap.keys()].sort();
  const blocks = [];
  for (let i=0; i<days.length; ){
    const start = days[i];
    const ref   = dayMap.get(start);
    let j = i+1;
    while (j<days.length){
      const prev = days[j-1], curr = days[j];
      if (addDays(prev,1) === curr && dayMap.get(curr) === ref) j++;
      else break;
    }
    const endExcl = addDays(days[j-1],1);
    blocks.push({
      ...ref,
      checkIn:     getStart(ref) || start,
      checkOut:    getEnd(ref)   || endExcl,
      fechaInicio: getStart(ref) || start,  // alias por compatibilidad
      fechaFin:    getEnd(ref)   || endExcl
    });
    i = j;
  }

  return blocks.sort((a,b)=> (getStart(a) > getStart(b)) ? 1 : -1);
}


/* ====== UTILS TEXTO/FECHAS ====== */
// Convierte un SOLO valor de teléfono en link WhatsApp
const fmtTelWhats = (raw='')=>{
  const s = String(raw || '').trim();
  if (!s) return '';

  // limpiamos: dejamos solo dígitos y +
  const cleaned = s.replace(/[^\d+]/g,'');
  if (!cleaned) return s;

  // quitamos el + para wa.me
  const digits = cleaned.replace('+','');

  // si es muy corto, no lo tratamos como teléfono
  if (digits.length < 8) return s;

  const wa = `https://wa.me/${digits}`;
  return `<a href="${wa}" target="_blank" rel="noopener">${s}</a>`;
};

// Reemplaza TODOS los teléfonos tipo +54 / +55 / +56 etc. dentro de un texto
const autoLinkPhones = (txt='')=>{
  const s = String(txt || '');
  if (!s) return '';

  // Busca secuencias con + y al menos 8 caracteres numéricos (permitiendo espacios/guiones)
  return s.replace(/(\+?\d[\d\s-]{7,})/g, (match)=>{
    const digits = match.replace(/[^\d]/g,''); // solo dígitos
    if (digits.length < 8) return match;      // muy corto, lo dejamos tal cual

    const wa = `https://wa.me/${digits}`;
    return `<a href="${wa}" target="_blank" rel="noopener">${match}</a>`;
  });
};

const norm = (s='') => s.toString()
  .normalize('NFD').replace(/[\u0300-\u036f]/g,'')
  .toLowerCase().replace(/[^a-z0-9]+/g,'');

const slug = s => norm(s).slice(0,60);
const toISO = (x) => {
  if (!x) return '';
  if (typeof x === 'string') {
    const t = x.trim();
    if (/^\d{4}-\d{2}-\d{2}$/.test(t)) return t;              // YYYY-MM-DD
    if (/^\d{2}-\d{2}-\d{4}$/.test(t)) {                      // DD-MM-AAAA
      const [dd, mm, yy] = t.split('-');
      return `${yy}-${mm}-${dd}`;
    }
    const d = new Date(t);
    return isNaN(d) ? '' : d.toISOString().slice(0, 10);
  }
  if (x && typeof x === 'object' && 'seconds' in x)
    return new Date(x.seconds * 1000).toISOString().slice(0, 10);
  if (x instanceof Date) return x.toISOString().slice(0, 10);
  return '';
};

const dmy=(iso)=>{ const m=/^(\d{4})-(\d{2})-(\d{2})$/.exec(iso||''); return m?`${m[3]}-${m[2]}-${m[1]}`:''; };
const ymdFromDMY=(s)=>{ const t=(s||'').trim(); if(/^\d{2}-\d{2}-\d{4}$/.test(t)){ const [dd,mm,yy]=t.split('-'); return `${yy}-${mm}-${dd}`;} return ''; };
const daysInclusive=(ini,fin)=>{ const a=toISO(ini), b=toISO(fin); if(!a||!b) return 0; return Math.max(1,Math.round((new Date(b)-new Date(a))/86400000)+1); };
const rangoFechas=(ini,fin)=>{ const out=[]; const A=toISO(ini), B=toISO(fin); if(!A||!B) return out; for(let d=new Date(A+'T00:00:00'); d<=new Date(B+'T00:00:00'); d.setDate(d.getDate()+1)) out.push(d.toISOString().slice(0,10)); return out; };
const parseQS=()=>{ const p=new URLSearchParams(location.search); return { g:p.get('g')||'', f:p.get('f')||'' }; };
const pad = n => String(n).padStart(2,'0');
const timeIdNowMs = () => {
  const d = new Date();
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${String(d.getMilliseconds()).padStart(3,'0')}`;
};

/* ====== IMPRESIÓN: HOJA OCULTA EN ESTA MISMA PÁGINA ====== */
function ensurePrintDOM(){
  if (document.getElementById('printSheet')) return;

  const css = document.createElement('style');
  css.id = 'printStyles';
   css.textContent = `
     /* PANTALLA: hoja oculta */
     #printSheet { display:none; }
   
     /* IMPRESIÓN */
     @media print {
       @page { size: A4; margin: 20mm; }
   
       /* Muestra sólo la hoja de impresión; ocultamos la app por display, no por visibility */
       #printSheet { display:block !important; }
       .wrap, #alertsPanel, #navPanel, #statsPanel, #gruposPanel, #modalBack { display:none !important; }
   
       /* Encabezado y pie (fijos) */
       #printSheet .print-head {
         position: fixed; top: 10mm; left: 0; right: 0;
         display: grid; grid-template-columns: 1fr auto; align-items: start; gap: 8px;
         font-family: Calibri, Arial, sans-serif; font-size: 11px; color:#444;
       }
       #printSheet .ph-left { text-transform: uppercase; }
       #printSheet .ph-left strong { font-size: 12px; }
       #printSheet .ph-right img { height: 36px; object-fit: contain; }
   
       #printSheet .print-foot {
         position: fixed; bottom: 10mm; left: 0; right: 0;
         text-align: center; font-family: Calibri, Arial, sans-serif; font-size: 10px; color:#666;
       }
       #printSheet .page-num::after { content: counter(page) " / " counter(pages); }
   
       /* Cuerpo */
       #printSheet .print-doc {
         white-space: pre-wrap;
         text-transform: uppercase;
         font-family: Calibri, Arial, sans-serif;
         font-size: 12px; line-height: 1.25;
         margin-top: 22mm;     /* despeje header */
         margin-bottom: 16mm;  /* despeje footer */
         color: #0a0a0a;
       }
       /* ====== ESTILOS DE TIPOGRAFÍA PARA EL CUERPO ====== */
      #printSheet .print-doc .h1 { font-size: 16px; font-weight: 700; letter-spacing:.3px; }
      #printSheet .print-doc .h2 { font-size: 14px; font-weight: 700; margin-top: 8px; }
      #printSheet .print-doc .b  { font-weight: 700; }
      #printSheet .print-doc .big{ font-size: 14px; }
      #printSheet .print-doc .muted { color:#666; }
      #printSheet .print-doc .mono { font-family: ui-monospace, Menlo, Consolas, monospace; }
     }
   `;
  document.head.appendChild(css);

  const sheet = document.createElement('div');
  sheet.id = 'printSheet';
  sheet.innerHTML = `
    <div class="print-head">
      <div class="ph-left">
        <div><strong id="ph-title">DESPACHO DE VIAJE</strong></div>
        <div id="ph-grupo"></div>
        <div id="ph-meta1"></div>
        <div id="ph-meta2"></div>
        <div id="ph-fechas"></div>
        <div id="ph-pax"></div>
      </div>
      <div class="ph-right">
        <img src="RaitraiLogo.png" alt="RAITRAI"/>
      </div>
    </div>

    <pre id="print-block" class="print-doc"></pre>

    <div class="print-foot">
      <span class="page-num"></span>
    </div>
  `;
  document.body.appendChild(sheet);
}

async function preparePrintForGroup(g){
  // Mantén tu estructura de impresión ya creada
  ensurePrintDOM();

  // Referencias a los placeholders del encabezado (como ya tenías)
  const $doc   = document.getElementById('print-block');
  const $grp   = document.getElementById('ph-grupo');
  const $m1    = document.getElementById('ph-meta1');
  const $m2    = document.getElementById('ph-meta2');
  const $fech  = document.getElementById('ph-fechas');
  const $pax   = document.getElementById('ph-pax');

  // Helpers locales (sin depender de otros nombres)
  const norm = s => String(s||'').trim().toUpperCase();
  const dmySafe = v => {
    try{
      if (!v) return '';
      const d = (v instanceof Date) ? v : new Date(v);
      return isNaN(d) ? String(v).toUpperCase() : d.toLocaleDateString('es-CL').toUpperCase();
    }catch{ return String(v||'').toUpperCase(); }
  };
  const tVal = (hhmm)=>{
    const m = String(hhmm||'').match(/^(\d{1,2}):(\d{2})$/);
    if (!m) return 99_999;
    return (+m[1])*60 + (+m[2]);
  };

  // ===== Encabezado =====
  const nombre = (nombreOperativoGrupo(g))||'';
  const code   = (g.numeroNegocio||'') + (g.identificador?('-'+g.identificador):'');
  const rango  = `${dmySafe(g.fechaInicio||'')} — ${dmySafe(g.fechaFin||'')}`;
  const destino= norm(g.destino||'');
  const programa = norm(g.programa||'');

  $grp.textContent  = `GRUPO: ${norm(nombre)} (${code})`;
  $m1.textContent   = `DESTINO: ${destino}`;
  $m2.textContent   = `PROGRAMA: ${programa || '—'}`;
  $fech.textContent = `FECHAS: ${rango}`;
  const real  = paxRealOf ? paxRealOf(g) : null;
  const plan  = paxOf ? paxOf(g) : null;
  $pax.innerHTML    = `PAX: ${real && plan && real!==plan ? `${plan} → ${real}` : (plan || real || '—')}`;


  // ===== Cargas seguras (si existen loaders; si no, continuamos sin romper)
  let vuelos = [];
  try{ if (typeof loadVuelosInfo === 'function') vuelos = await loadVuelosInfo(g) || []; }catch{}
  
  let hoteles = [];
  try{
    if (typeof loadHotelAssignmentsForGroup === 'function'){
      hoteles = collapseHotelAssignments(await loadHotelAssignmentsForGroup(g) || []);
    }
  }catch{}
  
  let vouchersSet = new Set();
  try{ if (typeof loadVouchersForGroup === 'function') vouchersSet = await loadVouchersForGroup(g) || new Set(); }catch{}


  // ===== Sección: TRANSPORTE =====
  let htmlTransp = `<h2>TRANSPORTE</h2>`;
  if (Array.isArray(vuelos) && vuelos.length){
    htmlTransp += vuelos.map(v=>{
      const tipo = norm(v.tipo||'');
      const code = String(v.codigo||'').toUpperCase();
      const sl   = v.salida  ? ` · ${v.salida}`  : '';
      const ll   = v.llegada ? ` → ${v.llegada}` : '';
      const ob   = v.obs     ? ` · ${norm(v.obs)}` : '';
      return `<div class="meta">• ${tipo}${code?(' '+code):''}${sl}${ll}${ob}</div>`;
    }).join('');
  } else {
    htmlTransp += `<div class="muted">SIN REGISTROS.</div>`;
  }

  // ===== Sección: HOTELES =====
  let htmlHoteles = `<h2>HOTELES</h2>`;
  if (Array.isArray(hoteles) && hoteles.length){
    htmlHoteles += hoteles.map(h=>`
      <div class="card">
        <div class="meta"><strong>${norm(h.nombre||'HOTEL')}</strong>${h.ciudad?(' · '+norm(h.ciudad)) : ''}</div>
        ${(h.in||h.checkIn||h.fechaInicio) || (h.out||h.checkOut||h.fechaFin) ? 
          `<div class="meta">CHECK-IN: ${dmySafe(h.in||h.checkIn||h.fechaInicio)} · CHECK-OUT: ${dmySafe(h.out||h.checkOut||h.fechaFin)}</div>` : ''
        }
        ${h.direccion ? `<div class="meta">${norm(h.direccion)}</div>` : ''}
        ${(h.contacto||h.telefono||h.email) ? 
          `<div class="meta">CONTACTO: ${norm(h.contacto||'')}${h.telefono?(' · '+fmtTelWhats(h.telefono)) : ''}${h.email?(' · '+String(h.email).toLowerCase()) : ''}</div>`
          : ''
        }
      </div>
    `).join('');
  } else {
    htmlHoteles += `<div class="muted">SIN ASIGNACIONES.</div>`;
  }

  // ===== Sección: ITINERARIO (todas las actividades + proveedor/contacto + voucher + indicaciones) =====
  let htmlItin = `<h2>ITINERARIO</h2>`;
  const byDate = g.itinerario || {};
  const fechas = Object.keys(byDate).sort();
  if (!fechas.length){
    htmlItin += `<div class="muted">SIN ITINERARIO.</div>`;
  } else {
    for (const f of fechas){
      let acts = byDate[f];
      if (!Array.isArray(acts)) acts = Object.values(acts||{}).filter(x=>x && typeof x==='object');

      acts = acts.slice().sort(compararHorarioItinerario);
      if (!acts.length) continue;

      htmlItin += `<h3>${dmySafe(f)}</h3>`;

      for (const a of acts){
        const actName = norm(a.actividad||'');
        const horaL = ' · ' + horarioItinerario(a);

        // Resolver datos de servicio/proveedor si existe helper; si no, usa lo que venga en el item
        let provLines = '';
        let markVoucher = !!a.requiereVoucher;

        try{
          if (typeof resolveServicioYProveedor === 'function'){
            const { servicio, proveedor } = await resolveServicioYProveedor(g.destino || a.destino, a.actividad, a.servicioId);
            const nombreProv = proveedor?.proveedor || servicio?.proveedor || a.proveedor || '';
            const dir        = proveedor?.direccion || a.direccion || '';
            const contacto   = proveedor?.contacto || a.contacto || '';
            const tel        = proveedor?.telefono || proveedor?.fono || a.telefono || '';

            if (nombreProv) provLines += `<div class="meta">${norm(nombreProv)}</div>`;
            if (dir)        provLines += `<div class="meta">${norm(dir)}</div>`;
            if (contacto || tel) provLines += `<div class="meta">CONTACTO: ${norm(contacto||'')}${tel?(' · '+fmtTelWhats(tel)) : ''}</div>`;

            // VOUCHER: por servicio o por nombre de actividad
            markVoucher = markVoucher
              || (servicio?.requiereVoucher ? true : false)
              || (servicio?.id && vouchersSet && typeof vouchersSet.has==='function' && vouchersSet.has('S:'+servicio.id))
              || (vouchersSet && typeof vouchersSet.has==='function' && vouchersSet.has('A:'+actName));
          } else {
            // Fallback: sólo con lo que traiga la actividad
            if (a.proveedor) provLines += `<div class="meta">${norm(a.proveedor)}</div>`;
            if (a.direccion) provLines += `<div class="meta">${norm(a.direccion)}</div>`;
            if (a.contacto || a.telefono){
              provLines += `<div class="meta">CONTACTO: ${norm(a.contacto||'')}${a.telefono?(' · '+fmtTelWhats(a.telefono)) : ''}</div>`;
            }
          }
        }catch{}

        // Indicaciones puntuales del item (si existen en el itinerario)
        const indic = (a.indicaciones || a.nota || '').toString().trim();
        const indicLine = indic ? `<div class="meta">INDICACIONES: ${norm(indic)}</div>` : '';

        // Render del ítem
        htmlItin += `
          <div class="meta">• ${actName}${horaL}${markVoucher ? ' · <span class="badge">VOUCHER</span>' : ''}</div>
          ${provLines}
          ${indicLine}
        `;
      }
    }
  }

  // ===== Sección: FINANZAS — SOLO ABONOS =====
  let htmlAbonos = `<h2>FINANZAS — ABONOS EFECTUADOS</h2>`;
  try{
    let abonos = [];
    if (typeof loadAbonos === 'function') abonos = (await loadAbonos(g.id) || []).filter(abonoEfectuadoPortal);
    if (abonos.length){
      abonos.sort((a,b)=> {
        const da = new Date(a.fecha || a.ts?.seconds*1000 || 0).getTime();
        const db = new Date(b.fecha || b.ts?.seconds*1000 || 0).getTime();
        return da - db;
      });
      htmlAbonos += `<table class="t-tight" style="width:100%;border-collapse:collapse">
        <thead>
          <tr>
            <th style="text-align:left;padding:4px 6px;border-bottom:1px solid #eee">TIPO/MEDIO</th>
            <th style="text-align:left;padding:4px 6px;border-bottom:1px solid #eee">ASUNTO</th>
            <th style="text-align:left;padding:4px 6px;border-bottom:1px solid #eee">FECHA</th>
            <th style="text-align:left;padding:4px 6px;border-bottom:1px solid #eee">MONEDA</th>
            <th style="text-align:right;padding:4px 6px;border-bottom:1px solid #eee">MONTO</th>
          </tr>
        </thead>
        <tbody>
          ${abonos.map(a=>{
            const medio  = (a.medio||a.tipo||'').toString().toUpperCase();
            const asunto = (a.asunto||'ABONO').toString().toUpperCase();
            const fecha  = a.fecha ? dmySafe(a.fecha) : (a.ts?.seconds ? dmySafe(new Date(a.ts.seconds*1000)) : '');
            const mon    = (a.moneda||'CLP').toString().toUpperCase();
            const val    = Number(a.valor||0);
            return `
              <tr>
                <td style="padding:4px 6px;border-bottom:1px solid #eee">${medio||'—'}</td>
                <td style="padding:4px 6px;border-bottom:1px solid #eee">${asunto}</td>
                <td style="padding:4px 6px;border-bottom:1px solid #eee">${fecha||'—'}</td>
                <td style="padding:4px 6px;border-bottom:1px solid #eee">${mon}</td>
                <td style="padding:4px 6px;border-bottom:1px solid #eee;text-align:right">${val.toLocaleString('es-CL')}</td>
              </tr>
            `;
          }).join('')}
        </tbody>
      </table>`;
    } else {
      htmlAbonos += `<div class="muted">SIN ABONOS REGISTRADOS.</div>`;
    }
  }catch{
    htmlAbonos += `<div class="muted">SIN ABONOS.</div>`;
  }

  // ===== Ensamble final en el contenedor del print =====
  $doc.innerHTML = `
    ${htmlTransp}
    ${htmlHoteles}
    ${htmlItin}
    ${htmlAbonos}
  `;
}

/* ====== HISTORIAL VIAJE (utils) ====== */
const HIST_ACTKEY = '_viaje_'; // o 'viaje_hist', cualquier cosa que NO sea __...__
const fmtChile = (date) =>
  new Intl.DateTimeFormat('es-CL', {
    timeZone: 'America/Santiago',
    year:'numeric', month:'2-digit', day:'2-digit',
    hour:'2-digit', minute:'2-digit'
  }).format(date).toUpperCase();

async function appendViajeLog(grupoId, kind, text='', meta=null){
  // Registro inmutable en subcolección viajeLog
  await addDoc(collection(db,'grupos',grupoId,'viajeLog'),{
    type: kind, text, meta,
    by: (state.user.email||'').toLowerCase(),
    byUid: state.user.uid,
    ts: serverTimestamp()
  });
  // Copia visible en Bitácora bajo actividad especial __viaje__
  const dateIso = todayISO();
  const timeId  = timeIdNowMs();
  await setDoc(doc(db,'grupos',grupoId,'bitacora',HIST_ACTKEY,dateIso,timeId),{
    texto: (text || kind).toString().toUpperCase(),
    byUid: state.user.uid,
    byEmail: (state.user.email||'').toLowerCase(),
    ts: serverTimestamp()
  });
}

/* ====== UTILS PAX/VIAJE (NUEVOS) ====== */
const todayISO = () => new Date().toISOString().slice(0,10);
const isToday = (iso) => (toISO(iso) === todayISO());
const paxOf = g => Number(g?.cantidadgrupo ?? g?.pax ?? 0);
const paxRealOf = (g) => Number(g?.paxViajando?.total || 0);
const paxBreakdown = (g) => ({ A: Number(g?.paxViajando?.A || 0), E: Number(g?.paxViajando?.E || 0) });
const fmtPaxPlan = (plan, g) => {
  const real = paxRealOf(g);
  const nPlan = Number(plan || 0);
  if (real && real !== nPlan){
    return `<span style="text-decoration:line-through;opacity:.7">${nPlan}</span> → <strong>${real}</strong>`;
  }
  return `<strong>${nPlan}</strong>`;
};

/* Tiempo: HH:MM → minutos (sin hora => muy grande para que quede al final) */
const timeVal = (t) => {
  const m = /^(\d{1,2}):(\d{2})/.exec(String(t||'').trim());
  if (!m) return 1e9;
  const h = Math.max(0, Math.min(23, parseInt(m[1],10)));
  const mi = Math.max(0, Math.min(59, parseInt(m[2],10)));
  return h*60 + mi;
};


/* HORARIOS DEL ITINERARIO — presentación, sin modificar datos persistidos. */
function nombreHorarioItinerario(valor = '') {
  return String(valor ?? '').normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .toUpperCase().replace(/[^A-Z0-9]+/g, ' ').trim();
}

function horaValidaItinerario(valor) {
  const m = /^(\d{1,2}):(\d{2})(?::\d{2})?$/.exec(String(valor ?? '').trim());
  if (!m || Number(m[1]) > 23 || Number(m[2]) > 59) return '';
  return m[1].padStart(2, '0') + ':' + m[2];
}

function esHitoItinerario(act) {
  const nombre = nombreHorarioItinerario(act?.actividad || act?.nombre || act?.titulo);
  return /^(?:SALIDA(?:\b|$)|RECOGIDA(?:\b|$)|PRESENTACION(?:\b|$)|LLEGADA(?:\b|$)|REGRESO AL HOTEL(?:\b|$)|REUNION DEL GRUPO(?:\b|$)|(?:CHECK|CHEQ)\s*(?:IN|OUT)(?:\b|$))/.test(nombre);
}

function horarioItinerario(act) {
  const inicio = horaValidaItinerario(act?.horaInicio) || horaValidaItinerario(act?.hora);
  const fin = horaValidaItinerario(act?.horaFin);
  if (esHitoItinerario(act)) return inicio || 'Hora por confirmar';
  if (!inicio) return fin ? 'Término ' + fin + ' · Inicio por confirmar' : 'Hora por confirmar';
  if (!fin || inicio === fin) return inicio;
  return inicio + ' – ' + fin + (fin < inicio ? ' (+1 día)' : '');
}

// Se respeta el día operativo que ya trae el itinerario. No se cambian
// las fechas ni las claves de asistencia, vouchers o bitácora.
function ordenHorarioItinerario(act) {
  const inicio = horaValidaItinerario(act?.horaInicio) || horaValidaItinerario(act?.hora);
  if (!inicio) return 1e9;
  const minutos = timeVal(inicio);
  return minutos <= 4 * 60 ? minutos + 1440 : minutos;
}

function compararHorarioItinerario(a, b) {
  return ordenHorarioItinerario(a) - ordenHorarioItinerario(b);
}

function textoBusquedaItinerario(act) {
  return [act?.actividad, act?.proveedor, horarioItinerario(act)].join(' ');
}

/* ===== DEBUG HOTEL ===== */
const DEBUG_HOTEL = true;
const D_HOTEL = (...args)=> { if (DEBUG_HOTEL) console.log('%c[HOTEL]', 'color:#0ff', ...args); };

/* ===== DEBUG FINANZAS ===== */
const DEBUG_FIN = true;
const D_FIN = (...args)=> { if (DEBUG_FIN) console.log('%c[FIN]', 'color:#22c55e', ...args); };

/* ====== EXTRACCIÓN TOLERANTE DESDE GRUPOS ====== */
const arrify=v=>Array.isArray(v)?v:(v&&typeof v==='object'?Object.values(v):(v?[v]:[]));
function emailsOf(g){ const out=new Set(), push=e=>{if(e) out.add(String(e).toLowerCase());};
  push(g?.coordinadorEmail); push(g?.coordinador?.email); arrify(g?.coordinadoresEmails).forEach(push);
  if(g?.coordinadoresEmailsObj) Object.keys(g.coordinadoresEmailsObj).forEach(push);
  arrify(g?.coordinadores).forEach(x=>{ if(x?.email) push(x.email); else if(typeof x==='string'&&x.includes('@')) push(x); });
  return [...out];
}
function coordDocIdsOf(g) {
  const out = new Set();

  const push = valor => {
    if (valor) {
      out.add(String(valor));
    }
  };

  push(g?.coordinadorId);

  arrify(
    g?.coordinadorIds
  ).forEach(push);

  arrify(
    g?.coordinadoresIds
  ).forEach(push);

  arrify(
    g?.coordinadores
  ).forEach(item => {
    if (
      item &&
      typeof item === 'object'
    ) {
      push(
        item.id ||
        item.coordinadorId
      );
    }
  });

  const mapEmailToId =
    new Map(
      (state.coordinadores || [])
        .map(coordinador => [
          String(
            coordinador.email ||
            ''
          ).toLowerCase(),

          coordinador.id
        ])
    );

  emailsOf(g).forEach(email => {
    if (mapEmailToId.has(email)) {
      out.add(
        mapEmailToId.get(email)
      );
    }
  });

  return [...out];
}

/* ====== ESTADO APP ====== */
const STAFF_EMAILS = new Set(['aleoperaciones@raitrai.cl','operaciones@raitrai.cl','anamaria@raitrai.cl','tomas@raitrai.cl','sistemas@raitrai.cl', 'administracion@raitrai.cl', 'administracion@hotelbordeandino.cl'].map(x=>x.toLowerCase()));
const state = {
  user:null,
  is:false,
  coordinadores:[],
  viewingCoordId:null,              // STAFF: ID SELECCIONADO · COORD: SU PROPIO ID
  grupos:[], ados:[], idx:0,
  filter:{ type:'all', value:null },
  groupQ:'',
  lastTab:'resumen',                // ⬅️ NUEVO: recuerda la pestaña activa
  alertsTimer:null,                 // AUTO-REFRESCO DE ALERTAS (60S)
  anoViajeActivo:
    obtenerAnoViajeActivoChile(),
  
  coordinadorActual: null,

  cache:{
    hotel:new Map(),
    vuelos:new Map(),

    // NUEVO: catálogos en memoria
    servicios:new Map(),    // key: 'Servicios/BRASIL/Listado' → [servicios...]
    proveedores:new Map(),  // key: 'BRASIL::proveedor-normalizado' → doc proveedor

    resumenesPorAno:
      new Map(),
    
    gruposDetalle:
      new Map(),

    gruposVentas:
      new Map(),

    tasas:null,
    hoteles:{ loaded:false, byId:new Map(), bySlug:new Map(), all:[] },
    documentosViaje:
      new Map(),
    
    nominasViaje:
      new Map(),
    
    encuestasViaje:
      new Map()
  }
};

// ——— GASTOS: resolver coordinador activo evitando "__ALL__"
function getActiveCoordIdForGastos(){
  // Si el selector tiene un coordinador concreto, úsalo
  if (state.viewingCoordId && state.viewingCoordId !== '__ALL__') return state.viewingCoordId;

  // Si no, usa mi propio coordinador (por email) o 'self'
  const me = state.coordinadores.find(
    c => (c.email||'').toLowerCase() === (state.user.email||'').toLowerCase()
  );
  return me?.id || 'self';
}

// ====== HELPERS UI ======
function ensurePanel(id, html=''){
  let p=document.getElementById(id);
  if(!p){ p=document.createElement('div'); p.id=id; p.className='panel'; document.querySelector('.wrap').prepend(p); }
  if(html) p.innerHTML=html;
  enforceOrder();
  return p;
}

function enforceOrder() {
  const wrap = document.querySelector('.wrap');
  if (!wrap) return;

  const orden = [
    'staffBar',
    'alertsFoldStrip',
    'alertsPanelV2',
    'statsPanel',
    'navPanel',
    'gruposPanel',
    'portalFooter'
  ];

  for (const id of orden) {
    const panel = document.getElementById(id);
    if (panel) wrap.appendChild(panel);
  }
}

function getTodayLocalISO() {
  const ahora =
    new Date();

  const year =
    ahora.getFullYear();

  const month =
    String(
      ahora.getMonth() + 1
    ).padStart(
      2,
      "0"
    );

  const day =
    String(
      ahora.getDate()
    ).padStart(
      2,
      "0"
    );

  return `${year}-${month}-${day}`;
}

function getIndiceProximoViaje(
  grupos = []
) {
  if (
    !Array.isArray(grupos) ||
    !grupos.length
  ) {
    return 0;
  }

  const hoy =
    getTodayLocalISO();

  const indice =
    grupos.findIndex(
      grupo => {
        const fechaFin =
          toISO(
            grupo.fechaFin
          );

        return (
          fechaFin &&
          fechaFin >= hoy
        );
      }
    );

  return indice >= 0
    ? indice
    : Math.max(
        0,
        grupos.length - 1
      );
}

function showFlash(msg, kind='ok'){
  const colors = {
    ok:   { bg:'#16a34a', fg:'#fff' },
    warn: { bg:'#ea580c', fg:'#fff' },
    err:  { bg:'#dc2626', fg:'#fff' },
    info: { bg:'#64748b', fg:'#fff' }
  };
  const c = colors[kind] || colors.ok;
  const n = document.createElement('div');
  n.textContent = String(msg || '').toUpperCase();
  n.style.cssText = 'position:fixed;right:16px;bottom:16px;z-index:9999;padding:10px 12px;border-radius:10px;font-weight:700;letter-spacing:.5px;'+
                    `background:${c.bg};color:${c.fg};box-shadow:0 10px 20px rgba(0,0,0,.15);opacity:0;transform:translateY(8px);`+
                    'transition:opacity .2s ease, transform .2s ease';
  document.body.appendChild(n);
  requestAnimationFrame(()=>{ n.style.opacity='1'; n.style.transform='translateY(0)'; });
  setTimeout(()=>{
    n.style.opacity='0'; n.style.transform='translateY(6px)';
    n.addEventListener('transitionend', ()=> n.remove(), { once:true });
  }, 4000);
}

// === LOGS GLOBALES (poner una sola vez) ===
if (typeof window !== 'undefined') {
  window.addEventListener('error',  ev => console.error('[GLOBAL ERROR]', ev.message, ev.error));
  window.addEventListener('unhandledrejection', ev => console.error('[PROMISE REJECTION]', ev.reason));
}

/* ===== ALERTAS PAGINADAS + BUSCADOR + ORDEN + FILTROS + LEÍDO ===== */
(() => {
  const PAGE_1 = 10;
  const PAGE_MORE = 20;

  // Correos que consideramos de "Operaciones"
  const OPS_SENDERS = new Set([
    'operaciones@raitrai.cl',
    'aleoperaciones@raitrai.cl',
    'sistemas@raitrai.cl',
    'tomas@raitrai.cl',
    'administracion@raitrai.cl',
    'administracion@hotelbordeandino.cl',    
  ]);

  const norm = (s='') => s.toString().normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();

  
   // Estado UI (reutiliza si ya existe)
   state.alertsUI ||= {
     items: [],
     lastDoc: null,
     totalLoaded: 0,
     q: '',
     // sin "sort": siempre nuevas→antiguas
     filter: 'all',         // se ajusta luego según sea STAFF o no
     loading: false,
     inited: false,
   };

  function ensureAlertsPanel(){
    const host = ensurePanel('alertsPanelV2');
  
    // Anti-parpadeo: si está plegado, ocultar de inmediato
    const _folded = (localStorage.getItem('rt__alerts_fold') ?? '1') !== '0';
    host.style.display = _folded ? 'none' : '';
  
    host.innerHTML = `
      <div class="rowflex" style="gap:.5rem;align-items:center;flex-wrap:wrap;margin-bottom:.5rem">
        <input id="alQ" type="text" placeholder="BUSCAR EN NOTIFICACIONES..." style="flex:1;min-width:240px"/>
  
        <select id="alState" title="ESTADO">
          <option value="unread" selected>NO LEÍDAS</option>
          <option value="read">LEÍDAS</option>
        </select>

        ${state.is ? `
          <select id="alScope" title="ÁMBITO">
            <option value="ops" selected>OPERACIONES</option>
            <option value="mine">DEL COORDINADOR(A)</option>
          </select>
        ` : ``}
  
        ${state.is ? `<button id="btnCreateAlert" class="btn ok" style="width:100%;display:block">CREAR NOTIFICACIÓN</button>` : ''}
  
        <button id="alRefresh" class="btn sec" style="width:100%;display:block">ACTUALIZAR</button>
      </div>
  
      <div id="alList" class="acts"></div>
      <div class="rowflex" style="margin-top:.6rem;gap:.5rem;justify-content:center">
        <button id="alMore" class="btn sec" style="width:100%;display:block">VER MÁS</button>
      </div>
      <div class="meta muted" id="alMeta" style="margin-top:.25rem"></div>
    `;
  
    // BUSCADOR
    const $q = host.querySelector('#alQ');
    let t=null;
    $q.oninput = () => {
      clearTimeout(t);
      t = setTimeout(() => {
        state.alertsUI.q = norm($q.value||'');
        renderAlertsPanel();
      }, 150);
    };
  
    // CREAR (solo staff)
    const $btnCreate = host.querySelector('#btnCreateAlert');
    if ($btnCreate) $btnCreate.onclick = openCreateAlertModal;
  
    // HOOKS: estado + ámbito
    const $state = host.querySelector('#alState');
    $state.value = (state.alertsUI.state === 'read') ? 'read' : 'unread';
    $state.onchange = () => { state.alertsUI.state = $state.value; renderAlertsPanel(); };
    
    // ÁMBITO solo existe para staff; si no existe, fuerza 'mine' internamente
    const $scope = host.querySelector('#alScope');
    if ($scope) {
      $scope.value = (state.alertsUI.scope === 'mine') ? 'mine' : 'ops';
      $scope.onchange = () => { state.alertsUI.scope = $scope.value; renderAlertsPanel(); };
    } else {
      state.alertsUI.scope = 'mine'; // no-staff: ver solo sus notificaciones
    }
    
    host.querySelector('#alRefresh').onclick = async () => { resetAlertsCache(); await fetchAlertsPage(true); };
    host.querySelector('#alMore').onclick    = async () => { await fetchAlertsPage(false); };

  
    return host;
  }

  // === Tira de plegado/desplegado para el panel de alertas (por defecto PLEGADO) ===
  function ensureAlertsFoldStrip(){
    const panel = document.getElementById('alertsPanelV2');
    if (!panel) return;
  
    // Si ya existe, solo resincroniza textos/estado/badge y sal
    if (document.getElementById('alertsFoldStrip')) {
      const btn = document.getElementById('btnFoldAlerts');
      const badge = document.getElementById('alBadge');
      if (btn) {
        const folded = (localStorage.getItem('rt__alerts_fold') ?? '1') !== '0';
        panel.style.display = folded ? 'none' : '';
        btn.innerHTML = folded
          ? 'DESPLEGAR NOTIFICACIONES<span id="alBadge" class="badge"></span>'
          : 'CONTRAER NOTIFICACIONES<span id="alBadge" class="badge"></span>';
        // Badge se actualizará desde renderAlertsPanel() con setAlertsBadge()
      }
      return;
    }
  
    // Crea tira (botón full-width + hint)
    const strip = document.createElement('div');
    strip.id = 'alertsFoldStrip';
    strip.style.cssText = 'display:flex;flex-direction:column;gap:.35rem;margin:.35rem 0 .25rem 0;';
  
    strip.innerHTML = `
      <button id="btnFoldAlerts" class="btn sec" style="width:100%;display:block">
        DESPLEGAR NOTIFICACIONES<span id="alBadge" class="badge"></span>
      </button>
      <div class="muted" id="alFoldHint" style="font-size:.85rem"></div>
    `;
  
    // Inserta la tira antes del panel
    const wrap = document.querySelector('.wrap') || panel.parentElement || document.body;
    wrap.insertBefore(strip, panel);
  
    const btn   = strip.querySelector('#btnFoldAlerts');
    const hint  = strip.querySelector('#alFoldHint');
  
    const getFolded = () => {
      const v = localStorage.getItem('rt__alerts_fold');
      return v === null ? true : v === '1'; // por defecto plegado
    };
  
    const applyUI = () => {
      const folded = getFolded();
      panel.style.display = folded ? 'none' : '';
      btn.innerHTML = folded
        ? 'DESPLEGAR NOTIFICACIONES<span id="alBadge" class="badge"></span>'
        : 'CONTRAER NOTIFICACIONES<span id="alBadge" class="badge"></span>';
    };
  
    btn.onclick = () => {
      const folded = getFolded();
      localStorage.setItem('rt__alerts_fold', folded ? '0' : '1'); // toggle
      applyUI();
    };
  
    // Estado inicial: PLEGADO
    if (!localStorage.getItem('rt__alerts_fold')) {
      localStorage.setItem('rt__alerts_fold', '1');
    }
    applyUI();
  }
  
  // Helper para actualizar el badge desde el render
  function setAlertsBadge(n){
    const badge = document.getElementById('alBadge');
    if (!badge) return;
    const v = Number(n||0);
    badge.textContent = v > 0 ? `(${v})` : '';
  }


  function resetAlertsCache(){
    state.alertsUI.items = [];
    state.alertsUI.totalLoaded = 0;
    state.alertsUI.lastDoc = null;
  }

  // --- Carga paginada (Firestore)
  async function fetchAlertsPage(initial){
    if (state.alertsUI.loading) return;
    state.alertsUI.loading = true;
    try{
      const base = collection(db,'alertas');
      let qFs = query(base, orderBy('createdAt','desc'), limit(initial ? PAGE_1 : PAGE_MORE));
      if (!initial && state.alertsUI.lastDoc){
        qFs = query(base, orderBy('createdAt','desc'), startAfter(state.alertsUI.lastDoc), limit(PAGE_MORE));
      }
      const snap = await getDocs(qFs);
      if (!snap.size){ showFlash('NO HAY MÁS ALERTAS', 'info'); return; }

      const batch = [];
      snap.forEach(d => {
        const x = d.data() || {};
        const ts = x.createdAt?.seconds ? new Date(x.createdAt.seconds*1000) : (x.createdAt?.toDate?.() || null);
        const byEmail = (x?.createdBy?.email || '').toLowerCase();
        const readBy  = x.readBy || {};       // { uid: true, ... }
        batch.push({
          id: d.id,
          mensaje: String(x.mensaje || ''),
          audience: String(x.audience || ''),
          createdAt: ts,
          createdByEmail: byEmail,
          readBy,
          groupInfo: x.groupInfo || null,
          forCoordIds: Array.isArray(x.forCoordIds) ? x.forCoordIds.slice() : [],
          _q: ''
        });
      });

      state.alertsUI.items.push(...batch);
      state.alertsUI.totalLoaded += batch.length;
      state.alertsUI.lastDoc = snap.docs[snap.docs.length - 1];

      renderAlertsPanel();
    } catch (e){
      console.error('[ALERTAS] fetch', e);
      showFlash('ERROR AL CARGAR ALERTAS', 'err');
    } finally {
      state.alertsUI.loading = false;
    }
  }

  function getEmailByCoordId(id){
    if (!id || id==='__ALL__') return null;
    const c = (state.coordinadores||[]).find(x => x.id===id);
    return (c?.email || '').toLowerCase() || null;
  }

  // --- Render list + filtros + orden + marcar leído
  function renderAlertsPanel(){
    ensureAlertsPanel();
    ensureAlertsFoldStrip(); // ← NUEVO: crea/actualiza la tira plegable y aplica el estado (oculto/visible)
  
    const p    = document.getElementById('alertsPanelV2');
    const list = p.querySelector('#alList');
    const meta = p.querySelector('#alMeta');

    const meUid   = state?.user?.uid || '';
    const meEmail = (state?.user?.email || '').toLowerCase();
    
    // coordId global (selector arriba). En staff: '__ALL__' = Todos; en no-staff ya es su propio id.
    const coordId    = state.viewingCoordId || '__ALL__';
    const coordAll   = (coordId==='__ALL__' || !coordId);
    const coordEmail = getEmailByCoordId(coordId);
    
    const q = (state.alertsUI.q || '').trim();
    let arr = state.alertsUI.items.slice();

    // Construye _q solo si hay texto en el buscador
    if (q) {
      for (const a of arr) {
        if (!a._q) {
          a._q = norm([
            a.mensaje,
            a.audience,
            a.createdByEmail,
            a?.groupInfo?.actividad,
            a?.groupInfo?.destino,
            a?.groupInfo?.nombre,
          ].filter(Boolean).join(' '));
        }
      }
    }
    
    // 0) BUSCADOR (normalizado en _q)
    if (q) arr = arr.filter(a => a._q && a._q.includes(q));
    
    // 1) STAFF vs NO-STAFF (dataset base)
    if (!state.is){
      // COORDINADOR: solo mensajes dirigidos a él/ella
      arr = arr.filter(a =>
        a.audience==='coord' &&
        Array.isArray(a.forCoordIds) &&
        a.forCoordIds.includes(coordId)
      );
    } else {
      // STAFF: combinamos selector global + scope (OPERACIONES / DEL COORDINADOR(A))
      const scope = state.alertsUI.scope || 'ops';
    
      if (scope === 'ops'){
        // OPERACIONES: notas de itinerario (audience:'')
        arr = arr.filter(a => (a.audience || '') === '');
        if (!coordAll && coordEmail){
          // Global = Coord X → solo notas creadas por X
          arr = arr.filter(a => (a.createdByEmail || '') === coordEmail);
        }
      } else {
        // DEL COORDINADOR(A): mensajes enviados a coordinadores (audience:'coord')
        arr = arr.filter(a => (a.audience || '') === 'coord');
        if (!coordAll){
          // Global = Coord X → solo dirigidas a X
          arr = arr.filter(a => Array.isArray(a.forCoordIds) && a.forCoordIds.includes(coordId));
        }
      }
    }
    
    // 2) BADGE de NO LEÍDAS (según dataset ya filtrado por scope + global)
    const unreadCountForBadge = arr.reduce((n,a)=> n + (a.readBy?.[meUid] ? 0 : 1), 0);
    setAlertsBadge(unreadCountForBadge);
    
    // 3) ESTADO (NO LEÍDAS / LEÍDAS) — SIEMPRE PRIMERO “unread” por defecto
    if ((state.alertsUI.state||'unread') === 'unread'){
      arr = arr.filter(a => !a.readBy?.[meUid]);
    } else {
      arr = arr.filter(a =>  a.readBy?.[meUid]);
    }
    
        

    // ORDEN (fallback si falta fecha)
      arr.sort((a,b) => {
        const ta = a.createdAt ? a.createdAt.getTime() : 0;
        const tb = b.createdAt ? b.createdAt.getTime() : 0;
        return tb - ta; // SIEMPRE NUEVAS → ANTIGUAS
      });

    // DIBUJO
    if (!arr.length){
      list.innerHTML = '<div class="muted">SIN NOTIFICACIONES POR EL MOMENTO.</div>';
    } else {
      const frag = document.createDocumentFragment();
      arr.forEach(a => {
        const box = document.createElement('div');
        const unread = !a.readBy?.[meUid];
        box.className = 'act';
        const cuando = a.createdAt
          ? new Intl.DateTimeFormat('es-CL',{ dateStyle:'short', timeStyle:'short' }).format(a.createdAt).toUpperCase()
          : '—';

        // puntito si no leída
        const dot = unread ? '<span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:#10b981;margin-right:6px;vertical-align:middle"></span>' : '';

        box.innerHTML = `
          <div class="meta"><strong>${dot}${(a.mensaje||'').toUpperCase()}</strong></div>
          <div class="meta muted">FECHA: ${cuando}${a.audience ? ' · AUDIENCIA: '+a.audience.toUpperCase() : ''}${a.createdByEmail ? ' · POR: '+a.createdByEmail : ''}</div>
          ${a.groupInfo ? `<div class="meta">GRUPO: ${(a.groupInfo.nombre||'—').toString().toUpperCase()} · ACT: ${(a.groupInfo.actividad||'—').toString().toUpperCase()} · DEST: ${(a.groupInfo.destino||'—').toString().toUpperCase()}</div>` : ''}
          <div class="rowflex" style="gap:.4rem;margin-top:.35rem">
            <button class="btn sec btnMark">${unread ? 'MARCAR LEÍDA' : 'MARCAR NO LEÍDA'}</button>
          </div>
        `;

        // toggle leído
        box.querySelector('.btnMark').onclick = async () => {
          try{
            const path = doc(db,'alertas', a.id);
            const payload = {};
            if (unread){
              payload[`readBy.${meUid}`] = true;
            } else {
              // quitar marca (deleteField)
              payload[`readBy.${meUid}`] = deleteField();
            }
            await updateDoc(path, payload);
            // espejo local
            if (unread) (a.readBy ||= {})[meUid] = true;
            else if (a.readBy) delete a.readBy[meUid];
            renderAlertsPanel();
          } catch(e){
            console.error(e);
            showFlash('NO SE PUDO ACTUALIZAR LECTURA', 'err');
          }
        };

        frag.appendChild(box);
      });
      list.innerHTML = '';
      list.appendChild(frag);
    }

    meta.textContent =
      `MOSTRANDO ${arr.length} `;
  }

  // API pública
  window.renderGlobalAlertsV2 = async () => {
    ensureAlertsPanel();
    if (!state.alertsUI.inited){
      state.alertsUI.inited = true;
      resetAlertsCache();
      await fetchAlertsPage(true);
    } else {
      resetAlertsCache();
      await fetchAlertsPage(true);
    }
      // (defensa) OCULTAR PANELES LEGACY DE ALERTAS (cubre varias variantes)
      ['alerts','alertas','panel-alertas','alertasPanel','alertasWrap'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.style.display = 'none';
      });
      document.querySelectorAll('[data-section="alertas"], .alertas-wrap, .alertasTabs').forEach(n => {
        n.style.display = 'none';
      });
  };
})();

// ===== Helpers financieros por moneda (sin conversión) =====
function _safeNum(x){ const n = Number(x||0); return isFinite(n) ? n : 0; }

// Días inclusivos (ej: 1–5 = 5 días). Acepta 'YYYY-MM-DD' o Date.
function daysBetweenInclusive(a,b){
  const toD = v => v instanceof Date ? v : v?.toDate?.() || new Date(String(v));
  const d1 = toD(a), d2 = toD(b);
  if (isNaN(d1) || isNaN(d2)) return 0;
  const ONE = 24*60*60*1000;
  const z1 = new Date(d1.getFullYear(), d1.getMonth(), d1.getDate());
  const z2 = new Date(d2.getFullYear(), d2.getMonth(), d2.getDate());
  return Math.round((z2 - z1)/ONE) + 1;
}

// Carga GASTOS APROBADOS del grupo (colección estándar).
// Lee de: grupos/{id}/gastos  (fallback: finanzas_gastos/{id}/items si existiera)
// Verifica si existen gastos PENDIENTES (bloquea cierre)
window.renderFinanzas ??= async ()=>0;
window.setEstadoServicio ??= async ()=> showFlash('ESTADO ACTUALIZADO');
window.openActividadModal ??= async ()=>{};
window.staffResetInicio ??= async ()=>{};

/* ====== ARRANQUE ====== */
const btnCerrarSesion = document.getElementById('btnCerrarSesion');

if (btnCerrarSesion) {
  btnCerrarSesion.addEventListener('click', async () => {
    if (btnCerrarSesion.disabled) return;

    btnCerrarSesion.disabled = true;
    btnCerrarSesion.textContent = 'CERRANDO SESIÓN…';

    try {
      await signOut(auth);
    } catch (error) {
      console.error('[PORTAL] Error al cerrar sesión', error);
      btnCerrarSesion.disabled = false;
      btnCerrarSesion.textContent = 'CERRAR SESIÓN';
      alert('No se pudo cerrar la sesión. Intenta nuevamente.');
    }
  });
}

let rtControlPortal = null;
let rtDatosPendientes = null;
let rtGeneracionGrupo = 0;
function rtHayEdicionPortal(){
  const modal=document.getElementById('modalBack');
  if(modal && getComputedStyle(modal).display!=='none')return true;
  if(document.querySelector('dialog[open]'))return true;
  if(document.querySelector('.rtGuardarActividad:disabled'))return true;
  for(const x of document.querySelectorAll('.rtComentarioActividad,.rtAsistenciaActividad')){
    if(x.classList.contains('rtComentarioActividad') ? x.value.trim()!=='' : x.value!==x.defaultValue)return true;
  }
  const foco=document.activeElement;
  return !!(foco?.matches('textarea,input:not([type=button]):not([type=checkbox]):not([type=radio]):not([type=search])') && foco.value!==foco.defaultValue);
}
function rtAplicarDatosPendientes(){
  if(!rtDatosPendientes||rtHayEdicionPortal())return;
  const job=rtDatosPendientes;rtDatosPendientes=null;job();
}
onAuthStateChanged(auth, async (user) => {
  if (!user){ location.href='index.html'; return; }
  state.user = user;
  if(!rtControlPortal){
    rtControlPortal=instalarControlPortal({db,auth,hayEdicion:rtHayEdicionPortal});
    rtControlPortal.comenzarVersion();
    document.addEventListener('focusout',()=>setTimeout(rtAplicarDatosPendientes,150),true);
    setInterval(rtAplicarDatosPendientes,1500); // sin lecturas de red
  }
  state.is = STAFF_EMAILS.has((user.email||'').toLowerCase());

  const coords = await loadCoordinadores(); state.coordinadores = coords;

  // : SELECTOR CON "TODOS"
  if (state.is){ await showSelector(coords); }
  else {
    const mine = findCoordinadorForUser(coords, user);
    state.viewingCoordId = mine.id || 'self';
    await loadGruposForCoordinador(mine, user);
  }

   // BOTONES SOLO PARA STAFF (en NAV solo queda imprimir; crear alerta va en Alertas)
   const btnPrint = document.getElementById('btnPrintVch');
   // if (btnPrint){
     // btnPrint.style.display = state.is ? '' : 'none';
     // if (state.is) btnPrint.textContent = 'IMPRIMIR DESPACHO';
   // } 
   const legacyNewAlert = document.getElementById('btnNewAlert');
   if (legacyNewAlert) legacyNewAlert.style.display = 'none';

     // 🔽 crea hoja de impresión oculta
     ensurePrintDOM();

     // === Preferencias iniciales del panel de notificaciones ===
     state.alertsUI ||= {};
     state.alertsUI.state = 'unread'; // NO LEÍDAS por defecto
     state.alertsUI.scope = 'ops';    // OPERACIONES por defecto (notas de itinerario)

     // Fuerza panel de notificaciones contraído en cada carga
     try { localStorage.setItem('rt__alerts_fold','1'); } catch(_) {}

     // PANEL ALERTAS
     await window.renderGlobalAlertsV2();

      // matar cualquier timer viejo de versiones anteriores
      try { if (state.alertsTimer)     { clearInterval(state.alertsTimer);     state.alertsTimer = null; } } catch(_) {}
      try { if (window.rtAlertsTimer)  { clearInterval(window.rtAlertsTimer);  window.rtAlertsTimer  = null; } } catch(_) {}
      try { if (window.alertsTimer)    { clearInterval(window.alertsTimer);    window.alertsTimer    = null; } } catch(_) {}
      
      // AUTO-REFRESCO CADA 60S (solo alertas, sin reordenar paneles)
      if (!state.alertsTimer){
        state.alertsTimer = setInterval(window.renderGlobalAlertsV2, 3600000); // 60 min
        // opcional: espejo para legacy que miraba window.*
        window.rtAlertsTimer = state.alertsTimer;
      }
});

function obtenerFechaChile(
  fecha = new Date()
) {
  const partes =
    new Intl.DateTimeFormat(
      'en-CA',
      {
        timeZone:
          'America/Santiago',

        year: 'numeric',
        month: '2-digit',
        day: '2-digit'
      }
    ).formatToParts(fecha);

  const valores = {};

  partes.forEach(parte => {
    if (parte.type !== 'literal') {
      valores[parte.type] =
        parte.value;
    }
  });

  return {
    ano: Number(valores.year),
    mes: Number(valores.month),
    dia: Number(valores.day)
  };
}

function obtenerAnoViajeActivoChile(
  fecha = new Date()
) {
  const {
    ano,
    mes
  } = obtenerFechaChile(fecha);

  return mes >= 7
    ? ano
    : ano - 1;
}

function nombreOperativoGrupo(g) {
  return String(
    g?.aliasGrupo ||
    g?.nombreGrupo ||
    g?.grupoId ||
    g?.id ||
    ''
  ).trim();
}

function normalizarResumenCoordinadores(
  datos
) {
  const coordinadores =
    Array.isArray(datos?.coordinadores)
      ? datos.coordinadores
          .filter(
            coordinador =>
              coordinador &&
              typeof coordinador ===
                'object'
          )
          .map(coordinador => ({
            visibleEnPortal: coordinador.visibleEnPortal !== false,
            id: String(
              coordinador.id ||
              coordinador.coordinadorId ||
              ''
            ).trim(),

            nombre: String(
              coordinador.nombre ||
              ''
            ).trim(),

            email: String(
              coordinador.email ||
              coordinador.correo ||
              ''
            )
              .trim()
              .toLowerCase(),

            telefono: String(
              coordinador.telefono ||
              coordinador.fono ||
              coordinador.celular ||
              ''
            ).trim()
          }))
      : [];

  const coordinadorIds = [
    ...new Set([
      ...(Array.isArray(
        datos?.coordinadorIds
      )
        ? datos.coordinadorIds
        : []),

      ...(Array.isArray(
        datos?.coordinadoresIds
      )
        ? datos.coordinadoresIds
        : []),

      ...coordinadores.map(
        coordinador =>
          coordinador.id
      )
    ]
      .map(String)
      .filter(Boolean))
  ];

  const coordinadoresEmails = [
    ...new Set([
      ...(Array.isArray(
        datos?.coordinadoresEmails
      )
        ? datos.coordinadoresEmails
        : []),

      ...coordinadores.map(
        coordinador =>
          coordinador.email
      )
    ]
      .map(email =>
        String(email)
          .trim()
          .toLowerCase()
      )
      .filter(Boolean))
  ];

  return {
    coordinadores,
    coordinadorIds,
    coordinadoresIds:
      coordinadorIds,
    coordinadoresEmails
  };
}

function prepararGrupoDesdeResumen(
  docSnap
) {
  const datos =
    docSnap.data() || {};

  const grupoId = String(
    datos.grupoId ||
    docSnap.id
  ).trim();

  const numeroNegocio = String(
    datos.numeroNegocio ||
    ''
  ).trim();

  const coordinacion =
    normalizarResumenCoordinadores(
      datos
    );

  return {
    id: grupoId,
    grupoId,

    numeroNegocio,

    identificador: String(
      datos.identificador ||
      (
        numeroNegocio &&
        grupoId.startsWith(
          `${numeroNegocio}-`
        )
          ? grupoId.slice(
              numeroNegocio.length + 1
            )
          : ''
      )
    ).trim(),

    nombreGrupo: String(
      datos.nombreGrupo ||
      ''
    ).trim(),

    aliasGrupo: String(
      datos.aliasGrupo ||
      datos.nombreGrupo ||
      ''
    ).trim(),

    colegio: String(
      datos.colegio ||
      ''
    ).trim(),

    curso: String(
      datos.curso ||
      ''
    ).trim(),

    anoViaje: Number(
      datos.anoViaje ||
      0
    ),

    destino: String(
      datos.destino ||
      ''
    ).trim(),

    programa: String(
      datos.programa ||
      ''
    ).trim(),

    fechaInicio:
      toISO(datos.fechaInicio),

    fechaFin:
      toISO(datos.fechaFin),

    cantidadgrupo:
      Number(
        datos?.pax?.total ||
        0
      ),

    adultos:
      Number(
        datos?.pax?.adultos ||
        0
      ),

    estudiantes:
      Number(
        datos?.pax?.estudiantes ||
        0
      ),

    paxResumen:
      datos.pax || {},

    hotelesResumen:
      Array.isArray(datos.hoteles)
        ? datos.hoteles
        : [],

    vuelosResumen:
      Array.isArray(datos.vuelos)
        ? datos.vuelos
        : [],

    itinerario:
      normalizeItinerario(
        datos.itinerario || {}
      ),

    fechasItinerario:
      Array.isArray(
        datos.fechasItinerario
      )
        ? datos.fechasItinerario
        : [],

    ...coordinacion,

    _desdeResumen: true,
    _detalleCargado: false
  };
}

async function cargarResumenesAno(
  anoViaje,
  {
    force = false
  } = {}
) {
  const ano = Number(anoViaje);

  if (
    !force &&
    state.cache
      .resumenesPorAno
      .has(ano)
  ) {
    return state.cache
      .resumenesPorAno
      .get(ano);
  }

  const snapshot =
    await getDocs(
      query(
        collection(
          db,
          'operaciones_calendario_resumen'
        ),

        where(
          'anoViaje',
          '==',
          ano
        )
      )
    );

  const grupos =
    snapshot.docs.map(
      prepararGrupoDesdeResumen
    );

  state.cache
    .resumenesPorAno
    .set(
      ano,
      grupos
    );

  return grupos;
}

function viajeVisibleParaCoordinador(grupo, coordinador, user) {
  const id = String(coordinador?.id || '').trim();
  const correo = String(coordinador?.email || user?.email || '')
    .trim().toLowerCase();

  const asignaciones = grupo.coordinadores || [];
  const porId = asignaciones.find(item => id && item.id === id);
  if (porId) return porId.visibleEnPortal !== false;

  return !asignaciones.some(item =>
    correo && item.email === correo && item.visibleEnPortal === false
  );
}

function grupoPerteneceCoordinador(
  grupo,
  coordinador,
  user
) {
  if (
    coordinador?.id ===
    '__ALL__'
  ) {
    return true;
  }

  const coordinadorId =
    String(
      coordinador?.id ||
      ''
    ).trim();

  const email = String(
    coordinador?.email ||
    user?.email ||
    ''
  )
    .trim()
    .toLowerCase();

  const ids = new Set([
    ...(grupo.coordinadorIds || []),
    ...(grupo.coordinadoresIds || [])
  ].map(String));

  const emails = new Set(
    (grupo.coordinadoresEmails || [])
      .map(valor =>
        String(valor)
          .trim()
          .toLowerCase()
      )
  );

  return (
    (
      coordinadorId &&
      ids.has(coordinadorId)
    ) ||
    (
      email &&
      emails.has(email)
    )
  );
}

async function ensureGrupoDetalleLoaded(
  grupo
) {
  if (!grupo) {
    return grupo;
  }

  if (grupo._detalleCargado) {
    return grupo;
  }

  if (
    state.cache.gruposDetalle.has(
      grupo.id
    )
  ) {
    return state.cache
      .gruposDetalle
      .get(grupo.id);
  }

  try {
    const snapshot =
      await getDoc(
        doc(
          db,
          'grupos',
          grupo.id
        )
      );

    if (!snapshot.exists()) {
      grupo._detalleCargado = true;

      state.cache
        .gruposDetalle
        .set(
          grupo.id,
          grupo
        );

      return grupo;
    }

    const raw =
      snapshot.data() || {};

    const coordinadoresResumen =
      grupo.coordinadores || [];

    const idsResumen =
      grupo.coordinadorIds || [];

    const emailsResumen =
      grupo.coordinadoresEmails || [];

    const itinerarioResumen =
      grupo.itinerario || {};

    const fusionado = {
      ...grupo,
      ...raw,

      id: grupo.id,
      grupoId: grupo.id,

      aliasGrupo:
        grupo.aliasGrupo ||
        raw.aliasGrupo ||
        raw.nombreGrupo ||
        grupo.id,

      numeroNegocio: String(
        raw.numeroNegocio ||
        grupo.numeroNegocio ||
        ''
      ),

      identificador: String(
        raw.identificador ||
        grupo.identificador ||
        ''
      ),

      fechaInicio:
        toISO(
          raw.fechaInicio ||
          grupo.fechaInicio
        ),

      fechaFin:
        toISO(
          raw.fechaFin ||
          grupo.fechaFin
        ),

      itinerario:
        Object.prototype.hasOwnProperty.call(raw,'itinerario')
          ? normalizeItinerario(raw.itinerario || {})
          : itinerarioResumen,

      asistencias:
        raw.asistencias || {},

      serviciosEstado:
        raw.serviciosEstado || {},

      vouchersGestionGeneral: raw.vouchersGestionGeneral || {},

      coordinadores:
        coordinadoresResumen.length
          ? coordinadoresResumen
          : (
              Array.isArray(
                raw.coordinadores
              )
                ? raw.coordinadores
                : []
            ),

      coordinadorIds:
        idsResumen.length
          ? idsResumen
          : (
              Array.isArray(
                raw.coordinadorIds
              )
                ? raw.coordinadorIds
                : []
            ),

      coordinadoresIds:
        idsResumen.length
          ? idsResumen
          : (
              Array.isArray(
                raw.coordinadoresIds
              )
                ? raw.coordinadoresIds
                : []
            ),

      coordinadoresEmails:
        emailsResumen.length
          ? emailsResumen
          : (
              Array.isArray(
                raw.coordinadoresEmails
              )
                ? raw.coordinadoresEmails
                : []
            ),

      _desdeResumen: true,
      _detalleCargado: true
    };

    state.cache
      .gruposDetalle
      .set(
        grupo.id,
        fusionado
      );

    return fusionado;
  } catch (error) {
    console.error(
      '[COORDINADORES] No se pudo cargar detalle',
      {
        grupoId: grupo.id,
        error
      }
    );

    grupo._detalleCargado = true;
    return grupo;
  }
}

function reemplazarGrupoEnEstado(
  grupo
) {
  const reemplazar = lista => {
    if (!Array.isArray(lista)) {
      return;
    }

    const indice =
      lista.findIndex(
        item =>
          item?.id === grupo.id
      );

    if (indice >= 0) {
      lista[indice] = grupo;
    }
  };

  reemplazar(state.grupos);
  reemplazar(state.ordenados);
}

/* ====== CARGAS FIRESTORE ====== */
async function loadCoordinadores(){
  const snap = await getDocs(collection(db,'coordinadores'));
  const list=[]; snap.forEach(d=>{ const x=d.data()||{}; list.push({
    id:d.id, nombre:String(x.nombre||x.Nombre||x.coordinador||''), email:String(x.email||x.correo||x.mail||'').toLowerCase(), uid:String(x.uid||x.userId||'')
  });});
  list.sort((a,b)=> a.nombre.localeCompare(b.nombre,'es',{sensitivity:'base'}));
  const seen=new Set(), dedup=[];
  for(const c of list){ const k=(c.nombre+'|'+c.email).toLowerCase(); if(!seen.has(k)){ seen.add(k); dedup.push(c); } }
  return dedup;
}
function findCoordinadorForUser(coordinadores, user){
  const email=(user.email||'').toLowerCase(), uid=user.uid;
  let c = coordinadores.find(x=> x.email && x.email.toLowerCase()===email); if(c) return c;
  if (uid){ c=coordinadores.find(x=>x.uid && x.uid===uid); if(c) return c; }
  return { id:'self', nombre: user.displayName || email, email, uid };
}

/* ====== SELECTOR  (CON "TODOS") ====== */
async function showSelector(
  coordinadores
) {
  const anoActivo =
    obtenerAnoViajeActivoChile();

  const anos = [
    anoActivo - 1,
    anoActivo,
    anoActivo + 1,
    anoActivo + 2
  ];

  const bar = ensurePanel(
    'staffBar',

    `
      <div
        style="
          display:grid;
          grid-template-columns:
            minmax(0,2fr)
            minmax(150px,1fr);
          gap:.65rem;
          align-items:end
        "
      >
        <label>
          <span
            style="
              display:block;
              margin-bottom:6px;
              color:var(--muted)
            "
          >
            COORDINADOR(A):
          </span>

          <select id="coordSelect">
          </select>
        </label>

        <label>
          <span
            style="
              display:block;
              margin-bottom:6px;
              color:var(--muted)
            "
          >
            AÑO DE VIAJE:
          </span>

          <select id="coordAnoSelect">
          </select>
        </label>
      </div>
    `
  );

  const selectorCoord =
    bar.querySelector(
      '#coordSelect'
    );

  const selectorAno =
    bar.querySelector(
      '#coordAnoSelect'
    );

  selectorCoord.innerHTML = [
    '<option value="__ALL__">TODOS</option>',

    ...coordinadores.map(
      coordinador =>
        `
          <option
            value="${coordinador.id}"
          >
            ${(
              coordinador.nombre ||
              ''
            ).toUpperCase()}
            —
            ${(
              coordinador.email ||
              ''
            ).toUpperCase()}
          </option>
        `
    )
  ].join('');

  selectorAno.innerHTML =
    anos.map(
      ano =>
        `
          <option value="${ano}">
            ${ano}${
              ano === anoActivo
                ? ' · ACTIVO'
                : ''
            }
          </option>
        `
    ).join('');

  const coordinadorGuardado =
    localStorage.getItem(
      'rt__coord'
    );

  const anoGuardado = Number(
    localStorage.getItem(
      'rt__ano_viaje'
    )
  );

  selectorCoord.value =
    coordinadores.some(
      coordinador =>
        coordinador.id ===
        coordinadorGuardado
    ) ||
    coordinadorGuardado ===
      '__ALL__'
      ? coordinadorGuardado
      : '__ALL__';

  selectorAno.value = String(
    anos.includes(anoGuardado)
      ? anoGuardado
      : anoActivo
  );

  const obtenerCoordinador =
    () => {
      const id =
        selectorCoord.value ||
        '__ALL__';

      if (id === '__ALL__') {
        return {
          id: '__ALL__',
          nombre: 'TODOS',
          email: ''
        };
      }

      return (
        coordinadores.find(
          coordinador =>
            coordinador.id === id
        ) ||
        {
          id,
          nombre: '',
          email: ''
        }
      );
    };

  const recargar = async ({
    force = false
  } = {}) => {
    const coordinador =
      obtenerCoordinador();

    const ano = Number(
      selectorAno.value ||
      anoActivo
    );

    state.viewingCoordId =
      coordinador.id;

    state.coordinadorActual =
      coordinador;

    state.anoViajeActivo =
      ano;

    localStorage.setItem(
      'rt__coord',
      coordinador.id
    );

    localStorage.setItem(
      'rt__ano_viaje',
      String(ano)
    );

    if (force) {
      state.cache
        .resumenesPorAno
        .delete(ano);
    }

    await loadGruposForCoordinador(
      coordinador,
      state.user
    );

    await window
      .renderGlobalAlertsV2();
  };

  selectorCoord.onchange =
    () => recargar();

  selectorAno.onchange =
    () => recargar();

  await recargar();
}

/* ====== GRUPOS PARA EL COORDINADOR EN CONTEXTO (O "TODOS") ====== */
async function loadGruposForCoordinador(
  coord,
  user
) {
  const cont =
    document.getElementById(
      'grupos'
    );

  if (cont) {
    cont.textContent =
      'CARGANDO GRUPOS…';
  }

  const anoViaje = Number(
    state.anoViajeActivo ||
    obtenerAnoViajeActivoChile()
  );

  state.anoViajeActivo =
    anoViaje;

  state.coordinadorActual =
    coord || null;

  let resumenes = [];

  try {
    resumenes =
      await cargarResumenesAno(
        anoViaje
      );
  } catch (error) {
    console.error(
      '[COORDINADORES] Error leyendo resumen',
      error
    );

    if (cont) {
      cont.innerHTML =
        `
          <div class="muted">
            NO SE PUDO CARGAR EL
            RESUMEN OPERATIVO.
          </div>
        `;
    }

    return;
  }

  const isAll =
    coord?.id === '__ALL__';

  const wanted = isAll
    ? resumenes.slice()
    : resumenes.filter(grupo =>
        grupoPerteneceCoordinador(grupo, coord, user) &&
        viajeVisibleParaCoordinador(grupo, coord, user)
      );

  const hoy =
    obtenerFechaChile();

  const hoyISO = [
    hoy.ano,
    String(hoy.mes)
      .padStart(2, '0'),
    String(hoy.dia)
      .padStart(2, '0')
  ].join('-');

  state.grupos =
    wanted;
  
  state.ordenados =
    wanted
      .slice()
      .sort(
        (a, b) => {
          const inicioA =
            toISO(
              a.fechaInicio
            ) ||
            "9999-12-31";
  
          const inicioB =
            toISO(
              b.fechaInicio
            ) ||
            "9999-12-31";
  
          const porInicio =
            inicioA.localeCompare(
              inicioB
            );
  
          if (porInicio !== 0) {
            return porInicio;
          }
  
          return String(
            a.numeroNegocio ||
            a.id ||
            ""
          ).localeCompare(
            String(
              b.numeroNegocio ||
              b.id ||
              ""
            ),
            "es",
            {
              numeric:
                true
            }
          );
        }
      );

  state.filter = {
    type: 'all',
    value: null
  };

  state.groupQ = '';

  renderStatsFiltered();

  if (!state.ordenados.length) {
    state.idx = 0;

    if (cont) {
      cont.innerHTML = `
        <p class="muted">No hay viajes visibles para el año ${anoViaje}.</p>
        <button class="btn sec" type="button" id="rtAbrirPerfilSinViajes">
          MI PERFIL
        </button>
        <div class="rtPerfilPanel" id="rtPerfilSinViajes"></div>
      `;

      agregarBotonFondosPersonales(cont);
      const panel = cont.querySelector('#rtPerfilSinViajes');
      cont.querySelector('#rtAbrirPerfilSinViajes').onclick = () =>
        renderPerfilPortal(panel);
    }

    return;
  }

  const {
    g: qsG,
    f: qsF
  } = parseQS();

  let idx =
    getIndiceProximoViaje(
      state.ordenados
    );
  
  if (qsG) {
    const byNum =
      state.ordenados.findIndex(
        grupo =>
          String(
            grupo.numeroNegocio
          ) ===
          qsG
      );
  
    const byId =
      state.ordenados.findIndex(
        grupo =>
          String(
            grupo.id
          ) ===
          qsG
      );
  
    if (byNum >= 0) {
      idx = byNum;
    } else if (byId >= 0) {
      idx = byId;
    }
  }
  state.idx =
    Math.max(
      0,
      Math.min(
        idx,
        state.ordenados.length - 1
      )
    );
  
  // El selector se construye después de conocer
  // el índice definitivo.
  renderNavBar();
  
  let target =
    state.ordenados[
      state.idx
    ];

  target =
    await ensureGrupoDetalleLoaded(
      target
    );

  reemplazarGrupoEnEstado(target);

  await ensureItinerarioLoaded(
    target
  );

  await renderOneGroup(
    target,
    qsF
  );
}

/* ====== NORMALIZADOR DE ITINERARIO (multiesquema, robusto) ====== */
function normalizeItinerario(raw){
  if (!raw) return {};

  // A) Array plano de actividades con .fecha → agrupar por fecha
  if (Array.isArray(raw)){
    const map = {};
    for (const item of raw){
      const f = toISO(item && item.fecha);
      if (!f || !item || typeof item !== 'object') continue;
      (map[f] ||= []).push({ ...item });
    }
    return map;
  }

  // B) Objeto { 'YYYY-MM-DD': [...] }  (OK)
  // C) Objeto { 'YYYY-MM-DD': { items | actividades | acts: [...] } }
  // D) Objeto { 'YYYY-MM-DD': { '0':act, '1':act, ... } }  ← NUEVO
  // E) Objeto { 'YYYY-MM-DD': { <timeId>: actividad } }
  if (raw && typeof raw === 'object'){
    const out = {};
    for (const [k,v] of Object.entries(raw)){
      const f = toISO(k);
      if (!f) continue;

      let arr = [];
      if (Array.isArray(v)){
        arr = v;
      } else if (v && typeof v === 'object'){
        if (Array.isArray(v.items))        arr = v.items;
        else if (Array.isArray(v.actividades)) arr = v.actividades;
        else if (Array.isArray(v.acts))    arr = v.acts;
        else {
          const keys = Object.keys(v);

          // D) objeto indexado tipo {"0":{...},"1":{...}} → ordénalo y pásalo a array
          if (keys.length && keys.every(x => /^\d+$/.test(x))){
            arr = keys.sort((a,b)=>Number(a)-Number(b)).map(i => v[i]).filter(x => x && typeof x==='object');
          } else {
            // E) mapa { timeId: actividad } si parecen actividades
            const vals = Object.values(v).filter(x => x && typeof x==='object');
            if (vals.some(x => x.actividad || x.horaInicio || x.horaFin)) arr = vals;
          }
        }
      }

      if (Array.isArray(arr) && arr.length){
        // Sanitiza: sólo objetos
        out[f] = arr.filter(x => x && typeof x==='object').map(x => ({ ...x }));
      }
    }
    return out;
  }

  return {};
}

/* ====== ITINERARIO: carga desde subcolección (compat) ====== */
async function loadItinerarioFromSubcollections(grupoId){
  const map = {};
  try{
    const coll = collection(db, 'grupos', grupoId, 'itinerario');
    const ds   = await getDocs(coll);
    for (const d of ds.docs){
      const iso = toISO(d.id);
      if (!iso) continue;
      const x = d.data() || {};

      // Prioriza arrays directos
      let items = null;
      if (Array.isArray(x.items))        items = x.items;
      else if (Array.isArray(x.actividades)) items = x.actividades;
      else if (Array.isArray(x.acts))    items = x.acts;

      // Si no hay arrays directos, intenta subcolección "items"
      if (!items){
        try{
          const sub = await getDocs(collection(db,'grupos',grupoId,'itinerario',d.id,'items'));
          const arr = [];
          sub.forEach(i => arr.push({ id:i.id, ...(i.data()||{}) }));
          if (arr.length) items = arr;
        }catch(_){}
      }

      // Si tampoco, convierte objeto {timeId:{...}}
      if (!items && x && typeof x === 'object'){
        const vals = Object.values(x).filter(z => z && typeof z === 'object');
        if (vals.some(z => z.actividad || z.horaInicio || z.horaFin)) items = vals;
      }

      if (Array.isArray(items) && items.length) map[iso] = items;
    }
  }catch(e){ console.warn('loadItinerarioFromSubcollections', e); }
  return map;
}

// Garantiza que el grupo tenga itinerario (si no viene en el doc, lo carga desde la subcolección)
async function ensureItinerarioLoaded(grupo){
  try{
    if (grupo && grupo.itinerario && Object.keys(grupo.itinerario).length) return grupo;
    const map = await loadItinerarioFromSubcollections(grupo.id);
    if (map && Object.keys(map).length){
      grupo.itinerario = map;
    }
  }catch(_){}
  return grupo;
}

/* ====== STATS ====== */
function getFilteredList(){ const base=state.ordenados.slice();
  const dest = (state.filter.type==='dest' && state.filter.value) ? state.filter.value : null;
  return dest ? base.filter(g=> String(g.destino||'')===dest) : base;
}
function renderStatsFiltered(){ renderStats(getFilteredList()); }
function renderStats(list){
  const p = ensurePanel('statsPanel');
  if (!list.length){
    p.innerHTML = '<div class="muted">SIN VIAJES ASIGNADOS.</div>';
    return;
  }

  const n        = list.length;
  const minIni   = list.map(g=>g.fechaInicio).filter(Boolean).sort()[0] || '';
  const maxFin   = list.map(g=>g.fechaFin).filter(Boolean).sort().slice(-1)[0] || '';
  const totalDias= list.reduce((s,g)=> s + daysInclusive(g.fechaInicio,g.fechaFin), 0);
  const paxTot   = list.reduce((s,g)=> s + paxOf(g), 0);
  const destinos = [...new Set(list.map(g=>String(g.destino||'')).filter(Boolean))]
                    .map(x=>x.toUpperCase());

  p.innerHTML = `
    <div class="stats-wrap">
      <div><strong><h4>DESPACHO</h4></strong></span></div>    
      <div class="meta-line meta">
        <span class="item nowrap">N° VIAJES: <strong>${n}</strong></span>
        <span class="item nowrap">DÍAS EN VIAJE: <strong>${totalDias}</strong></span>
        <span class="item">RANGO DE FECHAS: <strong>${minIni?dmy(minIni):'—'} — ${maxFin?dmy(maxFin):'—'}</strong></span>
        <span class="item">DESTINOS: <strong>${destinos.length?destinos.join(' · '):'—'}</strong></span>
      </div>
    </div>`;
}

/* ====== NAV ====== */
function renderNavBar(){
  // Crea el panel si no existe y sólo inyecta el HTML base una vez
  const p = ensurePanel('navPanel');
  if (!p.innerHTML.trim()) {
    p.innerHTML = `
      <div class="rowflex" style="gap:.5rem;align-items:center;flex-wrap:wrap">
        <button id="btnPrev" class="btn sec">◀</button>
        <select id="allTrips" style="flex:1;min-width:260px"></select>
        <button id="btnNext" class="btn sec">▶</button>
        <button id="btnPrintVch" class="btn sec">IMPRIMIR DESPACHO</button>
      </div>`;
  }

  const sel = p.querySelector('#allTrips');
  sel.textContent = '';

  // FILTRO TODOS (sólo UI del select de viajes)
  const ogFiltro = document.createElement('optgroup'); ogFiltro.label = 'FILTRO';
  ogFiltro.appendChild(new Option('TODOS','all')); sel.appendChild(ogFiltro);

  // VIAJES
  const ogTrips = document.createElement('optgroup'); ogTrips.label = 'VIAJES';
  state.ordenados.forEach((g,i)=>{
    const name=(nombreOperativoGrupo(g));
    const code=(g.numeroNegocio||'')+(g.identificador?('-'+g.identificador):'');
    const opt=new Option(`${(g.destino||'').toUpperCase()} · ${(name||'').toUpperCase()} (${code}) | IDA: ${dmy(g.fechaInicio||'')}  VUELTA: ${dmy(g.fechaFin||'')}`, `trip:${i}`);
    ogTrips.appendChild(opt);
  });
  sel.appendChild(ogTrips);
  sel.value = `trip:${state.idx}`;

  p.querySelector('#btnPrev').onclick = async ()=>{
    const list=getFilteredList(); if(!list.length) return;
    const cur=state.ordenados[state.idx]?.id; const j=list.findIndex(g=>g.id===cur);
    const j2=Math.max(0,j-1), targetId=list[j2].id;
    state.idx=state.ordenados.findIndex(g=>g.id===targetId);
    await renderOneGroup(state.ordenados[state.idx]); sel.value=`trip:${state.idx}`;
  };
  p.querySelector('#btnNext').onclick = async ()=>{
    const list=getFilteredList(); if(!list.length) return;
    const cur=state.ordenados[state.idx]?.id; const j=list.findIndex(g=>g.id===cur);
    const j2=Math.min(list.length-1,j+1), targetId=list[j2].id;
    state.idx=state.ordenados.findIndex(g=>g.id===targetId);
    await renderOneGroup(state.ordenados[state.idx]); sel.value=`trip:${state.idx}`;
  };
  sel.onchange = async ()=>{
    const v=sel.value||'';
    if(v==='all'){ state.filter={type:'all',value:null}; renderStatsFiltered(); sel.value=`trip:${state.idx}`; }
    else if(v.startsWith('trip:')){ state.idx=Number(v.slice(5))||0; await renderOneGroup(state.ordenados[state.idx]); }
  };

  // Botón imprimir sólo visible a STAFF
  if (state.is){
    const btn = document.getElementById('btnPrintVch');
    if (btn){
      btn.textContent = 'IMPRIMIR DESPACHO';
      btn.onclick = async () => {
        try{
          const g = state.ordenados[state.idx];
          await preparePrintForGroup(g);   // deja listo #print-block
          window.print();
        }catch(e){
          console.error('[PRINT] error', e);
          alert('No se pudo preparar el despacho para imprimir.');
        }
      };
    }
  } else {
    const btn = document.getElementById('btnPrintVch');
    if (btn) btn.style.display = 'none';
  }
}

// ====== ACTA DE CIERRE DE FINANZAS (usa un snapshot) ======
async function preparePrintActaFinanzas(g, snap){
  // Reutilizamos la misma hoja oculta de impresión
  ensurePrintDOM();

  const $doc   = document.getElementById('print-block');
  const $title = document.getElementById('ph-title');
  const $grp   = document.getElementById('ph-grupo');
  const $m1    = document.getElementById('ph-meta1');
  const $m2    = document.getElementById('ph-meta2');
  const $fech  = document.getElementById('ph-fechas');
  const $pax   = document.getElementById('ph-pax');

  const norm = s => String(s||'').trim().toUpperCase();
  const dmySafe = v => {
    try{
      if (!v) return '';
      const d = (v instanceof Date) ? v : new Date(v);
      return isNaN(d)
        ? String(v).toUpperCase()
        : d.toLocaleDateString('es-CL').toUpperCase();
    }catch{
      return String(v||'').toUpperCase();
    }
  };
  const fmtMon = v => {
    const n = Number(v||0);
    if (!isFinite(n)) return String(v||'');
    return n.toLocaleString('es-CL',{ minimumFractionDigits: 0 });
  };

  const s = snap || {};
  const resumen    = s.resumen || {};
  const saldos     = resumen.saldos || {};
  const totAb      = resumen.totalesAbonos || {};
  const totGas     = resumen.totalesGastos || {};
  const cierrePrev = s.cierrePrevio || {};

  const nn    = s.numeroNegocio ?? g.numeroNegocio ?? '';
  const ident = s.identificador ?? g.identificador ?? '';
  const code  = nn + (ident ? '-' + ident : '');
  const nombre = s.nombreGrupo
    || g.nombreGrupo
    || g.aliasGrupo
    || code
    || g.id
    || '';

  const destino    = s.destino || g.destino || '';
  const anoViaje   = s.anoViaje || g.anoViaje || '';
  const coordName  = g.coordinadorNombre || g.coordinador || '';
  const programa   = g.programa || '';
  const rangoViaje = `${dmySafe(g.fechaInicio||'')} — ${dmySafe(g.fechaFin||'')}`;

  // Encabezado HTML del acta (bloque arriba del PRE)
  if ($title) $title.textContent = 'ACTA DE CIERRE FINANCIERO';
  if ($grp)   $grp.textContent   = `GRUPO: ${norm(nombre)} (${code || 'SIN CÓDIGO'})`;
  if ($m1)    $m1.textContent    = `DESTINO: ${norm(destino || '')}`;
  if ($m2)    $m2.textContent    = `SNAPSHOT POR: ${norm(s.createdBy || '')} · MOTIVO: ${norm(s.motivo || 'MANUAL')}`;
  if ($fech){
    let fechaSnap = '';
    try{
      const raw = s.createdAt?.toDate ? s.createdAt.toDate() : s.createdAt;
      if (raw) fechaSnap = dmySafe(raw);
    }catch{}
    $fech.textContent = `FECHA SNAPSHOT: ${fechaSnap || '—'}`;
  }

  if ($pax){
    let plan = null, real = null;
    try{
      if (typeof paxOf === 'function')     plan = paxOf(g);
      if (typeof paxRealOf === 'function') real = paxRealOf(g);
    }catch{}
    let txt = 'PAX: ';
    if (plan!=null && real!=null && plan!==real){
      txt += `${plan} → ${real}`;
    }else if (real!=null){
      txt += `${real}`;
    }else if (plan!=null){
      txt += `${plan}`;
    }else{
      txt += '—';
    }
    $pax.textContent = txt;
  }

  const lines = [];

  // ────────────────────────────────
  // Título
  // ────────────────────────────────
  lines.push('ACTA DE CIERRE FINANCIERO');
  lines.push('');

  // 0) Datos generales del grupo
  lines.push('0) DATOS GENERALES DEL GRUPO');
  lines.push(`   - GRUPO: ${norm(nombre)} (${code || 'SIN CÓDIGO'})`);
  if (coordName) lines.push(`   - COORDINADOR/A PRINCIPAL: ${norm(coordName)}`);
  if (destino)   lines.push(`   - DESTINO: ${norm(destino)}`);
  if (programa)  lines.push(`   - PROGRAMA: ${norm(programa)}`);
  if (anoViaje)  lines.push(`   - AÑO DE VIAJE: ${anoViaje}`);
  if (rangoViaje.trim()) lines.push(`   - FECHAS DE VIAJE: ${rangoViaje}`);
  lines.push('');

  // 1) Resumen por moneda
  lines.push('1) RESUMEN POR MONEDA');
  const monedas = new Set([
    ...Object.keys(totAb || {}),
    ...Object.keys(totGas || {}),
    ...Object.keys(saldos || {})
  ]);
  if (monedas.size){
    monedas.forEach(mon=>{
      const m  = String(mon||'CLP').toUpperCase();
      const ab = totAb[m]  ?? totAb[mon]  ?? 0;
      const ga = totGas[m] ?? totGas[mon] ?? 0;
      const sd = saldos[m] ?? saldos[mon] ?? 0;
      lines.push(
        `   - ${m}: ABONOS ${fmtMon(ab)} · GASTOS ${fmtMon(ga)} · SALDO ${fmtMon(sd)}`
      );
    });
  }else{
    lines.push('   (sin totales registrados)');
  }

  // 2) Detalle de abonos
  lines.push('');
  lines.push('2) DETALLE DE ABONOS');
  if (Array.isArray(s.abonos) && s.abonos.length){
    s.abonos.forEach(a=>{
      const f   = a.fecha ? dmySafe(a.fecha) : 'S/F';
      const mon = String(a.moneda||'CLP').toUpperCase();
      const v   = fmtMon(a.valor);
      const medio  = norm(a.medio || '');
      const asunto = (a.asunto || '').toString().toUpperCase();
      const parts = [`${f}`, `${mon} ${v}`];
      if (medio)  parts.push(medio);
      if (asunto) parts.push(asunto);
      lines.push('   - ' + parts.join(' · '));
    });
  }else{
    lines.push('   (sin abonos registrados)');
  }

  // 3) Detalle de gastos aprobados
  lines.push('');
  lines.push('3) DETALLE DE GASTOS APROBADOS');
  if (Array.isArray(s.gastosAprobados) && s.gastosAprobados.length){
    s.gastosAprobados.forEach(x=>{
      const f   = x.fecha ? dmySafe(x.fecha) : 'S/F';
      const mon = String(x.moneda||'CLP').toUpperCase();
      const v   = fmtMon(x.valor);
      const prov = (x.proveedor || '').toString().toUpperCase();
      const act  = (x.actividad || '').toString().toUpperCase();
      const asu  = (x.asunto || '').toString().toUpperCase();
      const parts = [`${f}`, `${mon} ${v}`];
      if (prov) parts.push(prov);
      if (act)  parts.push(act);
      if (asu)  parts.push(asu);
      lines.push('   - ' + parts.join(' · '));
    });
  }else{
    lines.push('   (sin gastos aprobados)');
  }

  // 4) Respaldos cargados
  lines.push('');
  lines.push('4) RESPALDOS CARGADOS');
  const t = cierrePrev.transfer || {};
  const c = cierrePrev.cashUsd || {};
  const b = cierrePrev.boleta  || {};
  if (t.comprobanteUrl) lines.push('   - COMPROBANTE TRANSFERENCIA: ' + t.comprobanteUrl);
  if (c.comprobanteUrl) lines.push('   - CONSTANCIA EFECTIVO USD: ' + c.comprobanteUrl);
  if (b.url)            lines.push('   - BOLETA: ' + b.url);
  if (!t.comprobanteUrl && !c.comprobanteUrl && !b.url){
    lines.push('   (sin URLs de respaldo registradas en este snapshot)');
  }

  // 5) Firmas / observaciones
  lines.push('');
  lines.push('5) OBSERVACIONES / FIRMAS INTERNAS');
  lines.push('   _________________________________');
  lines.push('   _________________________________');
  lines.push('   _________________________________');

  // 6) Resumen logístico del viaje (hoteles + vuelos + resumen de itinerario)
  lines.push('');
  lines.push('6) RESUMEN LOGÍSTICO DEL VIAJE');

  // 6.a) Hoteles
  try{
    const hoteles = await loadHotelesInfo(g);
    if (Array.isArray(hoteles) && hoteles.length){
      lines.push('   · HOTELES ASIGNADOS:');
      hoteles.forEach(h=>{
        const nombreHotel = norm(h.hotelNombre || (h.hotel && h.hotel.nombre) || '');
        const ci = dmySafe(h.checkIn || h.fechaCheckIn || h.fechaIngreso || '');
        const co = dmySafe(h.checkOut || h.fechaCheckOut || h.fechaSalida || '');
        const noches = (h.noches!=='' && h.noches!=null) ? ` · ${h.noches} NOCHES` : '';
        const ciudad = norm(h.ciudad || h.ciudadHotel || '');
        let linea = `     - ${nombreHotel}`;
        const rangoH = [ci, co].filter(Boolean).join(' — ');
        if (rangoH) linea += ` · ${rangoH}`;
        if (noches) linea += noches;
        if (ciudad) linea += ` · ${ciudad}`;
        lines.push(linea);
      });
    }else{
      lines.push('   · HOTELES ASIGNADOS: SIN REGISTROS.');
    }
  }catch(e){
    console.warn('preparePrintActaFinanzas: error al cargar hoteles', e);
    lines.push('   · HOTELES ASIGNADOS: error al cargar información.');
  }

  // 6.b) Vuelos
  try{
    const vuelos = await loadVuelosInfo(g);
    if (Array.isArray(vuelos) && vuelos.length){
      lines.push('   · VUELOS ASIGNADOS:');
      vuelos.forEach(v=>{
        const f = v.fecha || v.fechaISO || v.fechaVuelo || null;
        const fTxt = f ? dmySafe(f) : '';
        const tramo = [v.origen, v.destino].filter(Boolean).join(' → ');
        const vueloCod = v.codigo || v.vuelo || v.codVuelo || '';
        const aerolinea = v.aerolinea || v.compania || v.linea || '';
        let linea = '     - ';
        if (fTxt) linea += fTxt + ' · ';
        if (tramo) linea += tramo + ' · ';
        if (aerolinea) linea += aerolinea + ' ';
        if (vueloCod) linea += vueloCod;
        lines.push(linea.trim());
      });
    }else{
      lines.push('   · VUELOS ASIGNADOS: SIN REGISTROS.');
    }
  }catch(e){
    console.warn('preparePrintActaFinanzas: error al cargar vuelos', e);
    lines.push('   · VUELOS ASIGNADOS: error al cargar información.');
  }

  // 6.c) Itinerario (detalle por día y actividad)
  try{
    const gIt = await ensureItinerarioLoaded(g);
    const it = (gIt && gIt.itinerario) || {};
    const fechas = Object.keys(it || {}).sort();

    if (fechas.length){
      lines.push('   · ITINERARIO (DETALLE POR DÍA):');
      fechas.forEach(fechaISO=>{
        let acts = it[fechaISO];
        if (!acts) return;

        if (Array.isArray(acts)){
          // ok
        }else if (Array.isArray(acts.items)){
          acts = acts.items;
        }else if (Array.isArray(acts.actividades)){
          acts = acts.actividades;
        }else if (Array.isArray(acts.acts)){
          acts = acts.acts;
        }else{
          return;
        }

        if (!acts.length) return;

        const fTxt = dmySafe(fechaISO);
        // encabezado del día
        lines.push(`     - ${fTxt}:`);

        // TODAS las actividades de ese día, una por línea
        acts.slice().sort(compararHorarioItinerario).forEach(a=>{
          const h = horarioItinerario(a);
          const nom = a.actividad || a.nombre || a.titulo || '';
          const prov = (a.proveedor || a.proveedorNombre || a.provNombre || '');
          let linea = '       · ';
          if (h)   linea += `${h} `;
          if (nom) linea += nom.toString().toUpperCase();
          if (prov) linea += ` · ${prov.toString().toUpperCase()}`;
          lines.push(linea);
        });
      });
    }else{
      lines.push('   · ITINERARIO: SIN ACTIVIDADES REGISTRADAS.');
    }
  }catch(e){
    console.warn('preparePrintActaFinanzas: error al cargar itinerario', e);
    lines.push('   · ITINERARIO: error al cargar información.');
  }


  // 7) Actividades y bitácora detallada
  lines.push('');
  lines.push('7) ACTIVIDADES Y BITÁCORA DE COORDINACIÓN');

  try{
    // Itinerario normalizado para recorrer fechas y actos
    const gIt = await ensureItinerarioLoaded(g);
    const normIt = normalizeItinerario((gIt && gIt.itinerario) || g.itinerario || {});
    const fechas = Object.keys(normIt || {}).sort();

    if (!fechas.length){
      lines.push('   (sin itinerario cargado)');
    }else{
      for (const fechaISO of fechas){
        const acts = normIt[fechaISO] || [];
        if (!Array.isArray(acts) || !acts.length) continue;

        const fechaLabel = dmySafe(fechaISO) || fechaISO;
        lines.push(`   • ${fechaLabel}`);

        for (const a of acts.slice().sort(compararHorarioItinerario)){
          const actName = (a.actividad || a.nombre || a.titulo || '').toString().toUpperCase();
          const hora = horarioItinerario(a);
          const prov    = (a.proveedor || a.proveedorNombre || a.provNombre || '').toString().toUpperCase();

          const headParts = [];
          if (hora)    headParts.push(hora);
          if (actName) headParts.push(actName);
          if (prov)    headParts.push(prov);
          lines.push('      - ' + headParts.join(' · '));

          const actKey = slugActKey(a);
          if (!actKey){
            lines.push('           · (sin clave de actividad para bitácora)');
            continue;
          }

          try{
            const coll = collection(db,'grupos', g.id, 'bitacora', actKey, fechaISO);
            const qs = await getDocs(coll);

            if (qs.empty){
              lines.push('           · (sin notas de bitácora)');
            }else{
              const notas = [];
              qs.forEach(d=>{
                const x = d.data() || {};
                notas.push(x);
              });

              // Ordena por timestamp si existe
              notas.sort((a,b)=>{
                const ta = a.ts?.seconds || a.ts?.toMillis?.() || 0;
                const tb = b.ts?.seconds || b.ts?.toMillis?.() || 0;
                return ta - tb;
              });

              notas.forEach(note=>{
                const quien = String(note.byEmail || note.byUid || 'USUARIO').toUpperCase();
                let cuandoTxt = '';
                try{
                  const tv = note.ts?.seconds
                    ? new Date(note.ts.seconds*1000)
                    : (note.ts?.toDate ? note.ts.toDate() : null);
                  if (tv) cuandoTxt = tv.toLocaleString('es-CL').toUpperCase();
                }catch{}
                const txt = String(note.texto || note.text || '').trim().toUpperCase();
                if (!txt) return;

                let linea = `           · ${txt} — ${quien}`;
                if (cuandoTxt) linea += ` · ${cuandoTxt}`;
                lines.push(linea);
              });
            }
          }catch(eBit){
            console.error('[ACTA] Error cargando bitácora', {grupoId:g.id, fechaISO, actKey, e:eBit});
            lines.push('           · (no se pudo cargar la bitácora)');
          }
        }
      }
    }
  }catch(e){
    console.error('[ACTA] Error al preparar sección de actividades/bitácora', e);
    lines.push('   (no se pudo cargar el itinerario / bitácora)');
  }

  // OJO: acá va '\n' (salto real), no '\\n'
  if ($doc) $doc.textContent = lines.join('\n');
}

const URL_SEGUIMIENTO_ENCUESTA =
  "https://obtenergestionencuestaviaje-r3llfis4wa-tl.a.run.app";

function escapePortalHTML(
  value = ""
) {
  return String(
    value ?? ""
  )
    .replace(
      /&/g,
      "&amp;"
    )
    .replace(
      /</g,
      "&lt;"
    )
    .replace(
      />/g,
      "&gt;"
    )
    .replace(
      /"/g,
      "&quot;"
    )
    .replace(
      /'/g,
      "&#039;"
    );
}

function fechaHoraPortal(
  value
) {
  if (!value) {
    return "—";
  }

  try {
    const fecha =
      new Date(value);

    if (
      Number.isNaN(
        fecha.getTime()
      )
    ) {
      return "—";
    }

    return fecha
      .toLocaleString(
        "es-CL",
        {
          dateStyle:
            "short",

          timeStyle:
            "short",

          hour12:
            false
        }
      )
      .toUpperCase();
  } catch (_) {
    return "—";
  }
}

function etiquetaTipoPasajero(
  value = ""
) {
  const tipo =
    norm(value);

  if (
    tipo.includes(
      "profesor"
    )
  ) {
    return "PROFESOR/A";
  }

  if (
    tipo.includes(
      "adult"
    )
  ) {
    return "ADULTO ACOMPAÑANTE";
  }

  return "ESTUDIANTE";
}

async function postSeguimientoEncuesta(
  grupoDocId, modo = "seguimiento_coordinador"
) {
  const user =
    auth.currentUser;

  if (!user) {
    throw new Error(
      "SESIÓN NO DISPONIBLE"
    );
  }

  const token =
    await user.getIdToken();

  const response =
    await fetch(
      URL_SEGUIMIENTO_ENCUESTA,
      {
        method:
          "POST",

        headers: {
          "Content-Type":
            "application/json",

          Authorization:
            `Bearer ${token}`
        },

        body:
          JSON.stringify({
            modo,
        
            grupoDocId
          }),

        cache:
          "no-store"
      }
    );

  const data =
    await response
      .json()
      .catch(
        () => ({})
      );

  if (
    !response.ok ||
    data.ok !== true
  ) {
    throw new Error(
      data.message ||
      "NO SE PUDO CARGAR LA ENCUESTA"
    );
  }

  return data;
}

async function renderAccesoNFC(
  g,
  pane,
  {
    force = false
  } = {}
) {
  if (!g || !pane) {
    return;
  }

  pane.innerHTML = `
    <div class="act">
      <h4>NFC / PULSERAS</h4>

      <div class="muted">
        CARGANDO DATOS DE ACCESO…
      </div>
    </div>
  `;

  try {
    const grupoVentas =
      await buscarGrupoVentasParaNomina(
        g,
        {
          force
        }
      );

    if (!grupoVentas) {
      throw new Error(
        "NO SE ENCONTRÓ EL GRUPO CORRESPONDIENTE EN VENTAS."
      );
    }

    const usuario =
      String(
        grupoVentas.idGrupo ||
        grupoVentas.id ||
        ""
      )
        .trim()
        .replace(
          /\D/g,
          ""
        );

    const claveRaw =
      grupoVentas.numeroNegocio ??
      grupoVentas.negocio_id ??
      g.numeroNegocio ??
      "";

    const clave =
      Array.isArray(
        claveRaw
      )
        ? claveRaw
            .map(
              value =>
                String(
                  value
                ).trim()
            )
            .filter(Boolean)
            .join(" ")
        : String(
            claveRaw
          ).trim();

    const grupoNombre =
      nombreOperativoGrupo(g) ||
      g.nombreGrupo ||
      g.aliasGrupo ||
      "";

    if (!usuario) {
      throw new Error(
        "EL GRUPO NO TIENE UN ID DE ACCESO VÁLIDO."
      );
    }

    if (!clave) {
      throw new Error(
        "EL GRUPO NO TIENE NÚMERO DE NEGOCIO."
      );
    }

    const mensaje =
      construirMensajeAccesoNFC({
        grupoNombre:
          String(
            grupoNombre
          ).toUpperCase(),

        usuario,

        clave
      });

    pane.innerHTML = `
      <div class="act">
        <h4>
          LECTOR DE PULSERAS NFC
        </h4>

        <div class="meta">
          ACCESO AL SISTEMA DE FICHAS MÉDICAS
          Y CONTROL DE ASISTENCIA.
        </div>

        <div
          class="nfc-access-grid"
          style="
            display:grid;
            gap:.6rem;
            margin-top:.8rem;
          "
        >
          <div class="card">
            <div class="lab">
              USUARIO / ID GRUPO
            </div>

            <div class="nfc-credential">
              <strong id="nfcUsuario">
                ${escapePortalHTML(
                  usuario
                )}
              </strong>

              <button
                id="btnCopyNfcUsuario"
                class="btn sec"
                type="button"
              >
                COPIAR
              </button>
            </div>
          </div>

          <div class="card">
            <div class="lab">
              CLAVE / N° NEGOCIO
            </div>

            <div class="nfc-credential">
              <strong id="nfcClave">
                ${escapePortalHTML(
                  clave
                )}
              </strong>

              <button
                id="btnCopyNfcClave"
                class="btn sec"
                type="button"
              >
                COPIAR
              </button>
            </div>
          </div>
        </div>

        <div
          class="nfc-warning"
          style="margin-top:.8rem"
        >
          <strong>
            ACCESO CONFIDENCIAL
          </strong>

          <div class="meta">
            COMPARTIR SOLAMENTE CON COORDINADORES,
            PROFESORES O ADULTOS RESPONSABLES
            AUTORIZADOS DEL VIAJE.
          </div>
        </div>

        <div
          class="nfc-actions"
          style="
            display:grid;
            gap:.5rem;
            margin-top:.8rem;
          "
        >
          <a
            id="btnOpenNfc"
            class="btn ok"
            href="https://comunicaciones-raitrai.vercel.app/"
            target="_blank"
            rel="noopener"
          >
            ABRIR LECTOR NFC
          </a>

          <button
            id="btnCopyNfcCompleto"
            class="btn sec"
            type="button"
          >
            COPIAR ACCESO COMPLETO
          </button>

          <button
            id="btnShareNfc"
            class="btn sec"
            type="button"
          >
            COMPARTIR ACCESO
          </button>

          <button
            id="btnRefreshNfc"
            class="btn sec"
            type="button"
          >
            ACTUALIZAR DATOS
          </button>
        </div>
      </div>
    `;

    pane
      .querySelector(
        "#btnCopyNfcUsuario"
      )
      .onclick =
        () =>
          copiarTextoPortal(
            usuario,
            "USUARIO COPIADO"
          );

    pane
      .querySelector(
        "#btnCopyNfcClave"
      )
      .onclick =
        () =>
          copiarTextoPortal(
            clave,
            "CLAVE COPIADA"
          );

    pane
      .querySelector(
        "#btnCopyNfcCompleto"
      )
      .onclick =
        () =>
          copiarTextoPortal(
            mensaje,
            "ACCESO COPIADO"
          );

    pane
      .querySelector(
        "#btnShareNfc"
      )
      .onclick =
        () =>
          compartirAccesoNFC(
            mensaje
          );

    pane
      .querySelector(
        "#btnRefreshNfc"
      )
      .onclick =
        () =>
          renderAccesoNFC(
            g,
            pane,
            {
              force: true
            }
          );
  } catch (error) {
    console.error(
      "[NFC PULSERAS]",
      error
    );

    pane.innerHTML = `
      <div class="act">
        <h4>NFC / PULSERAS</h4>

        <div class="muted">
          ${escapePortalHTML(
            error.message ||
            "NO SE PUDIERON CARGAR LOS DATOS DE ACCESO."
          )}
        </div>

        <button
          id="btnRetryNfc"
          class="btn sec"
          style="
            width:100%;
            margin-top:.7rem;
          "
          type="button"
        >
          REINTENTAR
        </button>
      </div>
    `;

    pane
      .querySelector(
        "#btnRetryNfc"
      )
      .onclick =
        () =>
          renderAccesoNFC(
            g,
            pane,
            {
              force: true
            }
          );
  }
}

async function renderEncuestaCoordinador(
  g,
  pane,
  {
    force = false
  } = {}
) {
  if (!g || !pane) {
    return;
  }

  if (RESULTADOS_PORTAL_COORDINADORES) {
    pane.textContent = 'Cargando resultados…';
    try {
      const datos = await postSeguimientoEncuesta(g.id,'resultados_portal_coordinadores');
      mostrarResultadosEncuesta(pane,datos);
    } catch (error) {
      pane.textContent = error.message;
    }
    return;
  }

  const cacheKey =
    String(g.id);

  pane.innerHTML = `
    <div class="act">
      <h4>ENCUESTA DEL VIAJE</h4>

      <div class="muted">
        CARGANDO SEGUIMIENTO…
      </div>
    </div>
  `;

  try {
    let data =
      !force
        ? state.cache
            .encuestasViaje
            .get(cacheKey)
        : null;

    if (!data) {
      data =
        await postSeguimientoEncuesta(
          g.id
        );

      state.cache
        .encuestasViaje
        .set(
          cacheKey,
          data
        );
    }

    if (data.existe !== true) {
      pane.innerHTML = `
        <div class="act">
          <h4>ENCUESTA DEL VIAJE</h4>

          <div class="muted">
            TODAVÍA NO EXISTE UNA ENCUESTA
            PROGRAMADA PARA ESTE VIAJE.
          </div>

          <button
            id="btnRefreshEncuesta"
            class="btn sec"
            style="width:100%;margin-top:.6rem"
          >
            ACTUALIZAR
          </button>
        </div>
      `;

      pane
        .querySelector(
          "#btnRefreshEncuesta"
        )
        .onclick =
          () =>
            renderEncuestaCoordinador(
              g,
              pane,
              {
                force: true
              }
            );

      return;
    }

    const encuesta =
      data.encuesta || {};

    const seguimiento =
      data.seguimiento || {};

    const respondieron =
      Array.isArray(
        seguimiento.respondieronLista
      )
        ? seguimiento.respondieronLista
        : [];

    const pendientes =
      Array.isArray(
        seguimiento.pendientesLista
      )
        ? seguimiento.pendientesLista
        : [];

    const preguntas =
      encuesta.preguntas || {};

    const tieneLink =
      !!String(
        encuesta.linkPublico ||
        ""
      ).trim();

    pane.innerHTML = `
      <div class="act">
        <h4>ENCUESTA DEL VIAJE</h4>

        <div class="grid-mini">
          <div class="lab">
            ESTADO
          </div>

          <div>
            <strong>
              ${escapePortalHTML(
                encuesta.estadoEfectivo ||
                encuesta.estado ||
                "—"
              )}
            </strong>
          </div>

          <div class="lab">
            APERTURA
          </div>

          <div>
            ${fechaHoraPortal(
              encuesta.disponibleDesde
            )}
          </div>

          <div class="lab">
            CIERRE
          </div>

          <div>
            ${fechaHoraPortal(
              encuesta.disponibleHasta
            )}
          </div>
        </div>

        <div
          class="survey-kpis"
          style="
            display:grid;
            grid-template-columns:
              repeat(2,minmax(0,1fr));
            gap:.5rem;
            margin-top:.8rem;
          "
        >
          <div class="card">
            <div class="lab">
              HABILITADOS
            </div>

            <strong>
              ${Number(
                seguimiento.total || 0
              )}
            </strong>
          </div>

          <div class="card">
            <div class="lab">
              RESPONDIERON
            </div>

            <strong>
              ${Number(
                seguimiento.respondieron ||
                0
              )}
            </strong>
          </div>

          <div class="card">
            <div class="lab">
              PENDIENTES
            </div>

            <strong>
              ${Number(
                seguimiento.pendientes ||
                0
              )}
            </strong>
          </div>

          <div class="card">
            <div class="lab">
              AVANCE
            </div>

            <strong>
              ${Number(
                seguimiento.porcentaje ||
                0
              )}%
            </strong>
          </div>
        </div>

        <div
          class="rowflex"
          style="
            gap:.5rem;
            margin-top:.7rem;
            flex-wrap:wrap;
          "
        >
          <button
            id="btnRefreshEncuesta"
            class="btn sec"
          >
            ACTUALIZAR
          </button>

          ${
            tieneLink
              ? `
                <a
                  id="btnOpenEncuesta"
                  class="btn sec"
                  href="${escapePortalHTML(
                    encuesta.linkPublico
                  )}"
                  target="_blank"
                  rel="noopener"
                >
                  ABRIR ENCUESTA
                </a>

                <button
                  id="btnCopyEncuesta"
                  class="btn ok"
                >
                  COPIAR ENLACE
                </button>

                <button
                  id="btnQrEncuesta"
                  class="btn sec"
                >
                  MOSTRAR QR
                </button>
              `
              : ""
          }
        </div>

        ${
          tieneLink
            ? `
              <div
                id="encuestaQrBox"
                class="encuesta-qr-box"
                style="display:none"
              >
                <div id="encuestaQr"></div>

                <div class="meta muted">
                  ESCANEA ESTE CÓDIGO
                  DESDE OTRO CELULAR
                </div>
              </div>
            `
            : ""
        }
      </div>

      ${
        encuesta.comentarioOperativo
          ? `
            <div class="act">
              <h4>
                COMENTARIO OPERATIVO
              </h4>

              <div
                class="meta"
                style="white-space:pre-wrap"
              >
                ${escapePortalHTML(
                  encuesta.comentarioOperativo
                )}
              </div>
            </div>
          `
          : ""
      }

      <div class="act">
        <h4>SEGUIMIENTO</h4>

        <div
          class="rowflex"
          style="
            gap:.5rem;
            flex-wrap:wrap;
          "
        >
          <button
            id="btnEncuestaPendientes"
            class="btn warn"
          >
            PENDIENTES
            (${pendientes.length})
          </button>

          <button
            id="btnEncuestaRespondieron"
            class="btn sec"
          >
            RESPONDIERON
            (${respondieron.length})
          </button>
        </div>

        <div
          id="encuestaPersonas"
          style="
            display:grid;
            gap:.45rem;
            margin-top:.7rem;
          "
        ></div>
      </div>

      <div class="act">
        <h4>
          PREGUNTAS PROGRAMADAS
        </h4>

        <div class="grid-mini">
          <div class="lab">
            GENERALES
          </div>

          <div>
            ${Number(
              preguntas.generales || 0
            )}
          </div>

          <div class="lab">
            ACTIVIDADES
          </div>

          <div>
            ${Number(
              preguntas.actividades ||
              0
            )}
          </div>

          <div class="lab">
            HOTELES
          </div>

          <div>
            ${Number(
              preguntas.hoteles || 0
            )}
          </div>

          <div class="lab">
            BUSES EN DESTINO
          </div>

          <div>
            ${Number(
              preguntas.transportes ||
              0
            )}
          </div>

          <div class="lab">
            COORDINADORES
          </div>

          <div>
            ${Number(
              preguntas.coordinadores ||
              0
            )}
          </div>

          <div class="lab">
            ORGANIZACIÓN
          </div>

          <div>
            ${Number(
              preguntas.organizacion ||
              0
            )}
          </div>

          <div class="lab">
            ASISTENCIA MÉDICA
          </div>

          <div>
            ${
              preguntas.asistenciaMedica
                ? "SÍ"
                : "NO"
            }
          </div>

          <div class="lab">
            TOTAL
          </div>

          <div>
            <strong>
              ${Number(
                preguntas.total || 0
              )}
            </strong>
          </div>
        </div>
      </div>
    `;

    const personas =
      pane.querySelector(
        "#encuestaPersonas"
      );

    function pintarPersonas(
      items,
      respondidas
    ) {
      if (!items.length) {
        personas.innerHTML = `
          <div class="muted">
            SIN PERSONAS EN ESTA LISTA.
          </div>
        `;

        return;
      }

      personas.innerHTML =
        items.map(
          item => `
            <div class="card">
              <div>
                <strong>
                  ${escapePortalHTML(
                    item.nombre
                  )}
                </strong>
              </div>

              <div class="meta muted">
                ${etiquetaTipoPasajero(
                  item.tipoPasajero
                )}

                ${
                  respondidas &&
                  item.respondidoEn
                    ? ` · ${fechaHoraPortal(
                        item.respondidoEn
                      )}`
                    : ""
                }
              </div>
            </div>
          `
        ).join("");
    }

    pane
      .querySelector(
        "#btnEncuestaPendientes"
      )
      .onclick =
        () =>
          pintarPersonas(
            pendientes,
            false
          );

    pane
      .querySelector(
        "#btnEncuestaRespondieron"
      )
      .onclick =
        () =>
          pintarPersonas(
            respondieron,
            true
          );

    pane
      .querySelector(
        "#btnRefreshEncuesta"
      )
      .onclick =
        () =>
          renderEncuestaCoordinador(
            g,
            pane,
            {
              force: true
            }
          );

    const btnCopy =
      pane.querySelector(
        "#btnCopyEncuesta"
      );

    if (btnCopy) {
      btnCopy.onclick =
        async () => {
          try {
            await navigator.clipboard
              .writeText(
                encuesta.linkPublico
              );

            showFlash(
              "ENLACE COPIADO",
              "ok"
            );
          } catch (_) {
            prompt(
              "COPIA EL ENLACE:",
              encuesta.linkPublico
            );
          }
        };
    }

    const btnQr =
      pane.querySelector(
        "#btnQrEncuesta"
      );

    const qrBox =
      pane.querySelector(
        "#encuestaQrBox"
      );

    const qrContainer =
      pane.querySelector(
        "#encuestaQr"
      );

    if (
      btnQr &&
      qrBox &&
      qrContainer
    ) {
      let qrCreado = false;

      btnQr.onclick =
        () => {
          const estaVisible =
            qrBox.style.display !==
            "none";

          if (estaVisible) {
            qrBox.style.display =
              "none";

            btnQr.textContent =
              "MOSTRAR QR";

            return;
          }

          qrBox.style.display =
            "grid";

          btnQr.textContent =
            "OCULTAR QR";

          if (qrCreado) {
            return;
          }

          qrContainer.innerHTML =
            "";

          if (
            typeof window.QRCode !==
            "function"
          ) {
            qrContainer.innerHTML = `
              <div class="muted">
                NO SE PUDO CARGAR
                EL GENERADOR QR.
              </div>
            `;

            return;
          }

          new window.QRCode(
            qrContainer,
            {
              text:
                encuesta.linkPublico,

              width: 220,

              height: 220,

              colorDark:
                "#151c40",

              colorLight:
                "#ffffff",

              correctLevel:
                window.QRCode
                  .CorrectLevel
                  .H
            }
          );

          qrCreado = true;
        };
    }

    // Por defecto mostramos las personas pendientes.
    pintarPersonas(
      pendientes,
      false
    );
  } catch (error) {
    console.error(
      "[ENCUESTA COORDINADOR]",
      error
    );

    pane.innerHTML = `
      <div class="act">
        <h4>ENCUESTA DEL VIAJE</h4>

        <div class="muted">
          ${escapePortalHTML(
            error.message ||
            "NO SE PUDO CARGAR."
          )}
        </div>

        <button
          id="btnRetryEncuesta"
          class="btn sec"
          style="
            width:100%;
            margin-top:.6rem;
          "
        >
          REINTENTAR
        </button>
      </div>
    `;

    pane
      .querySelector(
        "#btnRetryEncuesta"
      )
      .onclick =
        () =>
          renderEncuestaCoordinador(
            g,
            pane,
            {
              force: true
            }
          );
  }
}

async function renderDocumentosViaje(
  g,
  pane,
  {
    force =
      false
  } = {}
) {
  if (
    !g ||
    !pane
  ) {
    return;
  }

  pane.innerHTML = `
    <div class="act">
      <h4>DOCUMENTOS DEL VIAJE</h4>
      <div class="muted">
        CARGANDO DOCUMENTOS…
      </div>
    </div>
  `;

  try {
    const cacheKey =
      String(g.id);

    let documentos =
      !force
        ? state.cache
            .documentosViaje
            .get(cacheKey)
        : null;

    if (!documentos) {
      const snap =
        await getDocs(
          collection(
            db,
            "grupos",
            g.id,
            "documentosViaje"
          )
        );

      documentos =
        snap.docs
          .map(
            documento => ({
              id:
                documento.id,

              ...documento.data()
            })
          )
          .sort(
            (a, b) => {
              const fechaA =
                a.createdAt
                  ?.seconds ||
                0;

              const fechaB =
                b.createdAt
                  ?.seconds ||
                0;

              return (
                fechaB -
                fechaA
              );
            }
          );

      state.cache
        .documentosViaje
        .set(
          cacheKey,
          documentos
        );
    }

    pane.innerHTML = `
      ${
        state.is
          ? `
            <div class="act">
              <h4>
                CARGAR DOCUMENTO
              </h4>

              <div
                style="
                  display:grid;
                  gap:.5rem
                "
              >
                <select id="docTipo">
                  <option value="">
                    SELECCIONA EL TIPO
                  </option>

                  <option value="CARTA">
                    CARTA
                  </option>

                  <option value="NOMINA">
                    NÓMINA
                  </option>

                  <option value="CONTRATO">
                    CONTRATO
                  </option>

                  <option value="VOUCHER">
                    VOUCHER
                  </option>

                  <option value="INSTRUCTIVO">
                    INSTRUCTIVO
                  </option>

                  <option value="OTRO">
                    OTRO
                  </option>
                </select>

                <input
                  id="docTitulo"
                  type="text"
                  placeholder="¿A QUÉ CORRESPONDE?"
                />

                <textarea
                  id="docDescripcion"
                  placeholder="DESCRIPCIÓN OPCIONAL"
                ></textarea>

                <input
                  id="docArchivo"
                  type="file"
                  accept="application/pdf,image/*"
                />

                <button
                  id="btnSubirDocumento"
                  class="btn ok"
                >
                  SUBIR DOCUMENTO
                </button>
              </div>
            </div>
          `
          : ""
      }

      <div class="act">
        <div
          class="rowflex"
          style="
            justify-content:
              space-between;
            gap:.5rem
          "
        >
          <h4>
            DOCUMENTOS DISPONIBLES
          </h4>

          <button
            id="btnRefreshDocumentos"
            class="btn sec"
          >
            ACTUALIZAR
          </button>
        </div>

        <div
          id="documentosViajeList"
          style="
            display:grid;
            gap:.5rem
          "
        ></div>
      </div>
    `;

    const list =
      pane.querySelector(
        "#documentosViajeList"
      );

    if (
      !documentos.length
    ) {
      list.innerHTML = `
        <div class="muted">
          NO HAY DOCUMENTOS DISPONIBLES.
        </div>
      `;
    } else {
      list.innerHTML =
        documentos.map(
          documento => `
            <div class="card">
              <div>
                <strong>
                  ${escapePortalHTML(
                    documento.tipo ||
                    "DOCUMENTO"
                  )}
                </strong>
              </div>

              <div class="meta">
                ${escapePortalHTML(
                  documento.titulo ||
                  documento.nombreArchivo ||
                  ""
                )}
              </div>

              ${
                documento.descripcion
                  ? `
                    <div
                      class="meta muted"
                      style="
                        white-space:
                          pre-wrap
                      "
                    >
                      ${escapePortalHTML(
                        documento.descripcion
                      )}
                    </div>
                  `
                  : ""
              }

              <div
                class="rowflex"
                style="
                  gap:.4rem;
                  margin-top:.5rem
                "
              >
                <a
                  class="btn sec"
                  href="${escapePortalHTML(
                    documento.url ||
                    "#"
                  )}"
                  target="_blank"
                  rel="noopener"
                >
                  VER ARCHIVO
                </a>

                ${
                  state.is
                    ? `
                      <button
                        class="btn warn btnDeleteDocumento"
                        data-id="${escapePortalHTML(
                          documento.id
                        )}"
                        data-path="${escapePortalHTML(
                          documento.storagePath ||
                          ""
                        )}"
                      >
                        ELIMINAR
                      </button>
                    `
                    : ""
                }
              </div>
            </div>
          `
        ).join("");
    }

    pane
      .querySelector(
        "#btnRefreshDocumentos"
      )
      .onclick =
        () =>
          renderDocumentosViaje(
            g,
            pane,
            {
              force:
                true
            }
          );

    if (state.is) {
      const btnSubir =
        pane.querySelector(
          "#btnSubirDocumento"
        );

      btnSubir.onclick =
        async () => {
          const tipo =
            pane
              .querySelector(
                "#docTipo"
              )
              .value;

          const titulo =
            pane
              .querySelector(
                "#docTitulo"
              )
              .value
              .trim();

          const descripcion =
            pane
              .querySelector(
                "#docDescripcion"
              )
              .value
              .trim();

          const file =
            pane
              .querySelector(
                "#docArchivo"
              )
              .files[0];

          if (
            !tipo ||
            !titulo ||
            !file
          ) {
            alert(
              "TIPO, DESCRIPCIÓN DEL DOCUMENTO Y ARCHIVO SON OBLIGATORIOS."
            );

            return;
          }

          if (
            file.size >
            15 * 1024 * 1024
          ) {
            alert(
              "EL ARCHIVO SUPERA 15 MB."
            );

            return;
          }

          btnSubir.disabled =
            true;

          try {
            const documentoRef =
              doc(
                collection(
                  db,
                  "grupos",
                  g.id,
                  "documentosViaje"
                )
              );

            const safeName =
              file.name.replace(
                /[^a-z0-9._-]/gi,
                "_"
              );

            const storagePath =
              `documentos-viaje/${g.id}/${documentoRef.id}/${safeName}`;

            const archivoRef =
              sRef(
                storage,
                storagePath
              );

            await uploadBytes(
              archivoRef,
              file,
              {
                contentType:
                  file.type ||
                  "application/octet-stream"
              }
            );

            const url =
              await getDownloadURL(
                archivoRef
              );

            await setDoc(
              documentoRef,
              {
                tipo,
                titulo,
                descripcion,

                nombreArchivo:
                  file.name,

                contentType:
                  file.type ||
                  "",

                size:
                  file.size,

                url,
                storagePath,

                visibleCoordinador:
                  true,

                createdAt:
                  serverTimestamp(),

                createdBy: {
                  uid:
                    state.user.uid,

                  email:
                    (
                      state.user.email ||
                      ""
                    ).toLowerCase()
                }
              }
            );

            state.cache
              .documentosViaje
              .delete(
                String(g.id)
              );

            showFlash(
              "DOCUMENTO CARGADO",
              "ok"
            );

            await renderDocumentosViaje(
              g,
              pane,
              {
                force:
                  true
              }
            );
          } catch (error) {
            console.error(
              "[DOCUMENTOS VIAJE]",
              error
            );

            alert(
              "NO SE PUDO CARGAR EL DOCUMENTO."
            );
          } finally {
            btnSubir.disabled =
              false;
          }
        };

      pane
        .querySelectorAll(
          ".btnDeleteDocumento"
        )
        .forEach(
          boton => {
            boton.onclick =
              async () => {
                if (
                  !confirm(
                    "¿ELIMINAR ESTE DOCUMENTO?"
                  )
                ) {
                  return;
                }

                try {
                  const id =
                    boton.dataset.id;

                  const path =
                    boton.dataset.path;

                  if (path) {
                    await deleteObject(
                      sRef(
                        storage,
                        path
                      )
                    ).catch(
                      () => {}
                    );
                  }

                  await deleteDoc(
                    doc(
                      db,
                      "grupos",
                      g.id,
                      "documentosViaje",
                      id
                    )
                  );

                  state.cache
                    .documentosViaje
                    .delete(
                      String(g.id)
                    );

                  await renderDocumentosViaje(
                    g,
                    pane,
                    {
                      force:
                        true
                    }
                  );
                } catch (error) {
                  console.error(
                    error
                  );

                  alert(
                    "NO SE PUDO ELIMINAR EL DOCUMENTO."
                  );
                }
              };
          }
        );
    }
  } catch (error) {
    console.error(
      "[DOCUMENTOS VIAJE]",
      error
    );

    pane.innerHTML = `
      <div class="act">
        <h4>DOCUMENTOS DEL VIAJE</h4>

        <div class="muted">
          NO SE PUDIERON CARGAR LOS DOCUMENTOS.
        </div>
      </div>
    `;
  }
}

async function buscarGrupoVentasParaNomina(g, { force = false } = {}) {
  if (!g) return null;

  const texto = valor => String(valor ?? '').trim();

  const idOperaciones = texto(g.id || g.grupoId || g.idGrupo);
  const negocio = texto(g.numeroNegocio || g.negocio_id);
  const identificador = texto(g.identificador);
  const ano = Number(g.anoViaje || state.anoViajeActivo || 0);
  const cacheKey = idOperaciones || negocio;
  const cache = state.cache.gruposVentas;

  if (!force && cacheKey && cache.has(cacheKey)) {
    return cache.get(cacheKey);
  }

  if (force && cacheKey) cache.delete(cacheKey);

  const ventas = collection(db, 'ventas_cotizaciones');
  let errorConsulta = null;

  function guardarResultado(grupoVentas) {
    if (cacheKey) cache.set(cacheKey, grupoVentas);
    return grupoVentas;
  }

  function datosDocumento(snapshot) {
    return { ...snapshot.data(), id: snapshot.id };
  }

  function anoCompatible(item) {
    const anoVentas = Number(item.anoViaje || 0);
    return !ano || !anoVentas || anoVentas === ano;
  }

  function variantesExactas(valor) {
    const limpio = texto(valor);
    if (!limpio) return [];
    return /^\d+$/.test(limpio) ? [limpio, Number(limpio)] : [limpio];
  }

  function elegirUnico(candidatos) {
    const compatibles = candidatos.filter(anoCompatible);
    if (!compatibles.length) return null;

    const porIdentificador = identificador
      ? compatibles.filter(item => texto(item.identificador) === identificador)
      : [];

    const porAno = compatibles.filter(item => ano && Number(item.anoViaje) === ano);

    const preferidos = porIdentificador.length
      ? porIdentificador
      : porAno.length
        ? porAno
        : compatibles;

    if (preferidos.length === 1) return preferidos[0];

    throw new Error(
      'Hay más de un grupo de Ventas que coincide con este viaje. ' +
      'Revisa el ID de grupo o el identificador antes de abrir la nómina.'
    );
  }

  async function buscarPorCampo(campos, valores) {
    const encontrados = new Map();
    if (!valores.length) return [];

    await Promise.all(campos.map(async campo => {
      try {
        const snapshot = await getDocs(
          query(ventas, where(campo, 'in', valores))
        );

        for (const documento of snapshot.docs) {
          encontrados.set(documento.id, datosDocumento(documento));
        }
      } catch (error) {
        errorConsulta ||= error;
        console.warn('[VENTAS] No se pudo consultar', campo, error);
      }
    }));

    return [...encontrados.values()];
  }

  // 1. Referencia explícita de Ventas o ID de grupo compartido.
  const idsDirectos = [...new Set([
    g.ventasCotizacionId,
    g.cotizacionId,
    g.idGrupo,
    g.grupoId,
    g.id
  ].map(texto).filter(id => id && !id.includes('/')))];

  for (const id of idsDirectos) {
    try {
      const snapshot = await getDoc(doc(ventas, id));
      if (!snapshot.exists()) continue;

      const candidato = datosDocumento(snapshot);
      if (anoCompatible(candidato)) return guardarResultado(candidato);
    } catch (error) {
      errorConsulta ||= error;
      console.warn('[VENTAS] No se pudo verificar el ID', id, error);
    }
  }

  // 2. Mismo ID lógico, aunque el documento de Ventas tenga otro nombre.
  const idsLogicos = [...new Set(
    [g.idGrupo, g.grupoId, g.id].flatMap(variantesExactas)
  )];

  const porId = elegirUnico(
    await buscarPorCampo(['idGrupo'], idsLogicos)
  );

  if (porId) return guardarResultado(porId);

  // 3. Número de negocio exacto, guardado como texto o como número.
  const porNegocio = elegirUnico(
    await buscarPorCampo(['numeroNegocio', 'negocio_id'], variantesExactas(negocio))
  );

  if (porNegocio) return guardarResultado(porNegocio);

  // 4. Resolver en el backend si la búsqueda habitual no encontró el grupo.
  if (ano && /\d/.test(negocio)) {
    const { grupoVentasId } = await consultarNominaPortal(
      'resolverGrupoVentasPortal',
      {
        numeroNegocio: negocio,
        anoViaje: ano
      }
    );

    if (grupoVentasId) {
      const snapshot = await getDoc(doc(ventas, grupoVentasId));

      if (!snapshot.exists()) {
        throw new Error('El grupo encontrado en Ventas ya no está disponible.');
      }

      return guardarResultado(datosDocumento(snapshot));
    }

    return null;
  }

  if (errorConsulta) {
    throw new Error(
      'No se pudo completar la búsqueda del grupo en Ventas. ' +
      'Reintenta y revisa la consola si el problema continúa.'
    );
  }

  return null;
}

async function copiarTextoPortal(
  texto,
  mensaje = "COPIADO"
) {
  const valor =
    String(
      texto ||
      ""
    ).trim();

  if (!valor) {
    return false;
  }

  try {
    await navigator.clipboard
      .writeText(valor);

    showFlash(
      mensaje,
      "ok"
    );

    return true;
  } catch (_) {
    window.prompt(
      "COPIA EL TEXTO:",
      valor
    );

    return false;
  }
}

function construirMensajeAccesoNFC({
  grupoNombre,
  usuario,
  clave
}) {
  return [
    "ACCESO COMUNICACIONES RAI TRAI",
    "",
    grupoNombre
      ? `GRUPO: ${grupoNombre}`
      : "",

    `USUARIO / ID GRUPO: ${usuario}`,
    `CLAVE / N° NEGOCIO: ${clave}`,
    "",
    "INGRESAR EN:",
    "https://comunicaciones-raitrai.vercel.app/",
    "",
    "ACCESO CONFIDENCIAL. COMPARTIR SOLO CON ADULTOS RESPONSABLES AUTORIZADOS DEL VIAJE."
  ]
    .filter(
      linea =>
        linea !== null &&
        linea !== undefined
    )
    .join("\n");
}

async function compartirAccesoNFC(
  mensaje
) {
  if (
    navigator.share
  ) {
    try {
      await navigator.share({
        title:
          "ACCESO COMUNICACIONES RAI TRAI",

        text:
          mensaje
      });

      return;
    } catch (error) {
      if (
        error?.name ===
        "AbortError"
      ) {
        return;
      }
    }
  }

  const whatsappUrl =
    `https://wa.me/?text=${encodeURIComponent(
      mensaje
    )}`;

  window.open(
    whatsappUrl,
    "_blank",
    "noopener"
  );
}

function esc(valor) {
  return escapePortalHTML(String(valor ?? ''));
}

function buildPassengerHtml(
  passenger,
  group
) {
  const identity =
    passenger.identificacion ||
    {};

  const contact =
    passenger.contactoPrincipal ||
    {};

  const secondaryContact =
    passenger.contactoSecundario ||
    {};

  const emergency =
    passenger.emergencia ||
    {};

  const secondaryEmergency =
    passenger.emergenciaSecundaria ||
    {};

  const health =
    passenger.salud ||
    {};

  const alerts =
    Array.isArray(
      passenger.alertasMedicas
    )
      ? passenger.alertasMedicas
      : [];

  const statusClass =
    passenger.anulado
      ? "danger"
      : passenger.fichaCompleta
        ? "ok"
        : "warn";

  return `
    <div class="person-header">
      <h3>
        ${esc(
          identity.nombreCompleto ||
          passenger.nombreCompleto ||
          "Pasajero"
        )}
      </h3>

      <p>
        ${esc(
          [
            passenger.tipo,
            group.nombre ||
            group.colegio,
            group.destino
          ]
            .filter(Boolean)
            .join(" · ")
        )}
      </p>

      <div class="status-row">
        <span class="status-pill ${statusClass}">
          ${
            passenger.anulado
              ? "Anulado / no viaja"
              : passenger.fichaCompleta
                ? "Ficha médica completa"
                : "Ficha médica pendiente"
          }
        </span>

        ${
          alerts.length
            ? `
              <span class="status-pill danger">
                ${alerts.length} alerta(s)
              </span>
            `
            : `
              <span class="status-pill ok">
                Sin alertas detectadas
              </span>
            `
        }
      </div>
    </div>

    ${
      alerts.length
        ? `
          <div class="alerts-box">
            <h4>
              Alertas médicas
            </h4>

            <ul>
              ${alerts
                .map(
                  (
                    alert
                  ) => `
                    <li>
                      ${esc(alert)}
                    </li>
                  `
                )
                .join("")}
            </ul>
          </div>
        `
        : ""
    }

    ${buildSection(
      "Identificación",
      [
        [
          "Documento",
          identity.documento ||
          passenger.documento
        ],
        [
          "Fecha de nacimiento",
          identity.fechaNacimiento
        ],
        [
          "Edad",
          identity.edad
        ],
        [
          "Género",
          identity.genero
        ],
        [
          "Nacionalidad",
          identity.nacionalidad
        ],
        [
          "Tipo de viajante",
          passenger.tipoViajante
        ]
      ]
    )}

    ${buildSection(
      "Contacto principal",
      [
        [
          "Nombre",
          contact.nombre
        ],
        [
          "Relación",
          contact.relacion
        ],
        [
          "Teléfono",
          contact.telefono
        ],
        [
          "Correo",
          contact.correo
        ]
      ]
    )}

    ${buildSection(
      "Contacto secundario",
      [
        [
          "Nombre",
          secondaryContact.nombre
        ],
        [
          "Relación",
          secondaryContact.relacion
        ],
        [
          "Teléfono",
          secondaryContact.telefono
        ],
        [
          "Correo",
          secondaryContact.correo
        ]
      ]
    )}

    ${buildSection(
      "Contacto de emergencia",
      [
        [
          "Nombre",
          emergency.nombre
        ],
        [
          "Relación",
          emergency.relacion
        ],
        [
          "Teléfono",
          emergency.telefono
        ],
        [
          "Correo",
          emergency.correo
        ]
      ]
    )}

    ${buildSection(
      "Emergencia secundaria",
      [
        [
          "Nombre",
          secondaryEmergency.nombre
        ],
        [
          "Relación",
          secondaryEmergency.relacion
        ],
        [
          "Teléfono",
          secondaryEmergency.telefono
        ]
      ]
    )}

    ${buildMedicalSection(
      health
    )}
  `;
}

function buildMedicalSection(
  health
) {
  const rows = [
    [
      "Grupo sanguíneo",
      health.grupoSanguineo
    ],
    [
      "Discapacidad",
      health.discapacidad
    ],
    [
      "Ayudas técnicas",
      health.ayudasTecnicas
    ],
    [
      "Apoyos de autonomía",
      health.apoyosAutonomia
    ],
    [
      "Neurodivergencia",
      health.neurodivergencia
    ],
    [
      "Factores de sobrecarga",
      health.neuroFactores
    ],
    [
      "Estrategias de regulación",
      health.neuroEstrategias
    ],
    [
      "Apoyos neurodivergencia",
      health.neuroApoyos
    ],
    [
      "Salud mental",
      health.saludMental
    ],
    [
      "Enfermedad de base",
      health.enfermedadBase
    ],
    [
      "Salud general",
      health.saludGeneral
    ],
    [
      "Cirugías previas",
      health.cirugiasPrevias
    ],
    [
      "Emergencias médicas",
      health.emergenciaMedica
    ],
    [
      "Medicamentos",
      health.medicamentos
    ],
    [
      "Medicamentos prohibidos",
      health.medicamentosProhibidos
    ],
    [
      "Alergias",
      health.alergias
    ],
    [
      "Alergias alimentarias",
      health.alergiasAlimentarias
    ],
    [
      "Dieta principal",
      health.dietaPrincipal
    ],
    [
      "Restricciones alimentarias",
      health.dietaRestricciones
    ],
    [
      "Dieta especial",
      health.dieta
    ],
    [
      "Otros antecedentes",
      health.otrosAntecedentes
    ]
  ];

  return buildSection(
    "Ficha médica",
    rows,
    {
      medical:
        true,

      note:
        "Información confidencial para uso operativo durante el viaje."
    }
  );
}

function buildSection(
  title,
  rows,
  options = {}
) {
  const visible =
    rows.filter(
      (
        [
          _,
          value
        ]
      ) =>
        value !== undefined &&
        value !== null &&
        String(
          value
        ).trim() !== ""
    );

  if (!visible.length) {
    return "";
  }

  return `
    <section class="info-section ${
      options.medical
        ? "medical"
        : ""
    }">
      <h3>
        ${esc(title)}
      </h3>

      ${
        options.note
          ? `
            <p class="section-note">
              ${esc(options.note)}
            </p>
          `
          : ""
      }

      <div class="data-grid">
        ${visible
          .map(
            (
              [
                label,
                value
              ]
            ) => `
              <div class="data-card">
                <span>
                  ${esc(label)}
                </span>

                <strong>
                  ${esc(value)}
                </strong>
              </div>
            `
          )
          .join("")}
      </div>
    </section>
  `;
}

async function consultarNominaPortal(accion, datos, { pdf = false } = {}) {
  const usuario = auth.currentUser;
  if (!usuario) throw new Error('Inicia sesión para consultar la nómina.');

  const token = await usuario.getIdToken();
  const respuesta = await fetch(
    'https://southamerica-west1-sist-op-rt.cloudfunctions.net/consultarPulseraPublica',
    {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${token}`
      },
      cache: 'no-store',
      body: JSON.stringify({ accion, ...datos })
    }
  );

  if (pdf && respuesta.ok && respuesta.headers.get('Content-Type')?.startsWith('application/pdf')) {
    return respuesta.blob();
  }
  const resultado = await respuesta.json().catch(() => ({}));
  if (!respuesta.ok || !resultado.ok) {
    throw new Error(resultado.error || resultado.message || 'No se pudo completar la consulta.');
  }

  return resultado;
}

async function abrirFichaDesdeNomina(grupoId, pasajero, boton) {
  const modal = document.createElement('dialog');
  modal.className = 'rtFichaNominaDialog';

  const encabezado = document.createElement('header');
  const titulo = document.createElement('strong');
  titulo.textContent = pasajero.nombre;

  const cerrar = document.createElement('button');
  cerrar.type = 'button';
  cerrar.className = 'btn sec';
  cerrar.textContent = 'Cerrar';
  cerrar.onclick = () => modal.close();

  const contenido = document.createElement('div');
  contenido.className = 'rtFichaNominaContenido';
  contenido.textContent = 'Cargando ficha…';

  encabezado.append(titulo, cerrar);
  modal.append(encabezado, contenido);
  document.body.append(modal);

  modal.addEventListener('close', () => {
    modal.remove();
    if (boton.isConnected) boton.focus({ preventScroll: true });
  }, { once: true });

  modal.showModal();

  try {
    const resultado = await consultarNominaPortal('fichaPortalCoordinador', {
      grupoId,
      grupoVentasId: pasajero.grupoVentasId,
      inscripcionId: pasajero.inscripcionId
    });

    if (!modal.open) return;
    contenido.innerHTML = buildPassengerHtml(
      resultado.pasajero || {},
      resultado.grupo || {}
    );
  } catch (error) {
    if (modal.open) contenido.textContent = error.message;
  }
}

function cargarDatosNomina(g, actualizar = false) {
  if (!actualizar && datosNominaPorViaje.has(g)) return datosNominaPorViaje.get(g);

  const consulta = (async () => {
    const { pasajeros, grupoVentasId, grupoVentasIds } =
      await consultarNominaPortal('nominaPortalCoordinador', { grupoId: g.id });
    if (!Array.isArray(pasajeros)) throw new Error('La nómina no está disponible.');
    if (pasajeros.some(p => !p.grupoVentasId)) throw new Error('Actualiza el backend de nómina para identificar el origen de cada pasajero.');
    return { grupoId: g.id, grupoVentasId, grupoVentasIds, pasajeros };
  })();

  datosNominaPorViaje.set(g, consulta);
  void consulta.catch(() => {
    if (datosNominaPorViaje.get(g) === consulta) datosNominaPorViaje.delete(g);
  });
  return consulta;
}

const datosNominaPorViaje = new WeakMap();
const fichasPorNomina = new WeakMap();

// El resumen comparte la misma nómina vigente que la pestaña Nómina.
// Los datos del manifiesto solo completan campos faltantes; nunca agregan pasajeros.
const resumenPaxPorNomina = new WeakMap();

function clasificarTipoPaxNomina(valor) {
  const tipo = norm(String(valor ?? ''));
  if (/adult|profesor|docente|acompanante/.test(tipo) || tipo === 'a') return 'A';
  if (/estudiante|alumn|escolar/.test(tipo) || tipo === 'e') return 'E';
  return '';
}

function clasificarSexoPaxNomina(valor) {
  const sexo = norm(String(valor ?? ''));
  if (['f', 'femenino', 'femenina', 'mujer'].includes(sexo)) return 'F';
  if (['m', 'masculino', 'masculina', 'hombre'].includes(sexo)) return 'M';
  if (['o', 'otro', 'otra', 'nobinario', 'nobinaria', 'x'].includes(sexo)) return 'O';
  return '';
}

function resumirPaxNomina(g, nomina) {
  if (resumenPaxPorNomina.has(nomina)) return resumenPaxPorNomina.get(nomina);
  const consulta = (async () => {
    const pasajeros = nomina.pasajeros;
    const tipo = p => clasificarTipoPaxNomina(p.tipo || p.tipoPasajero || p.ocupacion);
    const sexo = p => clasificarSexoPaxNomina(p.sexo || p.genero);
    const clave = p => norm(String(p.nombre || ''));
    const extras = new Map();
    const frecuencias = new Map();
    for (const p of pasajeros) frecuencias.set(clave(p), (frecuencias.get(clave(p)) || 0) + 1);
    if (pasajeros.some(p => !tipo(p) || !sexo(p))) {
      try {
        const { pasajeros: manifiesto } = await consultarNominaPortal(
          'manifiestoPortalCoordinador', { grupoId: g.id }
        );
        if (Array.isArray(manifiesto)) {
          for (const p of manifiesto) {
            const k = clave(p);
            if (!k) continue;
            if (extras.has(k)) extras.set(k, null);
            else extras.set(k, p);
          }
        }
      } catch (error) {
        console.warn('[PAX] No se pudo completar la distribución desde el manifiesto.', error);
      }
    }
    const crear = () => ({ F: 0, M: 0, O: 0, sinSexo: 0, total: 0 });
    const resumen = { total: pasajeros.length, E: crear(), A: crear(), sinTipo: 0 };
    for (const p of pasajeros) {
      const k = clave(p);
      const extra = k && frecuencias.get(k) === 1 ? extras.get(k) : null;
      const t = tipo(p) || (extra ? tipo(extra) : '');
      const x = sexo(p) || (extra ? sexo(extra) : '');
      if (!t) { resumen.sinTipo++; continue; }
      resumen[t].total++;
      resumen[t][x || 'sinSexo']++;
    }
    return resumen;
  })();
  resumenPaxPorNomina.set(nomina, consulta);
  return consulta;
}

async function obtenerPaxNominaVigente(g) {
  try {
    return await resumirPaxNomina(g, await cargarDatosNomina(g));
  } catch (error) {
    console.warn('[PAX] No se pudo consultar la nómina vigente.', error);
    return null;
  }
}

function lineaDistribucionPax(datos) {
  return `F: ${datos.F} · M: ${datos.M} · O: ${datos.O}${datos.sinSexo ? ` · SIN INFORMAR: ${datos.sinSexo}` : ''} (TOTAL ${datos.total})`;
}

function cargarFichasNomina(nomina) {
  if (fichasPorNomina.has(nomina)) return fichasPorNomina.get(nomina);

  const { grupoId, pasajeros } = nomina;
  const fichas = new Array(pasajeros.length);
  let siguiente = 0;

  async function cargarPendientes() {
    while (siguiente < pasajeros.length) {
      const indice = siguiente++;
      try {
        const { pasajero } = await consultarNominaPortal('fichaPortalCoordinador', {
          grupoId,
          grupoVentasId: pasajeros[indice].grupoVentasId,
          inscripcionId: pasajeros[indice].inscripcionId
        });
        fichas[indice] = pasajero || null;
      } catch (error) {
        console.warn('[Nómina] No se pudo consultar una ficha:', error.code || error.name);
        fichas[indice] = null;
      }
    }
  }

  const consulta = Promise.all(
    Array.from({ length: Math.min(5, pasajeros.length) }, cargarPendientes)
  ).then(() => {
    if (fichas.some(ficha => !ficha)) fichasPorNomina.delete(nomina);
    return fichas;
  });

  fichasPorNomina.set(nomina, consulta);
  return consulta;
}

function resumirFichasNomina(fichas) {
  const tipos = new Map();
  let completas = 0;
  let pendientes = 0;
  let dietas = 0;
  let alergias = 0;
  let sinConsultar = 0;
  const personas = [];

  for (const ficha of fichas) {
    if (!ficha) {
      sinConsultar++;
      continue;
    }
    if (ficha.anulado === true) continue;
    if (ficha.fichaCompleta) completas++;
    else pendientes++;

    const salud = ficha.salud || {};
    const alimentacion = salud.alimentacion || {};
    const listaTipos = alimentacion.tipos ?? (Array.isArray(salud.dietaTipos) ? salud.dietaTipos : []);
    const restricciones = alimentacion.restricciones ?? (Array.isArray(salud.dietaRestricciones) ? salud.dietaRestricciones : []);
    const alimentos = alimentacion.alergias ?? (Array.isArray(salud.alergiasAlimentarias) ? salud.alergiasAlimentarias : []);
    const categorias = new Set(
      [alimentacion.principal || salud.dietaPrincipal, ...listaTipos, ...restricciones]
        .map(tipo => norm(String(tipo || '').replace(/_/g, ' ')).toUpperCase())
        .filter(tipo => tipo && !['NO', 'SI', 'NINGUNA', 'NINGUNO', 'NO APLICA', 'SIN DIETA', 'NORMAL'].includes(tipo))
    );
    if (alimentos.length || categorias.has('ALERGIA ALIMENTARIA')) {
      alergias++;
      categorias.add('ALERGIA ALIMENTARIA');
    }
    const dietaDeclarada = alimentacion.declarada === true ||
      norm(String(salud.dietaFlag || '')) === 'si' ||
      Boolean(String(alimentacion.detalle || salud.dietaDetalle || '').trim());
    if (!dietaDeclarada && !categorias.size) continue;
    dietas++;
    if (!categorias.size) categorias.add('POR REVISAR EN FICHA');
    for (const categoria of categorias) tipos.set(categoria, (tipos.get(categoria) || 0) + 1);

    const detalles = [];
    const requisitos = [...categorias].filter(categoria =>
      categoria !== 'ALERGIA ALIMENTARIA' && categoria !== 'POR REVISAR EN FICHA'
    );
    if (requisitos.length) detalles.push('Dietas y restricciones: ' + requisitos.join(', '));
    const alergiasInformadas = [...new Set(alimentos.map(valor =>
      String(typeof valor === 'string' ? valor : valor?.alimento || valor?.detalle || '').trim()
    ).filter(Boolean))];
    if (categorias.has('ALERGIA ALIMENTARIA')) {
      detalles.push('Alergias alimentarias: ' + (alergiasInformadas.join(', ') || 'alimento por confirmar en ficha'));
    }
    const observaciones = String(alimentacion.detalle || salud.dietaDetalle || '').trim();
    if (observaciones) detalles.push('Observaciones alimentarias: ' + observaciones);
    if (!detalles.length) detalles.push('Dieta especial informada. Detalle por confirmar en ficha.');
    personas.push({ nombre: ficha.nombreCompleto || 'Nombre no registrado', detalles });
  }

  return { completas, pendientes, dietas, alergias, sinConsultar, tipos, personas };
}

function abrirDetalleDietas(resumen, nombreGrupo) {
  const dialogo = document.createElement('dialog');
  dialogo.setAttribute('aria-label', 'Dietas especiales y alergias alimentarias');
  dialogo.style.cssText = 'width:min(680px,calc(100% - 2rem));max-height:85vh;overflow:auto;padding:1rem';
  const titulo = document.createElement('h3');
  titulo.textContent = 'Dietas especiales y alergias alimentarias';

  const personas = [...resumen.personas].sort((a, b) =>
    a.nombre.localeCompare(b.nombre, 'es', { sensitivity: 'base' })
  );
  const listado = document.createElement('ol');
  const encabezado = ['Dietas especiales y alergias alimentarias', nombreGrupo].filter(Boolean).join(' · ');
  const estado = document.createElement('p');
  estado.setAttribute('role', 'status');
  const copiaManual = document.createElement('textarea');
  copiaManual.setAttribute('aria-label', 'Texto para copiar');
  copiaManual.readOnly = true;
  copiaManual.hidden = true;
  copiaManual.rows = 7;
  copiaManual.style.width = '100%';

  function botonCopiar(etiqueta, texto) {
    const boton = document.createElement('button');
    boton.type = 'button';
    boton.className = 'btn sec';
    boton.textContent = etiqueta;
    boton.onclick = async () => {
      copiaManual.hidden = true;
      try {
        await navigator.clipboard.writeText(texto);
        estado.textContent = 'Copiado. Pega el texto en el correo o WhatsApp.';
      } catch {
        copiaManual.value = texto;
        copiaManual.hidden = false;
        copiaManual.focus();
        copiaManual.select();
        estado.textContent = 'Texto seleccionado. Presiona Ctrl+C o usa Copiar en tu teléfono.';
      }
    };
    return boton;
  }

  for (const persona of personas) {
    const item = document.createElement('li');
    item.style.marginBottom = '.8rem';
    const nombre = document.createElement('strong');
    nombre.textContent = persona.nombre;
    const detalle = document.createElement('p');
    detalle.style.whiteSpace = 'pre-line';
    detalle.textContent = persona.detalles.join('\n');
    item.append(nombre, detalle, botonCopiar('Copiar esta persona',
      [encabezado, persona.nombre, ...persona.detalles].join('\n')));
    listado.append(item);
  }

  const cerrar = document.createElement('button');
  cerrar.type = 'button';
  cerrar.className = 'btn';
  cerrar.textContent = 'Cerrar';
  cerrar.onclick = () => dialogo.close();
  dialogo.addEventListener('close', () => dialogo.remove(), { once: true });

  dialogo.append(titulo, listado);
  if (resumen.sinConsultar) {
    const aviso = document.createElement('p');
    aviso.textContent = `Listado parcial. Hay ${resumen.sinConsultar} ficha(s) sin consultar.`;
    dialogo.append(aviso);
  }

  const textoCompleto = [
    encabezado,
    ...personas.map(persona => [persona.nombre, ...persona.detalles].join('\n')),
    ...(resumen.sinConsultar ? [`Listado parcial: ${resumen.sinConsultar} ficha(s) sin consultar.`] : [])
  ].join('\n\n');
  dialogo.append(botonCopiar('Copiar listado', textoCompleto), cerrar, estado, copiaManual);
  document.body.append(dialogo);
  dialogo.showModal();
}

async function renderMetricasNomina(nomina, bloque, nombreGrupo) {
  const metricas = document.createElement('section');
  metricas.className = 'card';

  const titulo = document.createElement('h4');
  titulo.textContent = 'RESUMEN DEL GRUPO';

  const tallas = new Map();
  for (const pasajero of nomina.pasajeros) {
    const talla = String(pasajero.talla || '').trim().toUpperCase() || 'SIN TALLA';
    tallas.set(talla, (tallas.get(talla) || 0) + 1);
  }

  const poleras = document.createElement('p');
  poleras.textContent = tallas.size
    ? 'Poleras · ' + [...tallas].map(([talla, cantidad]) => `${talla} ${cantidad}`).join(' · ')
    : 'Sin poleras registradas.';

  const estado = document.createElement('p');
  estado.setAttribute('role', 'status');
  estado.textContent = 'Calculando comidas especiales y estado de fichas…';
  metricas.append(titulo, poleras, estado);
  bloque.append(metricas);

  const resumen = resumirFichasNomina(await cargarFichasNomina(nomina));
  const desglose = [...resumen.tipos].sort(([a], [b]) => a.localeCompare(b, 'es'))
    .map(([tipo, cantidad]) => `${tipo} ${cantidad}`).join(' · ');
  estado.textContent = `Comidas especiales · ${resumen.dietas} pasajero(s)${desglose ? ' · ' + desglose : ''}`;

  const fichas = document.createElement('p');
  fichas.textContent = `Fichas completas ${resumen.completas} · Pendientes ${resumen.pendientes} · Alergias alimentarias ${resumen.alergias}`;
  metricas.append(fichas);
  if (resumen.personas.length) {
    const ver = document.createElement('button');
    ver.type = 'button';
    ver.className = 'btn sec';
    ver.textContent = 'Ver personas con dietas y alergias';
    ver.onclick = () => abrirDetalleDietas(resumen, nombreGrupo);
    metricas.append(ver);
  }

  if (resumen.sinConsultar) {
    const aviso = document.createElement('p');
    aviso.textContent = `Resultados parciales. No se pudieron consultar ${resumen.sinConsultar} ficha(s). Usa Actualizar para reintentar.`;
    metricas.append(aviso);
  }
}

let bibliotecaPdfManifiesto;

function cargarBibliotecaPdfManifiesto() {
  if (!bibliotecaPdfManifiesto) {
    bibliotecaPdfManifiesto = new Promise((resolve, reject) => {
      const script = document.createElement('script');
      script.src = 'https://cdn.jsdelivr.net/npm/jspdf@4.2.1/dist/jspdf.umd.min.js';
      script.onload = () => {
        const Pdf = globalThis.jspdf?.jsPDF;
        if (Pdf) resolve(Pdf);
        else reject(new Error('El generador PDF no está disponible.'));
      };
      script.onerror = () => {
        script.remove();
        reject(new Error('No se pudo cargar el generador PDF. Revisa la conexión y vuelve a intentarlo.'));
      };
      document.head.append(script);
    }).catch(error => {
      bibliotecaPdfManifiesto = null;
      throw error;
    });
  }
  return bibliotecaPdfManifiesto;
}

function dibujarHojaManifiesto({ logo, nombre, datos, tripulacion, pasajeros, pagina, total }) {
  const hoja = document.createElement('canvas');
  hoja.width = 2970;
  hoja.height = 2100;
  const ctx = hoja.getContext('2d');
  ctx.scale(10, 10);
  ctx.fillStyle = '#fff';
  ctx.fillRect(0, 0, 297, 210);
  ctx.fillStyle = '#161616';
  ctx.strokeStyle = '#444';
  ctx.lineWidth = 0.13;
  ctx.textBaseline = 'middle';

  function texto(valor, x, y, ancho, tam, negrita = false, centrado = false) {
    ctx.font = `${negrita ? 'bold ' : ''}${tam}px Arial, sans-serif`;
    ctx.textAlign = centrado ? 'center' : 'left';
    ctx.fillText(String(valor ?? '').replace(/\s+/g, ' ').trim().toLocaleUpperCase('es-CL'), x, y, ancho);
  }

  if (logo) {
    const escala = Math.min(32 / logo.naturalWidth, 14 / logo.naturalHeight);
    ctx.drawImage(logo, 9, 7, logo.naturalWidth * escala, logo.naturalHeight * escala);
  } else {
    texto('RAI TRAI TURISMO', 9, 13, 34, 3.2, true);
  }
  texto('AGENCIA DE VIAJES TURISMO RAITRAI', 148.5, 8, 204, 2.9, false, true);
  texto('MANIFIESTO DE PASAJEROS', 148.5, 13, 204, 4.5, true, true);
  texto(nombre, 148.5, 18.5, 204, 3.4, true, true);

  const columnas = [9, 70, 26, 34, 36, 12, 37, 55];
  const etiquetas = ['N.º', 'Nombre', 'Fecha nac.', 'Nacionalidad', 'Ocupación', 'Sexo', 'RUT / documento', 'País de residencia'];
  const altoFila = pasajeros.length > 38 ? 3.14 : 3.70;
  function fila(valores, y, anchos, alto, encabezado = false) {
    let x = 9;
    anchos.forEach((ancho, indice) => {
      ctx.strokeRect(x, y, ancho, alto);
      const centro = indice === 0 && anchos === columnas;
      texto(valores[indice], x + (centro ? ancho / 2 : 1.3), y + alto / 2,
        ancho - 2.6, encabezado ? 2.72 : 2.65, encabezado, centro);
      x += ancho;
    });
  }

  fila(datos, 22, [109, 55, 55, 60], 5.5, true);
  let y = 31;
  if (tripulacion.length) {
    texto('CONDUCTORES Y COORDINACIÓN', 9, y, 279, 2.9, true);
    y += 2.2;
    fila(etiquetas, y, columnas, 4, true);
    y += 4;
    for (const persona of tripulacion) {
      fila(persona, y, columnas, 3.75);
      y += 3.75;
    }
    y += 3.4;
  }
  texto('PASAJEROS', 9, y, 279, 2.9, true);
  y += 2.2;
  fila(etiquetas, y, columnas, 4, true);
  y += 4;
  for (const pasajero of pasajeros) {
    fila(pasajero, y, columnas, altoFila);
    y += altoFila;
  }
  texto(`Página ${pagina} de ${total}`, 148.5, 204, 80, 2.6, false, true);
  return hoja;
}


const ajustesManifiestoPorViaje = new Map();

function editarFilasManifiesto(doc, panel, pasajeros, tripulacion, transporte, guardar, cancelar) {
  const campos = ['Nombre', 'Fecha nac. (DD/MM/AAAA)', 'Nacionalidad', 'Ocupación',
    'Sexo', 'RUT / documento', 'País de residencia'];
  const form = doc.createElement('form');
  const datosTransporte = doc.createElement('fieldset');
  const tituloTransporte = doc.createElement('legend');
  tituloTransporte.textContent = 'DATOS DEL TRANSPORTE';
  datosTransporte.append(tituloTransporte);
  const entradas = [
    ['empresa', 'EMPRESA DE TRANSPORTE'],
    ['bus', 'NÚMERO DE BUS'],
    ['patente', 'PATENTE']
  ].map(([clave, nombre]) => {
    const etiqueta = doc.createElement('label');
    etiqueta.textContent = nombre + ' ';
    const entrada = doc.createElement('input');
    entrada.type = 'text';
    entrada.value = transporte[clave] ?? '';
    entrada.style.textTransform = 'uppercase';
    etiqueta.append(entrada);
    datosTransporte.append(etiqueta);
    return [clave, entrada];
  });
  form.append(datosTransporte);

  function boton(texto, accion) {
    const elemento = doc.createElement('button');
    elemento.type = 'button';
    elemento.textContent = texto;
    elemento.onclick = accion;
    return elemento;
  }

  function seccion(titulo, filas, permiteAgregar) {
    const bloque = doc.createElement('section');
    const encabezado = doc.createElement('h3');
    encabezado.textContent = titulo;
    const tabla = doc.createElement('table');
    const cabecera = tabla.createTHead().insertRow();
    for (const nombre of campos) {
      const th = doc.createElement('th');
      th.scope = 'col';
      th.textContent = nombre;
      cabecera.append(th);
    }
    if (permiteAgregar) cabecera.append(doc.createElement('th'));
    const cuerpo = tabla.createTBody();

    function agregar(valores, puedeQuitar) {
      const fila = cuerpo.insertRow();
      campos.forEach((nombre, indice) => {
        const entrada = doc.createElement('input');
        entrada.type = 'text';
        entrada.setAttribute('aria-label', nombre);
        entrada.value = valores[indice + 1] ?? '';
        entrada.maxLength = 160;
        entrada.required = indice === 0 && (!permiteAgregar || puedeQuitar);
        if (indice === 1) entrada.pattern = '[0-9]{2}/[0-9]{2}/[0-9]{4}';
        if (indice === 6) entrada.readOnly = true;
        fila.insertCell().append(entrada);
      });
      if (permiteAgregar) {
        const celda = fila.insertCell();
        if (puedeQuitar) celda.append(boton('Quitar', () => fila.remove()));
      }
    }

    filas.forEach(fila => agregar(fila, permiteAgregar && fila[4] === 'CONDUCTOR'));
    bloque.append(encabezado, tabla);
    if (permiteAgregar) bloque.append(boton('Agregar conductor', () => {
      agregar([0, '', '', '', 'CONDUCTOR', '', '', 'Chile'], true);
      const nueva = cuerpo.lastElementChild;
      const coordinador = [...cuerpo.rows].slice(0, -1).find(fila => fila.cells[7]?.firstElementChild === null);
      if (coordinador) cuerpo.insertBefore(nueva, coordinador);
      nueva.querySelector('input').focus();
    }));
    form.append(bloque);
    return () => [...cuerpo.rows].map((fila, indice) =>
      [indice + 1, ...[...fila.querySelectorAll('input')].map(entrada => entrada.value.trim())]
    );
  }

  const leerTripulacion = seccion('Conductores y coordinación', tripulacion, true);
  const leerPasajeros = seccion('Pasajeros del manifiesto', pasajeros, false);
  const aplicar = doc.createElement('button');
  aplicar.type = 'submit';
  aplicar.textContent = 'Aplicar cambios al manifiesto';
  form.append(aplicar, boton('Cancelar', cancelar));
  form.onsubmit = evento => {
    evento.preventDefault();
    const nuevoTransporte = Object.fromEntries(
      entradas.map(([clave, entrada]) => [clave, entrada.value.trim()])
    );
    guardar(leerPasajeros(), leerTripulacion(), nuevoTransporte);
  };
  panel.replaceChildren(form);
}

async function abrirManifiestoViaje(g) {
  const ventana = window.open('', '_blank');
  if (!ventana) {
    alert('Permite las ventanas emergentes para abrir el manifiesto.');
    return;
  }

  ventana.opener = null;
  ventana.document.title = 'Manifiesto de pasajeros';
  ventana.document.body.textContent = 'Cargando manifiesto…';

  try {
    const logo = new Image();
    logo.src = new URL('RaitraiLogo.png', document.baseURI).href;
    const [{ pasajeros: registros, coordinadores }] = await Promise.all([
      consultarNominaPortal('manifiestoPortalCoordinador', { grupoId: g.id }),
      logo.decode().catch(() => {})
    ]);
    if (!Array.isArray(registros)) throw new Error('El manifiesto no está disponible.');
    if (ventana.closed) return;

    const nombreGrupo = nombreOperativoGrupo(g);
    const fecha = valor => {
      const iso = toISO(valor || '');
      return /^\d{4}-\d{2}-\d{2}$/.test(iso) ? iso.split('-').reverse().join('/') : '';
    };

    const pasajerosBase = registros.map((registro, indice) => {
      const sexo = registro.sexo || '';
      const categoria = norm(sexo);
      return [
        indice + 1,
        registro.nombre,
        fecha(registro.fechaNacimiento),
        registro.nacionalidad,
        String(registro.ocupacion || '').replace(/_/g, ' ').toUpperCase(),
        ['masculino', 'm'].includes(categoria) ? 'M' :
          ['femenino', 'f'].includes(categoria) ? 'F' : sexo,
        registro.documento,
        'Chile'
      ];
    });

    const coord = typeof g.coordinadorNombre === 'string' ? g.coordinadorNombre :
      typeof g.coordinador === 'string' ? g.coordinador : '';
    const conductores = Array.isArray(g.conductores) ? g.conductores : [];
    const tripulacionBase = conductores.map((conductor, indice) => {
      const datos = conductor && typeof conductor === 'object' ? conductor : {};
      return [indice + 1, datos.nombre || (typeof conductor === 'string' ? conductor : ''),
        fecha(datos.fechaNacimiento), datos.nacionalidad, 'CONDUCTOR', datos.sexo,
        datos.documento || datos.rut, 'Chile'];
    });
    const equipo = Array.isArray(coordinadores) && coordinadores.length
      ? coordinadores : [{ nombre: coord }];
    for (const persona of equipo) {
      tripulacionBase.push([tripulacionBase.length + 1, persona.nombre || '',
        fecha(persona.fechaNacimiento), 'CHILENA', 'COORDINADOR',
        persona.sexo || '', persona.documento || '', 'CHILE']);
    }

    const claveAjustes = JSON.stringify([auth.currentUser?.uid, g.id]);
    const ajustes = ajustesManifiestoPorViaje.get(claveAjustes);
    const idsPasajeros = registros.map(registro => registro.inscripcionId || '');
    let pasajeros = pasajerosBase.map((fila, indice) => {
      const cambios = ajustes?.pasajeros.get(idsPasajeros[indice]);
      return cambios ? fila.map((valor, columna) => cambios[columna] ?? valor) : fila;
    });
    let tripulacion = ajustes?.tripulacion || tripulacionBase;

    const docManifiesto = ventana.document;
    docManifiesto.title = `Manifiesto de pasajeros · ${nombreGrupo}`;
    docManifiesto.documentElement.lang = 'es';
    const vistaMovil = docManifiesto.createElement('meta');
    vistaMovil.name = 'viewport';
    vistaMovil.content = 'width=device-width, initial-scale=1';
    const estilos = docManifiesto.createElement('style');
    estilos.textContent = `
      @page { size: A4 landscape; margin: 0; }
      body { margin: 0; background: #e8ebef; color: #161616; font: 15px Arial,sans-serif; }
      .acciones { padding: 12px; background: #fff; }
      .acciones button { padding: 9px 12px; margin: 0 8px 4px 0; }
      canvas { display:block; width:min(100%, 1200px); height:auto; margin:12px auto; }
      .editor { padding: 12px; background: #fff; overflow-x: auto; }
      .editor table { margin-bottom: 12px; border-collapse: collapse; }
      .editor th, .editor td { padding: 4px; text-align: left; }
      .editor input { min-width: 9rem; width: 100%; box-sizing: border-box; padding: 5px; }
      .editor button { margin: 6px; }
      @media print {
        body { background:#fff; }
        .acciones, .editor { display:none; }
        canvas { width:297mm; height:209.8mm; margin:0; break-inside:avoid; }
        canvas + canvas { break-before:page; }
      }
    `;
    docManifiesto.head.append(vistaMovil, estilos);
    const acciones = docManifiesto.createElement('div');
    acciones.className = 'acciones';
    const descargar = docManifiesto.createElement('button');
    descargar.textContent = 'Descargar PDF';
    const imprimir = docManifiesto.createElement('button');
    imprimir.textContent = 'Imprimir';
    imprimir.onclick = () => ventana.print();
    const editar = docManifiesto.createElement('button');
    editar.textContent = 'Editar manifiesto';
    acciones.append(descargar, imprimir, editar);
    const editor = docManifiesto.createElement('div');
    editor.className = 'editor';
    editor.hidden = true;

    const estadoPdf = docManifiesto.createElement('div');
    acciones.append(estadoPdf);
    docManifiesto.body.replaceChildren(acciones, editor);

    let transporte = ajustes?.transporte ?? {
      empresa: g.empresaTransporte || '',
      bus: g.numeroBus ?? (typeof g.bus === 'string' ? g.bus : ''),
      patente: g.patenteBus || g.patente || ''
    };
    let hojas = [];
    function renderManifiesto() {
      hojas.forEach(hoja => hoja.remove());
      const paginas = [];
      let tripulantesUsados = 0;
      let pasajerosUsados = 0;
      do {
        const equipo = tripulacion.slice(tripulantesUsados, tripulantesUsados + 20);
        tripulantesUsados += equipo.length;
        const disponible = 199.5 - 37.2 - (equipo.length ? 9.6 + equipo.length * 3.75 : 0);
        let capacidad = Math.min(45, pasajeros.length - pasajerosUsados);
        while (capacidad * (capacidad > 38 ? 3.14 : 3.70) > disponible) capacidad--;
        paginas.push({ equipo, lista: pasajeros.slice(pasajerosUsados, pasajerosUsados + capacidad) });
        pasajerosUsados += capacidad;
      } while (tripulantesUsados < tripulacion.length || pasajerosUsados < pasajeros.length);

      const datos = [
        `Empresa: ${transporte.empresa}`,
        `Bus: ${transporte.bus}`,
        `Patente: ${transporte.patente}`,
        `Fecha: ${fecha(g.fechaInicio)}`
      ];
      hojas = paginas.map(({ equipo, lista }, indice) => {
        const hoja = dibujarHojaManifiesto({
          logo: logo.naturalWidth ? logo : null, nombre: nombreGrupo, datos, tripulacion: equipo,
          pasajeros: lista, pagina: indice + 1, total: paginas.length
        });
        hoja.setAttribute('role', 'img');
        hoja.setAttribute('aria-label', `Manifiesto de pasajeros, página ${indice + 1} de ${paginas.length}`);
        docManifiesto.body.append(hoja);
        return hoja;
      });
    }

    renderManifiesto();
    editar.onclick = () => {
      editor.hidden = false;
      editar.disabled = descargar.disabled = imprimir.disabled = true;
      const cerrarEditor = () => {
        editor.hidden = true;
        editor.replaceChildren();
        editar.disabled = descargar.disabled = imprimir.disabled = false;
      };
      editarFilasManifiesto(docManifiesto, editor, pasajeros, tripulacion, transporte, (nuevosPasajeros, nuevoEquipo, nuevoTransporte) => {
        pasajeros = nuevosPasajeros;
        tripulacion = nuevoEquipo;
        transporte = nuevoTransporte;
        const correcciones = new Map();
        pasajeros.forEach((fila, indice) => {
          const id = idsPasajeros[indice];
          if (!id) return;
          const cambios = {};
          fila.forEach((valor, columna) => {
            if (columna && valor !== String(pasajerosBase[indice][columna] ?? '').trim()) cambios[columna] = valor;
          });
          correcciones.set(id, cambios);
        });
        ajustesManifiestoPorViaje.set(claveAjustes, { pasajeros: correcciones, tripulacion, transporte });
        cerrarEditor();
        renderManifiesto();
        estadoPdf.textContent = 'Cambios aplicados. Descarga el PDF para conservar esta versión.';
      }, cerrarEditor);
    };

    descargar.onclick = async () => {
      descargar.disabled = true;
      estadoPdf.textContent = 'Generando PDF…';
      try {
        const Pdf = await cargarBibliotecaPdfManifiesto();
        if (ventana.closed) return;
        const pdf = new Pdf({ orientation: 'landscape', unit: 'mm', format: 'a4', compress: true });
        for (const [indice, hoja] of hojas.entries()) {
          if (indice) pdf.addPage('a4', 'landscape');
          pdf.addImage(hoja, 'JPEG', 0, 0, 297, 210, undefined, 'FAST');
        }
        const url = ventana.URL.createObjectURL(pdf.output('blob'));
        const enlace = docManifiesto.createElement('a');
        enlace.href = url;
        enlace.download = `Manifiesto-${slug(nombreGrupo) || 'pasajeros'}.pdf`;
        acciones.append(enlace);
        enlace.click();
        enlace.remove();
        ventana.setTimeout(() => ventana.URL.revokeObjectURL(url), 60000);
        estadoPdf.textContent = '';
      } catch (error) {
        estadoPdf.textContent = error.message || 'No se pudo descargar el PDF. Puedes usar Imprimir.';
      } finally {
        descargar.disabled = false;
      }
    };
  } catch (error) {
    if (!ventana.closed) ventana.document.body.textContent = error.message || 'No se pudo abrir el manifiesto.';
  }
}

async function renderNominaCoordinador(g, pane, refrescar = false, alActualizar = null) {
  if (!g || !pane) return;

  const bloque = document.createElement('div');
  bloque.className = 'act';

  const encabezado = document.createElement('div');
  encabezado.className = 'rowflex';

  const titulo = document.createElement('h4');
  titulo.textContent = 'NÓMINA DEL GRUPO';

  const actualizar = document.createElement('button');
  actualizar.type = 'button';
  actualizar.className = 'btn sec';
  actualizar.textContent = 'Actualizar';
  actualizar.disabled = true;
  actualizar.onclick = () => renderNominaCoordinador(g, pane, true, alActualizar);

  const estado = document.createElement('p');
  estado.className = 'muted';
  estado.setAttribute('role', 'status');
  estado.textContent = 'Cargando nómina…';

  const usuario = auth.currentUser;
  const seguro = crearBotonSeguroMedico({
    vigente: () => bloque.isConnected && pane.firstElementChild === bloque && auth.currentUser === usuario,
    consultar: (datos, opciones) =>
      consultarNominaPortal('seguroMedicoPortalCoordinador', { grupoId: g.id, ...datos }, opciones)
  });
  seguro.className = 'btn sec';
  encabezado.append(titulo, actualizar, seguro);
  bloque.append(encabezado, estado);
  pane.replaceChildren(bloque);

  try {
    const nomina = await cargarDatosNomina(g, refrescar);
    const { grupoVentasId, pasajeros } = nomina;

    if (pane.firstElementChild !== bloque) return;
    estado.textContent = pasajeros.length
      ? `Integrantes · ${pasajeros.length}`
      : 'Sin integrantes disponibles.';

    // Actualiza también el encabezado y Hoteles, sin modificar el historial.
    if (typeof alActualizar === 'function') {
      void alActualizar().catch(error => console.warn('[PAX] No se pudo refrescar el resumen.', error));
    }

    void renderMetricasNomina(nomina, bloque, nombreOperativoGrupo(g));

    for (const pasajero of pasajeros) {
      const fila = document.createElement('div');
      fila.className = 'card rtNominaPasajero';

      const nombre = document.createElement('strong');
      nombre.textContent = pasajero.nombre;
      fila.append(nombre);

      if (pasajero.talla) {
        const talla = document.createElement('span');
        talla.className = 'rtNominaTalla';
        talla.textContent = `Polera ${pasajero.talla}`;
        fila.append(talla);
      }

      const boton = document.createElement('button');
      boton.type = 'button';
      boton.className = 'btn sec';
      boton.textContent = 'Ver ficha';
      boton.setAttribute('aria-label', `Ver ficha de ${pasajero.nombre}`);
      boton.onclick = () => abrirFichaDesdeNomina(g.id, pasajero, boton);

      fila.append(boton);
      bloque.append(fila);
    }
  } catch (error) {
    estado.textContent = error.message;
  } finally {
    actualizar.disabled = false;
  }
}

/* ====== VISTA GRUPO ====== */
const RT_DOCUMENTOS_PERFIL = [
  ['foto', 'Foto de perfil'],
  ['antecedentes', 'Certificado de antecedentes'],
  ['inhabilidad', 'Certificado de inhabilidad para trabajar con menores'],
  ['primerosAuxilios', 'Certificado de primeros auxilios'],
  ['carnetAnverso', 'Carnet de identidad · anverso'],
  ['carnetReverso', 'Carnet de identidad · reverso']
];

async function llamarApiPerfil(action, data = {}) {
  const usuario = auth.currentUser;
  if (!usuario) throw new Error('Inicia sesión para abrir tu perfil.');

  const token = await usuario.getIdToken();
  const respuesta = await fetch(
    'https://southamerica-west1-sist-op-rt.cloudfunctions.net/controlCoordinadoresApi',
    {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${token}`
      },
      body: JSON.stringify({
        action,
        data,
        requestId: crypto.randomUUID()
      })
    }
  );

  const resultado = await respuesta.json().catch(() => ({}));

  if (!respuesta.ok || !resultado.ok) {
    throw new Error(resultado.error || 'No se pudo completar la operación.');
  }

  return resultado;
}

function fechaPerfilISO(valor) {
  return String(valor ?? '').match(/^\d{4}-\d{2}-\d{2}/)?.[0] || '';
}

function textoVigenciaPerfil(meta, vencimiento) {
  if (!meta) return 'Faltante';

  const vence = fechaPerfilISO(vencimiento);
  if (!vence) return 'Sin vigencia informada';

  const { ano, mes, dia } = obtenerFechaChile();
  const hoy = `${ano}-${String(mes).padStart(2, '0')}-${String(dia).padStart(2, '0')}`;
  const dias = (Date.parse(vence) - Date.parse(hoy)) / 86400000;

  if (dias < 0) return `Vencido · ${dmy(vence)}`;
  if (dias <= 30) return `Por vencer · ${dmy(vence)}`;
  return `Vigente hasta ${dmy(vence)}`;
}

async function prepararArchivoPerfil(file, tipo) {
  const carnet = tipo.startsWith('carnet');
  const max = (carnet ? 12 : tipo === 'foto' ? 5 : 10) * 1024 * 1024;
  const imagenes = ['image/jpeg', 'image/png', 'image/webp'];
  const permitidos = carnet || tipo === 'foto'
    ? imagenes
    : [...imagenes, 'application/pdf'];

  if (!permitidos.includes(file.type)) {
    throw new Error('Selecciona un archivo en un formato admitido.');
  }

  if (!file.size || file.size > max) {
    throw new Error(`Selecciona un archivo de hasta ${max / 1024 / 1024} MB.`);
  }

  let contenido = file;
  let mime = file.type;

  if (carnet) {
    const url = URL.createObjectURL(file);

    try {
      const imagen = new Image();
      await new Promise((resolve, reject) => {
        imagen.onload = resolve;
        imagen.onerror = () => reject(new Error('No se pudo abrir la imagen.'));
        imagen.src = url;
      });

      const escala = Math.min(1, 1200 / Math.max(imagen.width, imagen.height));
      const canvas = document.createElement('canvas');
      canvas.width = Math.max(1, Math.round(imagen.width * escala));
      canvas.height = Math.max(1, Math.round(imagen.height * escala));

      const ctx = canvas.getContext('2d');
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, canvas.width, canvas.height);
      ctx.drawImage(imagen, 0, 0, canvas.width, canvas.height);

      let comprimida = null;
      for (const calidad of [0.88, 0.75, 0.6, 0.45, 0.3]) {
        comprimida = await new Promise(resolve =>
          canvas.toBlob(resolve, 'image/jpeg', calidad)
        );
        if (comprimida?.size <= 180000) break;
      }

      if (!comprimida || comprimida.size > 180000) {
        throw new Error('La imagen del carnet es demasiado grande.');
      }

      contenido = comprimida;
      mime = 'image/jpeg';
    } finally {
      URL.revokeObjectURL(url);
    }
  }

  const base64 = await new Promise((resolve, reject) => {
    const lector = new FileReader();
    lector.onload = () => resolve(String(lector.result).split(',')[1]);
    lector.onerror = () => reject(new Error('No se pudo leer el archivo.'));
    lector.readAsDataURL(contenido);
  });

  return {
    nombre: carnet ? `${tipo}.jpg` : file.name,
    mime,
    base64
  };
}

function crearCampoPerfil(texto, tipo, valor = '') {
  const label = document.createElement('label');
  label.className = 'rtPerfilCampo';
  label.append(document.createTextNode(texto));

  const input = document.createElement(tipo === 'textarea' ? 'textarea' : 'input');

  if (tipo !== 'textarea') input.type = tipo;
  if (tipo !== 'file') input.value = valor;

  label.append(input);
  return { label, input };
}

async function abrirDocumentoPerfil(coordinadorId, tipo, nombre) {
  const resultado = await llamarApiPerfil('myFileRead', { coordinadorId, tipo });
  const admitidos = ['application/pdf', 'image/jpeg', 'image/png', 'image/webp'];
  const mime = admitidos.includes(resultado.mime)
    ? resultado.mime
    : 'application/octet-stream';

  const bytes = Uint8Array.from(atob(resultado.base64), letra => letra.charCodeAt(0));
  const url = URL.createObjectURL(new Blob([bytes], { type: mime }));
  const link = document.createElement('a');
  link.href = url;
  link.download = nombre || tipo;
  document.body.append(link);
  link.click();
  link.remove();

  setTimeout(() => URL.revokeObjectURL(url), 60000);
}

function calcularRenovacionPerfil(tipo, valorEmision) {
  const emision = fechaPerfilISO(valorEmision);
  if (!emision) return '';

  const fecha = new Date(`${emision}T12:00:00Z`);
  if (!Number.isFinite(fecha.getTime())) return '';

  if (tipo === 'antecedentes' || tipo === 'inhabilidad') {
    const dias = tipo === 'antecedentes' ? 60 : 90;
    fecha.setUTCDate(fecha.getUTCDate() + dias);
    return fecha.toISOString().slice(0, 10);
  }

  if (tipo === 'primerosAuxilios') {
    const ano = fecha.getUTCFullYear() + 2;
    const mes = fecha.getUTCMonth();
    const dia = fecha.getUTCDate();
    const ultimoDia = new Date(Date.UTC(ano, mes + 1, 0)).getUTCDate();

    return new Date(Date.UTC(ano, mes, Math.min(dia, ultimoDia)))
      .toISOString().slice(0, 10);
  }

  return '';
}

function crearDocumentoPerfil(perfil, tipo, titulo) {
  const foto = tipo === 'foto';
  const carnet = tipo.startsWith('carnet');
  const meta = perfil.documentos?.[tipo];
  const certificado = !foto && !carnet;
  const venceActual = certificado
    ? calcularRenovacionPerfil(tipo, meta?.emision)
    : carnet
      ? perfil.carnetVence || meta?.vence || ''
      : '';

  const form = document.createElement('form');
  form.className = 'card rtPerfilForm';

  const encabezado = document.createElement('h4');
  encabezado.textContent = titulo;
  form.append(encabezado);

  if (foto && perfil.fotoURL) {
    const imagen = document.createElement('img');
    imagen.className = 'rtPerfilFoto';
    imagen.alt = 'Foto de perfil';
    imagen.src = perfil.fotoURL;
    form.append(imagen);
  }

  const estado = document.createElement('p');
  estado.className = 'muted';
  estado.textContent = foto
    ? (perfil.fotoURL ? 'Foto cargada' : 'Sin foto')
    : certificado && meta && !fechaPerfilISO(meta.emision)
      ? 'Falta fecha de emisión'
      : textoVigenciaPerfil(meta, venceActual);
  form.append(estado);

  const mensaje = document.createElement('p');
  mensaje.setAttribute('role', 'status');

  if (meta) {
    const abrir = document.createElement('button');
    abrir.type = 'button';
    abrir.className = 'btn sec';
    abrir.textContent = 'Descargar archivo';

    abrir.onclick = async () => {
      abrir.disabled = true;
      mensaje.textContent = '';

      try {
        await abrirDocumentoPerfil(perfil.id, tipo, meta.nombre);
      } catch (error) {
        mensaje.textContent = error.message;
      } finally {
        abrir.disabled = false;
      }
    };

    form.append(abrir);
  }

  const archivo = crearCampoPerfil('Seleccionar archivo', 'file');
  archivo.input.accept = foto || carnet
    ? 'image/jpeg,image/png,image/webp'
    : 'application/pdf,image/jpeg,image/png,image/webp';
  archivo.input.required = foto || !meta;
  form.append(archivo.label);

  const emision = crearCampoPerfil(
    'Fecha de emisión',
    'date',
    fechaPerfilISO(meta?.emision)
  );

  const vence = crearCampoPerfil(
    carnet ? 'Vencimiento del carnet' : 'Próxima renovación',
    'date',
    fechaPerfilISO(venceActual)
  );

  if (certificado) {
    emision.input.required = true;
    vence.input.readOnly = true;

    const actualizarRenovacion = () => {
      vence.input.value = calcularRenovacionPerfil(tipo, emision.input.value);
    };

    emision.input.addEventListener('input', actualizarRenovacion);
    emision.input.addEventListener('change', actualizarRenovacion);
    form.append(emision.label, vence.label);
  }

  if (carnet) {
    vence.input.required = true;
    form.append(vence.label);
  }

  const guardar = document.createElement('button');
  guardar.type = 'submit';
  guardar.className = 'btn ok';
  guardar.textContent = 'Guardar';
  form.append(guardar, mensaje);

  form.onsubmit = async event => {
    event.preventDefault();
    guardar.disabled = true;
    mensaje.textContent = 'Guardando…';

    try {
      const data = {
        coordinadorId: perfil.id,
        tipo,
        emision: emision.input.value,
        vence: vence.input.value
      };

      const file = archivo.input.files[0];
      if (file) data.archivo = await prepararArchivoPerfil(file, tipo);

      await llamarApiPerfil('myAssetSave', data);

      archivo.input.value = '';
      archivo.input.required = foto;
      mensaje.textContent = 'Guardado. Abre Perfil nuevamente para ver el archivo actualizado.';

      if (!foto) {
        estado.textContent = textoVigenciaPerfil(
          { nombre: file?.name || meta?.nombre },
          vence.input.value
        );
      }
    } catch (error) {
      mensaje.textContent = error.message;
    } finally {
      guardar.disabled = false;
    }
  };

  return form;
}

function crearFormularioDatosPerfil(perfil) {
  const form = document.createElement('form');
  form.className = 'card rtPerfilForm';

  const campos = [
    ['nombre', 'Nombre', 'text'],
    ['correo', 'Correo electrónico', 'email'],
    ['rut', 'RUT', 'text'],
    ['fechaNacimiento', 'Fecha de nacimiento', 'date'],
    ['telefono', 'Teléfono', 'tel'],
    ['direccion', 'Dirección', 'text'],
    ['ciudadResidencia', 'Ciudad de residencia', 'text'],
    ['celularMarcaModelo', 'Marca y modelo del celular', 'text'],
    ['tallaPolera', 'Talla de polera', 'text'],
    ['sexo', 'Sexo', 'text'],
    ['notas', 'Información adicional', 'textarea'],
    ['banco', 'Banco', 'text'],
    ['tipoCuenta', 'Tipo de cuenta', 'text'],
    ['numeroCuenta', 'Número de cuenta', 'text']
  ];

  const inputs = {};

  for (const [campo, etiqueta, tipo] of campos) {
    const valor = tipo === 'date'
      ? fechaPerfilISO(perfil[campo])
      : perfil[campo] ?? '';
    const { label, input } = crearCampoPerfil(etiqueta, tipo, valor);

    if (campo === 'nombre' || campo === 'correo') input.readOnly = true;
    if (campo === 'tallaPolera') input.placeholder = 'XS, S, M, L, XL o XXL';
    if (campo === 'sexo') input.placeholder = 'hombre, mujer o sin_informar';

    inputs[campo] = input;
    form.append(label);
  }

  const guardar = document.createElement('button');
  guardar.type = 'submit';
  guardar.className = 'btn ok';
  guardar.textContent = 'Guardar mis datos';

  const mensaje = document.createElement('p');
  mensaje.setAttribute('role', 'status');
  form.append(guardar, mensaje);

  form.onsubmit = async event => {
    event.preventDefault();
    guardar.disabled = true;
    mensaje.textContent = 'Guardando…';

    try {
      const banco = ['banco', 'tipoCuenta', 'numeroCuenta'];
      const valores = {};
      const antes = {};

      for (const [campo, input] of Object.entries(inputs)) {
        if (input.readOnly || banco.includes(campo)) continue;

        const anterior = campo === 'fechaNacimiento'
          ? fechaPerfilISO(perfil[campo])
          : String(perfil[campo] ?? '');

        if (input.value.trim() === anterior) continue;

        valores[campo] = input.value.trim();
        antes[campo] = perfil[campo] ?? '';
      }

      const bancoEditado = banco.some(campo =>
        inputs[campo].value.trim() !== String(perfil[campo] ?? '')
      );

      if (bancoEditado) {
        for (const campo of banco) {
          valores[campo] = inputs[campo].value.trim();
          antes[campo] = perfil[campo] ?? '';
        }
        antes.datosTransferir = perfil.datosTransferir ?? '';
      }

      if (!Object.keys(valores).length) {
        mensaje.textContent = 'Tus datos están al día.';
        return;
      }

      await llamarApiPerfil('myProfileSave', {
        coordinadorId: perfil.id,
        valores,
        antes,
        bancoEditado
      });

      const resultado = await llamarApiPerfil('myProfileGet');
      Object.assign(perfil, resultado.perfil);

      for (const [campo, input] of Object.entries(inputs)) {
        input.value = campo === 'fechaNacimiento'
          ? fechaPerfilISO(perfil[campo])
          : perfil[campo] ?? '';
      }

      mensaje.textContent = 'Datos guardados.';
    } catch (error) {
      mensaje.textContent = error.message;
    } finally {
      guardar.disabled = false;
    }
  };

  return form;
}

async function renderPerfilPortal(panel) {
  panel.textContent = 'Cargando perfil…';

  try {
    const { perfil } = await llamarApiPerfil('myProfileGet');
    panel.replaceChildren();

    const titulo = document.createElement('h3');
    titulo.textContent = 'Mi perfil';
    panel.append(titulo, crearFormularioDatosPerfil(perfil));
    agregarBotonFondosPersonales(panel);

    const documentos = document.createElement('h3');
    documentos.textContent = 'Foto y documentos';
    panel.append(documentos);

    for (const [tipo, nombre] of RT_DOCUMENTOS_PERFIL) {
      panel.append(crearDocumentoPerfil(perfil, tipo, nombre));
    }

    const viajes = document.createElement('h3');
    viajes.textContent = 'Mis viajes';
    panel.append(viajes);

    const propios = (state.ordenados || []).filter(grupo =>
      grupoPerteneceCoordinador(grupo, { id: perfil.id }, auth.currentUser) &&
      viajeVisibleParaCoordinador(grupo, { id: perfil.id }, auth.currentUser)
    );

    if (!propios.length) {
      const aviso = document.createElement('p');
      aviso.textContent = 'No tienes viajes visibles en el año operativo seleccionado.';
      panel.append(aviso);
      return;
    }

    const lista = document.createElement('ul');
    for (const grupo of propios) {
      const item = document.createElement('li');
      item.textContent = [
        nombreOperativoGrupo(grupo),
        grupo.destino,
        [dmy(toISO(grupo.fechaInicio)), dmy(toISO(grupo.fechaFin))]
          .filter(Boolean).join(' al ')
      ].filter(Boolean).join(' · ');

      lista.append(item);
    }
    panel.append(lista);
  } catch (error) {
    panel.textContent = error.message;
  }
}

async function renderOneGroup(
  g,
  preferDate
) {
  const cont =
    document.getElementById(
      'grupos'
    );

  if (!cont) {
    return;
  }

  const rtGeneracion=++rtGeneracionGrupo;
  rtControlPortal?.detenerGrupo();
  rtDatosPendientes=null;

  if (!g) {
    cont.innerHTML =
      `
        <p class="muted">
          NO HAY VIAJES.
        </p>
      `;

    return;
  }

  g =
    await ensureGrupoDetalleLoaded(
      g
    );

  if(rtGeneracion!==rtGeneracionGrupo)return;
  cont.innerHTML='';
  reemplazarGrupoEnEstado(g);
  localStorage.setItem('rt_last_group', g.id);

  const name =
   nombreOperativoGrupo(g);
  const code=(g.numeroNegocio||'')+(g.identificador?('-'+g.identificador):'');
  const rango = `${dmy(g.fechaInicio||'')} — ${dmy(g.fechaFin||'')}`;

  /* ——— VIAJE / PAX REAL ——— */
  const paxPlan = paxOf(g);
  const real = paxRealOf(g);
  const { A: A_real, E: E_real } = paxBreakdown(g);
  const isStartDay = isToday(g.fechaInicio);
  const viaje = g.viaje || {};
  const viajeEstado = viaje.estado || (viaje.fin?.at ? 'FINALIZADO' : (viaje.inicio?.at ? 'EN_CURSO' : 'PENDIENTE'));
  const started  = (viajeEstado === 'EN_CURSO') || !!viaje.inicio?.at;
  const finished = (viajeEstado === 'FINALIZADO') || !!viaje.fin?.at;

  const header = document.createElement('div');
  header.className = 'group-card';
   
  const topInfo = `
    <h3>${(name||'').toUpperCase()} · CÓDIGO: (${code})</h3>
    <div class="grid-mini">
      <div class="lab">DESTINO</div><div>${(g.destino||'—').toUpperCase()}</div>
      <div class="lab">GRUPO</div><div>${(name||'').toUpperCase()}</div>
      <div class="lab">PAX TOTAL</div>
      <div data-pax-nomina>${fmtPaxPlan(paxPlan, g)}${real ? ` <span class="muted">(A:${A_real} · E:${E_real})</span>` : ''} <span class="muted">· CONSULTANDO NÓMINA…</span></div>
      <div class="lab">PROGRAMA</div><div>${(g.programa||'—').toUpperCase()}</div>
      <div class="lab">FECHAS</div><div>${rango}</div>
    </div>
   
    <div class="rowflex" style="margin-top:.6rem;gap:.5rem;flex-wrap:wrap">
      <input id="searchTrips" type="text" placeholder="BUSCADOR EN RESUMEN, ITINERARIO Y GASTOS..." style="flex:1"/>
    </div>
  `;
   
  // Botón INICIO (full width, verde)
  const btnInicioHtml = (!started)
    ? `<button id="btnInicioViaje" class="btn ok" style="width:100%;"${isStartDay ? '' : ' title="No es el día de inicio. Se pedirá confirmación."'}>INICIO DE VIAJE</button>`
    : '';
  
  // Botón RESTABLECER (solo STAFF) – gris, full width, debajo del inicio
  const btnResetInicioHtml = state.is
    ? `<button id="btnResetInicio" class="btn" style="width:100%;background:#64748b;color:#fff;">RESTABLECER VIAJE COMPLETO</button>`
    : '';

   
  // Botón TERMINAR (si está en curso)
  const btnTerminarHtml = (started && !finished)
    ? `<button id="btnTerminoViaje" class="btn warn" style="width:100%;">TERMINAR VIAJE</button>`
    : '';
   
  // Info finalizado + botón reabrir cierre (STAFF)
  const finHtml = (finished)
    ? `
      <div class="muted">VIAJE FINALIZADO${viaje?.fin?.rendicionOk ? ' · RENDICIÓN HECHA' : ''}${viaje?.fin?.boletaOk ? ' · BOLETA ENTREGADA' : ''}</div>
      ${state.is ? `<button id="btnReabrirCierre" class="btn sec">RESTABLECER CIERRE</button>` : ''}`
    : '';
   
  header.innerHTML = `
    ${topInfo}
    <div class="rowflex" style="margin-top:.4rem;gap:.5rem;align-items:stretch;flex-wrap:wrap;flex-direction:column">
      ${btnInicioHtml}
      ${btnResetInicioHtml}
      ${btnTerminarHtml}
      ${finHtml}
    </div>
   
    <!-- HISTORIAL DEL VIAJE -->
    <div id="viajeHistoryBox" class="act" style="margin-top:.6rem">
      <h4>HISTORIAL DEL VIAJE</h4>
      <div class="muted">CARGANDO…</div>
    </div>
  `;
  cont.appendChild(header);
  const actualizarEncabezadoPax = resumen => {
    const elemento = header.querySelector('[data-pax-nomina]');
    if (!elemento || !header.isConnected) return;
    elemento.innerHTML = resumen
      ? `<strong>${resumen.total}</strong> <span class="muted">(A:${resumen.A.total} · E:${resumen.E.total}${resumen.sinTipo ? ` · SIN CLASIFICAR:${resumen.sinTipo}` : ''})</span>`
      : `${fmtPaxPlan(paxPlan, g)}${real ? ` <span class="muted">(A:${A_real} · E:${E_real})</span>` : ''} <span class="muted">· NÓMINA NO DISPONIBLE</span>`;
  };
   
  // Handlers (únicos)
  const btnIV = header.querySelector('#btnInicioViaje');
  if (btnIV) btnIV.onclick = () => openInicioViajeModal(g);
   
  const btnTV = header.querySelector('#btnTerminoViaje');
  if (btnTV) btnTV.onclick = () => openTerminoViajeModal(g);
   
  const btnRY = header.querySelector('#btnReabrirCierre');
  if (btnRY) btnRY.onclick = () => staffReopenCierre(g);
   
  // RESTABLECER (antes "Restablecer inicio")
  const btnR0 = header.querySelector('#btnResetInicio');
  if (btnR0) btnR0.onclick = async () => { await resetViajeCompleto(g); };

  const histBox = header.querySelector('#viajeHistoryBox');
  renderViajeHistory(g, histBox);

  const tabs =
    document.createElement(
      "div"
    );
  
  tabs.innerHTML = `

    <div class="group-tabs">
      <button id="tabResumen" class="btn sec" type="button">RESUMEN</button>
      <button id="tabPerfil" class="btn sec" type="button">PERFIL</button>
      <button id="tabItin" class="btn sec" type="button">ITINERARIO</button>
      <button id="tabNomina" class="btn sec" type="button">NÓMINA</button>
      <button id="btnManifiesto" class="btn sec" type="button">MANIFIESTO</button>
      <button id="tabDocs" class="btn sec" type="button">DOCUMENTOS</button>
      <button id="tabNfc" class="btn sec" type="button">NFC / PULSERAS</button>
      <button id="tabEncuesta" class="btn sec" type="button">ENCUESTA</button>
      <button id="tabFin" class="btn sec" type="button">FINANZAS</button>
    </div>

    <div id="paneResumen"></div>
    <div id="panePerfil" class="rtPerfilPanel" style="display:none"></div>
  
    <div
      id="paneNomina"
      style="display:none"
    ></div>
  
    <div
      id="paneDocs"
      style="display:none"
    ></div>
  
    <div
      id="paneItin"
      style="display:none"
    ></div>
  
    <div
      id="paneNfc"
      style="display:none"
    ></div>
  
    <div
      id="paneEncuesta"
      style="display:none"
    ></div>
  
    <div
      id="paneFin"
      style="display:none"
    ></div>
  `;
  
  cont.appendChild(
    tabs
  );
  
  const panes = {
    perfil: tabs.querySelector("#panePerfil"),
    resumen:
      tabs.querySelector(
        "#paneResumen"
      ),
  
    nomina:
      tabs.querySelector(
        "#paneNomina"
      ),
  
    docs:
      tabs.querySelector(
        "#paneDocs"
      ),
  
    itin:
      tabs.querySelector(
        "#paneItin"
      ),
  
    nfc:
      tabs.querySelector(
        "#paneNfc"
      ),
  
    encuesta:
      tabs.querySelector(
        "#paneEncuesta"
      ),
  
    fin:
      tabs.querySelector(
        "#paneFin"
      )
  };
  
  const buttons = {
    perfil: tabs.querySelector("#tabPerfil"),
    resumen:
      tabs.querySelector(
        "#tabResumen"
      ),
  
    nomina:
      tabs.querySelector(
        "#tabNomina"
      ),
  
    docs:
      tabs.querySelector(
        "#tabDocs"
      ),
  
    itin:
      tabs.querySelector(
        "#tabItin"
      ),
  
    nfc:
      tabs.querySelector(
        "#tabNfc"
      ),
  
    encuesta:
      tabs.querySelector(
        "#tabEncuesta"
      ),
  
    fin:
      tabs.querySelector(
        "#tabFin"
      )
  };
  
  // Alias para conservar el código existente.
  const paneResumen =
    panes.resumen;
  
  const paneItin =
    panes.itin;
  
  const paneFin =
    panes.fin;
  
  const paneDocs =
    panes.docs;
  
  const paneNomina =
    panes.nomina;
  
  const paneNfc =
    panes.nfc;
  
  const paneEncuesta =
    panes.encuesta;
  
  const btnResumen =
    buttons.resumen;
  
  const btnItin =
    buttons.itin;
  
  const btnFin =
    buttons.fin;
  
  const btnDocs =
    buttons.docs;
  
  const btnNomina =
    buttons.nomina;

  tabs.querySelector('#btnManifiesto').onclick = () => abrirManifiestoViaje(g);
  
  const btnNfc =
    buttons.nfc;
  
  const btnEncuesta =
    buttons.encuesta;
  
  const lazyLoaded = {
    docs: false,
    nomina: false,
    nfc: false,
    encuesta: false
  };
  
  const setTabLabel =
    (
      btn,
      base,
      n
    ) => {
      const q =
        String(
          state.groupQ ||
          ""
        ).trim();
  
      btn.textContent =
        q && n > 0
          ? `${base} (${n})`
          : base;
    };
  
  const show =
    async tabName => {
      const selected =
        tabName ||
        "resumen";
  
      state.lastTab =
        selected;
  
      Object.entries(
        panes
      ).forEach(
        ([
          nombre,
          panel
        ]) => {
          panel.style.display =
            nombre === selected
              ? ""
              : "none";
        }
      );
  
      Object.entries(
        buttons
      ).forEach(
        ([
          nombre,
          button
        ]) => {
          button.classList.toggle(
            "active",
            nombre === selected
          );
        }
      );

      if (selected === "perfil") {
        await renderPerfilPortal(panes.perfil);
      }
  
      if (
        selected === "docs" &&
        !lazyLoaded.docs
      ) {
        lazyLoaded.docs = true;
  
        await renderDocumentosViaje(
          g,
          paneDocs
        );
      }
  
      if (
        selected === "nomina"
      ) {
        lazyLoaded.nomina = true;
  
        await renderNominaCoordinador(
          g,
          paneNomina, true, async () => {
            const r = await renderResumen(g, paneResumen, actualizarEncabezadoPax);
            setTabLabel(btnResumen, 'RESUMEN', r);
          }
        );
      }
  
      if (
        selected === "nfc" &&
        !lazyLoaded.nfc
      ) {
        lazyLoaded.nfc = true;
  
        await renderAccesoNFC(
          g,
          paneNfc
        );
      }
  
      if (
        selected === "encuesta" &&
        !lazyLoaded.encuesta
      ) {
        lazyLoaded.encuesta = true;
  
        await renderEncuestaCoordinador(
          g,
          paneEncuesta
        );
      }
    };
  
  Object.entries(
    buttons
  ).forEach(
    ([
      nombre,
      button
    ]) => {
      button.onclick =
        () =>
          show(nombre);
    }
  );

  // Render inicial de las pestañas principales.
  const resumenHits =
    await renderResumen(
      g,
      paneResumen, actualizarEncabezadoPax
    );
  
  const itinHits =
    renderItinerario(
      g,
      paneItin,
      preferDate
    );
  
  const finHits =
    await renderFinanzas(
      g,
      paneFin
    );
  
  // Contadores del buscador.
  setTabLabel(
    btnResumen,
    "RESUMEN",
    resumenHits
  );
  
  setTabLabel(
    btnItin,
    "ITINERARIO",
    itinHits
  );
  
  setTabLabel(
    btnFin,
    "FINANZAS",
    finHits
  );
  // si viene desde una fecha (ej. click en día), priorizamos ITINERARIO
  // si no, usamos la última pestaña usada; fallback: RESUMEN
  const initialTab = preferDate ? 'itin' : (state.lastTab || 'resumen');
  await show(
    initialTab
  );

  // BÚSQUEDA INTERNA
  const input=header.querySelector('#searchTrips');
  input.value = state.groupQ || '';
  let tmr=null;
  input.oninput=()=>{ clearTimeout(tmr); tmr=setTimeout(async ()=>{
    state.groupQ=input.value||'';
    const active = state.lastTab || 'resumen';
   
    const r = await renderResumen(g, paneResumen, actualizarEncabezadoPax);
    const i = renderItinerario(g, paneItin, localStorage.getItem('rt_last_date_'+g.id) || preferDate);
    const f = await renderFinanzas(g, paneFin);
   
    setTabLabel(btnResumen, 'RESUMEN', r);
    setTabLabel(btnItin,    'ITINERARIO', i);
    setTabLabel(btnFin,     'FINANZAS', f);
   
    show(active);
  
  },180); };

ensurePrintDOM(); // el PDF se prepara solamente al solicitar imprimir.
if(rtGeneracion===rtGeneracionGrupo && paneItin.isConnected){
  rtControlPortal?.vincular({
    grupo:g,pane:paneItin,tab:btnItin,
    onDatos:raw=>{
      const aplicar=()=>{
        if(rtGeneracion!==rtGeneracionGrupo||!paneItin.isConnected)return;
        const anteriorInicio=g.fechaInicio,anteriorFin=g.fechaFin;
        g.itinerario=normalizeItinerario(raw.itinerario||{});
        g.fechaInicio=toISO(raw.fechaInicio||g.fechaInicio);
        g.fechaFin=toISO(raw.fechaFin||g.fechaFin);
        reemplazarGrupoEnEstado(g);
        state.cache.gruposDetalle.set(g.id,g);
        const dia=localStorage.getItem('rt_last_date_'+g.id)||preferDate;
        if(anteriorInicio!==g.fechaInicio||anteriorFin!==g.fechaFin||!paneItin.rtActualizarDia||state.groupQ){
          renderItinerario(g,paneItin,dia);
        }else paneItin.rtActualizarDia();
        paneItin.querySelector('.rtActualizacionPendiente')?.remove();
      };
      if(rtHayEdicionPortal()){
        rtDatosPendientes=aplicar;
        if(!paneItin.querySelector('.rtActualizacionPendiente')){
          const msg=document.createElement('div');msg.className='rtActualizacionPendiente';
          msg.textContent='Hay cambios nuevos. Guarda o cierra el registro para verlos.';paneItin.prepend(msg);
        }
      }else {rtDatosPendientes=null;aplicar();}
    }
  });
}
}

async function renderViajeHistory(g, box){
  try{
    const qs = await getDocs(query(
      collection(db,'grupos',g.id,'viajeLog'),
      orderBy('ts','desc'), limit(50)
    ));
    const head = '<h4>HISTORIAL DEL VIAJE</h4>';
    if(!qs.size){ box.innerHTML = head + '<div class="muted">SIN REGISTROS.</div>'; return; }

    const frag = document.createDocumentFragment();
    const ttl  = document.createElement('h4'); ttl.textContent = 'HISTORIAL DEL VIAJE'; frag.appendChild(ttl);

    qs.forEach(d=>{
      const x = d.data()||{};
      const quien  = (x.by || x.byEmail || x.byUid || '').toString().toUpperCase();
      const cuando = x.ts?.seconds ? fmtChile(new Date(x.ts.seconds*1000)) : '';
      const accion = (x.type||'').toString().replace(/_/g,' ').toUpperCase();
      const txt    = (x.text||'').toString().toUpperCase();
      const div = document.createElement('div'); div.className='meta';
      div.textContent = `• ${accion}${txt?` — ${txt}`:''} — ${quien}${cuando?` · ${cuando}`:''}`;
      frag.appendChild(div);
    });
    box.innerHTML=''; box.appendChild(frag);
  }catch(e){
    console.error(e);
    box.innerHTML = '<h4>HISTORIAL DEL VIAJE</h4><div class="muted">NO SE PUDO CARGAR.</div>';
  }
}

async function reloadGroupAndRender(groupId){
  try{
    const snap = await getDoc(doc(db,'grupos', groupId));
    if (!snap.exists()) { await renderOneGroup(null); return; }
    const raw = { id: snap.id, ...snap.data() };

    const g2 = {
      ...raw,
      fechaInicio: toISO(raw.fechaInicio||raw.inicio||raw.fecha_ini),
      fechaFin:    toISO(raw.fechaFin||raw.fin||raw.fecha_fin),
      itinerario:  normalizeItinerario(raw.itinerario),
      asistencias: raw.asistencias || {},
      serviciosEstado: raw.serviciosEstado || {},
      vouchersGestionGeneral: raw.vouchersGestionGeneral || {},
      numeroNegocio: String(raw.numeroNegocio || raw.numNegocio || raw.idNegocio || raw.id || snap.id),
      identificador:  String(raw.identificador || raw.codigo || '')
    };

    // 👇 AÑADIR: si el campo 'itinerario' viene vacío, carga desde la subcolección
    await ensureItinerarioLoaded(g2);

    // Refresca en state (por si cambias de viaje luego)
    const idx = state.ordenados.findIndex(x => x && x.id === g2.id);
    if (idx >= 0) {
      state.ordenados[idx] = g2;
      const j = state.grupos.findIndex(x => x && x.id === g2.id);
      if (j >= 0) state.grupos[j] = g2;
      state.idx = idx;
    }

    await renderOneGroup(g2);
  }catch(e){
    console.error('reloadGroupAndRender', e);
    await renderOneGroup(state.ordenados[state.idx] || null);
  }
}

/* =========================================================
   INFORMACIÓN ADICIONAL DEL GRUPO
   Solo STAFF puede crear, editar o eliminar.
   Coordinadores pueden verla.
========================================================= */

function obtenerFechaMsInformacionAdicional(valor){
  if (!valor) return 0;

  if (typeof valor.toMillis === 'function'){
    return valor.toMillis();
  }

  if (valor.seconds){
    return valor.seconds * 1000;
  }

  if (valor instanceof Date){
    return valor.getTime();
  }

  const fecha = new Date(valor);
  return Number.isNaN(fecha.getTime())
    ? 0
    : fecha.getTime();
}


function normalizarAsuntoInformacionAdicional(valor = ''){
  return String(valor || '')
    .trim()
    .replace(/:+\s*$/, '');
}


async function cargarInformacionAdicionalGrupo(g){
  if (!g?.id){
    return [];
  }

  const snap = await getDocs(
    collection(
      db,
      'grupos',
      String(g.id),
      'informacionAdicional'
    )
  );

  const registros = [];

  snap.forEach(documento => {
    const datos = documento.data() || {};

    registros.push({
      id: documento.id,
      ...datos
    });
  });

  registros.sort((a, b) => {
    const ordenA = Number(a.orden ?? 999999);
    const ordenB = Number(b.orden ?? 999999);

    if (ordenA !== ordenB){
      return ordenA - ordenB;
    }

    const fechaA =
      obtenerFechaMsInformacionAdicional(
        a.createdAt || a.updatedAt
      );

    const fechaB =
      obtenerFechaMsInformacionAdicional(
        b.createdAt || b.updatedAt
      );

    return fechaA - fechaB;
  });

  return registros;
}


function abrirFormularioInformacionAdicional({
  titulo = 'AGREGAR INFORMACIÓN',
  asunto = '',
  informacion = ''
} = {}){
  return new Promise(resolve => {
    const modalAnterior =
      document.getElementById(
        'modalInformacionAdicional'
      );

    if (modalAnterior){
      modalAnterior.remove();
    }

    const overlay =
      document.createElement('div');

    overlay.id =
      'modalInformacionAdicional';

    overlay.style.cssText = `
      position: fixed;
      inset: 0;
      z-index: 10000;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 16px;
      background: rgba(15, 23, 42, .62);
    `;

    const dialogo =
      document.createElement('div');

    dialogo.style.cssText = `
      width: min(560px, 100%);
      max-height: calc(100vh - 32px);
      overflow-y: auto;
      background: #ffffff;
      border-radius: 14px;
      padding: 18px;
      box-shadow: 0 24px 70px rgba(0, 0, 0, .28);
    `;

    const encabezado =
      document.createElement('h3');

    encabezado.textContent = titulo;

    encabezado.style.cssText = `
      margin: 0 0 16px;
      color: #0f2d66;
      font-size: 1rem;
    `;

    const labelAsunto =
      document.createElement('label');

    labelAsunto.textContent = 'ASUNTO';

    labelAsunto.style.cssText = `
      display: block;
      margin-bottom: 6px;
      font-weight: 800;
      color: #0f172a;
    `;

    const inputAsunto =
      document.createElement('input');

    inputAsunto.type = 'text';
    inputAsunto.value = asunto;
    inputAsunto.placeholder =
      'EJ.: NOMBRE DE CONDUCTORES';

    inputAsunto.maxLength = 120;

    inputAsunto.style.cssText = `
      width: 100%;
      box-sizing: border-box;
      margin-bottom: 14px;
      padding: 10px 12px;
      border: 1px solid #cbd5e1;
      border-radius: 9px;
      font: inherit;
      text-transform: uppercase;
    `;

    const labelInformacion =
      document.createElement('label');

    labelInformacion.textContent = 'INFORMACIÓN';

    labelInformacion.style.cssText = `
      display: block;
      margin-bottom: 6px;
      font-weight: 800;
      color: #0f172a;
    `;

    const textareaInformacion =
      document.createElement('textarea');

    textareaInformacion.value = informacion;
    textareaInformacion.placeholder =
      'EJ.: PEDRO MARTÍNEZ E IGNACIO GONZÁLEZ';

    textareaInformacion.rows = 5;
    textareaInformacion.maxLength = 2000;

    textareaInformacion.style.cssText = `
      width: 100%;
      min-height: 110px;
      box-sizing: border-box;
      resize: vertical;
      padding: 10px 12px;
      border: 1px solid #cbd5e1;
      border-radius: 9px;
      font: inherit;
      text-transform: uppercase;
    `;

    const mensaje =
      document.createElement('div');

    mensaje.style.cssText = `
      display: none;
      margin-top: 10px;
      color: #b91c1c;
      font-weight: 700;
      font-size: .85rem;
    `;

    const botones =
      document.createElement('div');

    botones.style.cssText = `
      display: flex;
      justify-content: flex-end;
      gap: 8px;
      margin-top: 16px;
      flex-wrap: wrap;
    `;

    const btnCancelar =
      document.createElement('button');

    btnCancelar.type = 'button';
    btnCancelar.className = 'btn sec';
    btnCancelar.textContent = 'CANCELAR';

    const btnGuardar =
      document.createElement('button');

    btnGuardar.type = 'button';
    btnGuardar.className = 'btn ok';
    btnGuardar.textContent = 'GUARDAR';

    botones.append(
      btnCancelar,
      btnGuardar
    );

    dialogo.append(
      encabezado,
      labelAsunto,
      inputAsunto,
      labelInformacion,
      textareaInformacion,
      mensaje,
      botones
    );

    overlay.appendChild(dialogo);
    document.body.appendChild(overlay);

    let cerrado = false;

    const cerrar = resultado => {
      if (cerrado){
        return;
      }

      cerrado = true;
      document.removeEventListener(
        'keydown',
        cerrarConEscape
      );

      overlay.remove();
      resolve(resultado);
    };

    const cerrarConEscape = evento => {
      if (evento.key === 'Escape'){
        cerrar(null);
      }
    };

    btnCancelar.onclick = () => {
      cerrar(null);
    };

    overlay.onclick = evento => {
      if (evento.target === overlay){
        cerrar(null);
      }
    };

    btnGuardar.onclick = () => {
      const asuntoLimpio =
        normalizarAsuntoInformacionAdicional(
          inputAsunto.value
        );

      const informacionLimpia =
        String(
          textareaInformacion.value || ''
        ).trim();

      if (!asuntoLimpio){
        mensaje.textContent =
          'DEBES INGRESAR EL ASUNTO.';

        mensaje.style.display = 'block';
        inputAsunto.focus();
        return;
      }

      if (!informacionLimpia){
        mensaje.textContent =
          'DEBES INGRESAR LA INFORMACIÓN.';

        mensaje.style.display = 'block';
        textareaInformacion.focus();
        return;
      }

      cerrar({
        asunto: asuntoLimpio,
        informacion: informacionLimpia
      });
    };

    document.addEventListener(
      'keydown',
      cerrarConEscape
    );

    setTimeout(
      () => inputAsunto.focus(),
      0
    );
  });
}


async function agregarInformacionAdicionalGrupo(
  g,
  contenedor
){
  if (!state.is){
    alert(
      'SOLO EL STAFF PUEDE AGREGAR INFORMACIÓN.'
    );

    return;
  }

  const resultado =
    await abrirFormularioInformacionAdicional({
      titulo: 'AGREGAR INFORMACIÓN ADICIONAL'
    });

  if (!resultado){
    return;
  }

  try{
    await addDoc(
      collection(
        db,
        'grupos',
        String(g.id),
        'informacionAdicional'
      ),
      {
        asunto: resultado.asunto,
        informacion: resultado.informacion,

        createdAt: serverTimestamp(),
        updatedAt: serverTimestamp(),

        createdByUid:
          state.user?.uid || '',

        createdByEmail:
          String(
            state.user?.email || ''
          ).toLowerCase()
      }
    );

    showFlash(
      'INFORMACIÓN AGREGADA',
      'ok'
    );

    await renderInformacionAdicional(
      g,
      contenedor
    );
  }catch(error){
    console.error(
      'agregarInformacionAdicionalGrupo',
      error
    );

    alert(
      'NO SE PUDO GUARDAR LA INFORMACIÓN ADICIONAL.'
    );
  }
}


async function editarInformacionAdicionalGrupo(
  g,
  registro,
  contenedor
){
  if (!state.is){
    alert(
      'SOLO EL STAFF PUEDE EDITAR INFORMACIÓN.'
    );

    return;
  }

  const resultado =
    await abrirFormularioInformacionAdicional({
      titulo: 'EDITAR INFORMACIÓN ADICIONAL',
      asunto: registro.asunto || '',
      informacion: registro.informacion || ''
    });

  if (!resultado){
    return;
  }

  try{
    await updateDoc(
      doc(
        db,
        'grupos',
        String(g.id),
        'informacionAdicional',
        String(registro.id)
      ),
      {
        asunto: resultado.asunto,
        informacion: resultado.informacion,

        updatedAt: serverTimestamp(),

        updatedByUid:
          state.user?.uid || '',

        updatedByEmail:
          String(
            state.user?.email || ''
          ).toLowerCase()
      }
    );

    showFlash(
      'INFORMACIÓN ACTUALIZADA',
      'ok'
    );

    await renderInformacionAdicional(
      g,
      contenedor
    );
  }catch(error){
    console.error(
      'editarInformacionAdicionalGrupo',
      error
    );

    alert(
      'NO SE PUDO ACTUALIZAR LA INFORMACIÓN.'
    );
  }
}


async function eliminarInformacionAdicionalGrupo(
  g,
  registro,
  contenedor
){
  if (!state.is){
    alert(
      'SOLO EL STAFF PUEDE ELIMINAR INFORMACIÓN.'
    );

    return;
  }

  const asunto =
    normalizarAsuntoInformacionAdicional(
      registro.asunto || 'ESTE REGISTRO'
    ).toUpperCase();

  const confirmado =
    confirm(
      `¿ELIMINAR "${asunto}"?\n\nESTA ACCIÓN NO SE PUEDE DESHACER.`
    );

  if (!confirmado){
    return;
  }

  try{
    await deleteDoc(
      doc(
        db,
        'grupos',
        String(g.id),
        'informacionAdicional',
        String(registro.id)
      )
    );

    showFlash(
      'INFORMACIÓN ELIMINADA',
      'ok'
    );

    await renderInformacionAdicional(
      g,
      contenedor
    );
  }catch(error){
    console.error(
      'eliminarInformacionAdicionalGrupo',
      error
    );

    alert(
      'NO SE PUDO ELIMINAR LA INFORMACIÓN.'
    );
  }
}


async function renderInformacionAdicional(
  g,
  contenedor
){
  if (!contenedor){
    return 0;
  }

  contenedor.style.display = '';
  contenedor.innerHTML = `
    <h4>INFORMACIÓN ADICIONAL</h4>
    <div class="muted">BUSCANDO…</div>
  `;

  try{
    const registros =
      await cargarInformacionAdicionalGrupo(g);

    const busqueda =
      norm(
        String(
          state.groupQ || ''
        ).trim()
      );

    const registrosFiltrados =
      busqueda
        ? registros.filter(registro => {
            const texto =
              norm([
                registro.asunto || '',
                registro.informacion || ''
              ].join(' '));

            return texto.includes(busqueda);
          })
        : registros;

    /*
      Para coordinadores:
      si no hay información, el bloque no aparece.

      Para STAFF:
      el bloque aparece siempre para poder mostrar
      el botón AGREGAR INFORMACIÓN.
    */
    if (
      !state.is &&
      registros.length === 0
    ){
      contenedor.style.display = 'none';
      contenedor.innerHTML = '';
      return 0;
    }

    contenedor.innerHTML = '';

    const cabecera =
      document.createElement('div');

    cabecera.style.cssText = `
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
      margin-bottom: .4rem;
    `;

    const titulo =
      document.createElement('h4');

    titulo.textContent =
      registros.length > 0
        ? `INFORMACIÓN ADICIONAL (${registros.length})`
        : 'INFORMACIÓN ADICIONAL';

    titulo.style.margin = '0';

    cabecera.appendChild(titulo);

    if (state.is){
      const btnAgregar =
        document.createElement('button');

      btnAgregar.type = 'button';
      btnAgregar.className = 'btn ok';
      btnAgregar.textContent =
        'AGREGAR INFORMACIÓN';

      btnAgregar.onclick = () => {
        agregarInformacionAdicionalGrupo(
          g,
          contenedor
        );
      };

      cabecera.appendChild(btnAgregar);
    }

    contenedor.appendChild(cabecera);

    if (
      busqueda &&
      registrosFiltrados.length === 0
    ){
      const sinCoincidencias =
        document.createElement('div');

      sinCoincidencias.className = 'muted';
      sinCoincidencias.textContent =
        'SIN COINCIDENCIAS.';

      contenedor.appendChild(
        sinCoincidencias
      );

      return 0;
    }

    if (registrosFiltrados.length === 0){
      const sinInformacion =
        document.createElement('div');

      sinInformacion.className = 'muted';
      sinInformacion.textContent =
        'SIN INFORMACIÓN ADICIONAL.';

      contenedor.appendChild(
        sinInformacion
      );

      return 0;
    }

    registrosFiltrados.forEach(
      (registro, indice) => {
        const fila =
          document.createElement('div');

        fila.className = 'card';

        fila.style.cssText = `
          margin: .4rem 0;
          display: flex;
          align-items: flex-start;
          justify-content: space-between;
          gap: 12px;
          flex-wrap: wrap;
        `;

        const contenido =
          document.createElement('div');

        contenido.className = 'meta';
        contenido.style.cssText = `
          flex: 1;
          min-width: 220px;
          white-space: pre-wrap;
          overflow-wrap: anywhere;
        `;

        const asunto =
          document.createElement('strong');

        asunto.textContent =
          `${normalizarAsuntoInformacionAdicional(
            registro.asunto
          ).toUpperCase()}:`;

        const texto =
          document.createTextNode(
            ` ${String(
              registro.informacion || ''
            ).toUpperCase()}`
          );

        contenido.append(
          asunto,
          texto
        );

        fila.appendChild(contenido);

        if (state.is){
          const acciones =
            document.createElement('div');

          acciones.style.cssText = `
            display: flex;
            gap: 6px;
            flex-wrap: wrap;
          `;

          const btnEditar =
            document.createElement('button');

          btnEditar.type = 'button';
          btnEditar.className = 'btn sec';
          btnEditar.textContent = 'EDITAR';

          btnEditar.onclick = () => {
            editarInformacionAdicionalGrupo(
              g,
              registro,
              contenedor
            );
          };

          const btnEliminar =
            document.createElement('button');

          btnEliminar.type = 'button';
          btnEliminar.className = 'btn sec';
          btnEliminar.textContent = 'ELIMINAR';

          btnEliminar.onclick = () => {
            eliminarInformacionAdicionalGrupo(
              g,
              registro,
              contenedor
            );
          };

          acciones.append(
            btnEditar,
            btnEliminar
          );

          fila.appendChild(acciones);
        }

        contenedor.appendChild(fila);

        if (
          indice <
          registrosFiltrados.length - 1
        ){
          const separador =
            document.createElement('div');

          separador.style.cssText = `
            border-top: 1px dashed var(--line);
            opacity: .55;
            margin: .5rem 0;
          `;

          contenedor.appendChild(
            separador
          );
        }
      }
    );

    return busqueda
      ? registrosFiltrados.length
      : 0;
  }catch(error){
    console.error(
      'renderInformacionAdicional',
      error
    );

    /*
      Si el coordinador no tiene permisos de lectura,
      mostramos el error para poder detectarlo.
    */
    contenedor.style.display = '';
    contenedor.innerHTML = `
      <h4>INFORMACIÓN ADICIONAL</h4>
      <div class="muted">
        ERROR AL CARGAR.
      </div>
    `;

    return 0;
  }
}

/* ====== RESUMEN (HOTEL + VUELOS) ====== */
async function renderResumen(g, pane, actualizarEncabezadoPax = null){
  pane.innerHTML='<div class="muted">CARGANDO…</div>';
  const wrap=document.createElement('div'); wrap.style.cssText='display:grid;gap:.8rem'; pane.innerHTML='';
  const qRaw = (state.groupQ||'').trim();
  const q = norm(qRaw);
  let hits = 0;

  // HOTEL(ES)
  const hotelBox=document.createElement('div'); hotelBox.className='act';
  hotelBox.innerHTML='<h4>HOTELES</h4><div class="muted">BUSCANDO…</div>'; wrap.appendChild(hotelBox);

  // VUELOS
  // VUELOS
  const vuelosBox = document.createElement('div');
  vuelosBox.className = 'act';
  vuelosBox.innerHTML = `
    <h4>TRANSPORTE / VUELOS</h4>
    <div class="muted">BUSCANDO…</div>
  `;
  wrap.appendChild(vuelosBox);

  // INFORMACIÓN ADICIONAL
  const informacionAdicionalBox =
    document.createElement('div');

  informacionAdicionalBox.className = 'act';

  informacionAdicionalBox.innerHTML = `
    <h4>INFORMACIÓN ADICIONAL</h4>
    <div class="muted">BUSCANDO…</div>
  `;

  /*
    Al principio se oculta para evitar que el coordinador
    vea un bloque vacío mientras se consulta Firestore.
  */
  informacionAdicionalBox.style.display = 'none';

  wrap.appendChild(
    informacionAdicionalBox
  );

  pane.appendChild(wrap);

  const utilidad = document.createElement('section');
  utilidad.className = 'act';
  utilidad.innerHTML = `
    <h4>NÚMEROS DE UTILIDAD</h4>
    <div class="card">
      <strong>Operaciones</strong>
      <div><a href="https://wa.me/56950117289" target="_blank" rel="noopener noreferrer">Alejandra Santis · +56 9 5011 7289</a></div>
      <div><a href="https://wa.me/56983415663" target="_blank" rel="noopener noreferrer">Ricardo Gallardo · +56 9 8341 5663</a></div>
    </div>
    <div class="card">
      <strong>Sistemas</strong>
      <div><a href="https://wa.me/56952270713" target="_blank" rel="noopener noreferrer">Ignacio Pastor · +56 9 5227 0713</a></div>
    </div>
  `;
  wrap.appendChild(utilidad);

  // ===== HOTELES (múltiples) =====
  try{
    const [hoteles, paxNomina] = await Promise.all([
      loadHotelesInfo(g).catch(error => {
        console.warn('[HOTELES] No se pudo cargar la asignación.', error);
        return null;
      }),
      obtenerPaxNominaVigente(g)
    ]);
    if (!wrap.isConnected || wrap.parentElement !== pane) return 0;
    if (typeof actualizarEncabezadoPax === 'function') actualizarEncabezadoPax(paxNomina);
    if (!hoteles) throw new Error('No se pudieron cargar las asignaciones hoteleras.');
    D_HOTEL('RENDERRESUMEN -> HOTELES[]', hoteles);

    if (!hoteles.length){
      hotelBox.innerHTML = '<h4>HOTELES</h4><div class="muted">SIN ASIGNACIÓN.</div>';
    } else {
      hotelBox.innerHTML = `<h4>HOTELES ${hoteles.length>1?`(${hoteles.length})`:''}</h4>`;
      const qn = norm((state.groupQ||'').trim());
      let rendered = 0;

      hoteles.forEach((h, idx) => {
        const H = h.hotel || {};
        const nombre    = String(h.hotelNombre || H.nombre || '').toUpperCase();
        const direccion = (H.direccion || h.direccion || '').toUpperCase();
        const cTelefono = (H.contactoTelefono || '').toUpperCase();
        const status    = (h.status || '').toString().toUpperCase();
        const ciISO     = toISO(h.checkIn);
        const coISO     = toISO(h.checkOut);
        const noches    = (h.noches !== '' && h.noches != null) ? Number(h.noches) : '';

        const estReserva = h.estudiantes || {};
        const aduReserva = h.adultos || {};
        const sumaSexo = x => Number(x.F || 0) + Number(x.M || 0) + Number(x.O || 0);
        const estReservaTot = Number(h.estudiantesTotal ?? sumaSexo(estReserva));
        const aduReservaTot = Number(h.adultosTotal ?? sumaSexo(aduReserva));
        const est = paxNomina ? paxNomina.E : estReserva;
        const adu = paxNomina ? paxNomina.A : aduReserva;
        const estTot = paxNomina ? est.total : estReservaTot;
        const aduTot = paxNomina ? adu.total : aduReservaTot;
        const diferenciaReserva = paxNomina && (
          estReservaTot + aduReservaTot !== paxNomina.total ||
          (!paxNomina.sinTipo && (estReservaTot !== estTot || aduReservaTot !== aduTot))
        );

        const hab = h.habitaciones || {};
        const habLine = (hab.singles!=null || hab.dobles!=null || hab.triples!=null || hab.cuadruples!=null)
          ? `HABITACIONES: ${[
              (hab.singles!=null?`SINGLES: ${hab.singles}`:''),
              (hab.dobles!=null?`DOBLES: ${hab.dobles}`:''),
              (hab.triples!=null?`TRIPLES: ${hab.triples}`:''),
              (hab.cuadruples!=null?`CUÁDRUPLES: ${hab.cuadruples}`:'')
            ].filter(Boolean).join(' · ')}`
          : '';

        const contactoLine = [cTelefono].filter(Boolean).join(' · ');

        const txtMatch = norm([
          nombre, direccion, contactoLine, status,
          dmy(ciISO), dmy(coISO),
          `estudiantes f ${est.F} m ${est.M} o ${est.O} total ${estTot}`,
          `adultos f ${adu.F} m ${adu.M} o ${adu.O} total ${aduTot}`,
          habLine
        ].join(' '));

        const matched = qn ? txtMatch.includes(qn) : true;
        if (qn && matched) hits += 1;
        if (!matched) return;

        const block = document.createElement('div');
        block.className = 'meta';
        block.innerHTML = `
          <div class="card" style="margin:.4rem 0;">
            ${nombre ? `<div class="meta"><strong>NOMBRE:</strong> ${nombre}</div>` : ''}
            <div class="meta"><strong>CHECK-IN/OUT:</strong> ${dmy(ciISO)} — ${dmy(coISO)}${(noches!==''?`</div>
            <div class="meta"><strong>NOCHES:</strong> ${noches}`:'')}</div>
            ${status ? `<div class="meta"><strong>ESTADO:</strong> ${status}</div>` : ''}
            ${paxNomina ? `
              <div class="meta"><strong>PAX NÓMINA DEL GRUPO:</strong> ${paxNomina.total}</div>
              <div class="meta"><strong>ESTUDIANTES:</strong> ${lineaDistribucionPax(est)} · <strong>ADULTOS:</strong> ${lineaDistribucionPax(adu)}</div>
              ${paxNomina.sinTipo ? `<div class="meta muted">SIN CLASIFICAR: ${paxNomina.sinTipo}</div>` : ''}
              ${diferenciaReserva ? `<div class="meta" style="color:#66758b;font-size:.85em">Si al llegar al hotel te indican una cantidad de pasajeros distinta a la nómina, comunícate con Operaciones.</div>` : ''}
            ` : `
              <div class="meta"><strong>ESTUDIANTES:</strong> F: ${est.F||0} · M: ${est.M||0} · O: ${est.O||0} (TOTAL ${estTot||0}) · <strong>ADULTOS:</strong> F: ${adu.F||0} · M: ${adu.M||0} · O: ${adu.O||0} (TOTAL ${aduTot||0})</div>
              <div class="meta muted">NÓMINA NO DISPONIBLE · DATOS DE LA RESERVA HOTELERA.</div>
            `}
            ${habLine ? `<div class="meta">${habLine}</div>` : ''}
            ${h.coordinadores!=null ? `<div class="meta"><strong>COORDINADORES:</strong> ${String(h.coordinadores).toUpperCase()}</div>` : ''}
            ${h.conductores!=null ? `<div class="meta"><strong>CONDUCTORES:</strong> ${String(h.conductores).toUpperCase()}</div>` : ''}
            ${direccion ? `<div class="meta"><strong>DIRECCIÓN:</strong> ${direccion}</div>` : ''}
            ${contactoLine ? `<div class="meta"><strong>TELÉFONO:</strong> ${contactoLine}</div>` : ''}
          </div>`;
        hotelBox.appendChild(block);

        if (idx < hoteles.length-1) {
          const hr = document.createElement('div');
          hr.style.cssText = 'border-top:1px dashed var(--line);opacity:.55;margin:.5rem 0;';
          hotelBox.appendChild(hr);
        }
        rendered++;
      });

      if ((state.groupQ||'').trim() && rendered === 0){
        hotelBox.innerHTML = '<h4>HOTELES</h4><div class="muted">SIN COINCIDENCIAS.</div>';
      }
    }
  }catch(e){
    console.error(e);
    D_HOTEL('ERROR RENDERRESUMEN HOTELES', e?.code || e, e?.message || '');
    hotelBox.innerHTML='<h4>HOTELES</h4><div class="muted">ERROR AL CARGAR.</div>';
  }

  // ===== VUELOS =====
  // ===== VUELOS =====
  try{
    const vuelosRaw = await loadVuelosInfo(g);
    const vuelos = vuelosRaw.map(normalizeVuelo);

    // Filtro: incluye horarios top-level, horarios por tramo y bus
    const flt = (!q) ? vuelos : vuelos.filter(v=>{
      const sTop = [
        v.numero, v.proveedor, v.origen, v.destino,
        toISO(v.fechaIda), toISO(v.fechaVuelta),
        v.presentacionIdaHora, v.vueloIdaHora, v.presentacionVueltaHora, v.vueloVueltaHora,
        v.idaHora, v.vueltaHora,
        v.tipoTransporte, v.tipoVuelo
      ].join(' ');
      const sTramos = (v.tramos||[]).map(t => [
        t.aerolinea, t.numero, t.origen, t.destino,
        toISO(t.fechaIda), toISO(t.fechaVuelta),
        t.presentacionIdaHora, t.vueloIdaHora, t.presentacionVueltaHora, t.vueloVueltaHora
      ].join(' ')).join(' ');
      return norm(`${sTop} ${sTramos}`).includes(q);
    });
    if (q) hits += flt.length;

    if(!flt.length){
      vuelosBox.innerHTML = '<h4>TRANSPORTE / VUELOS</h4><div class="muted">SIN VUELOS.</div>';
    }else{
      vuelosBox.innerHTML = '<h4>TRANSPORTE / VUELOS</h4>';

      flt.forEach((v, i) => {
        const isAereo = (v.tipoTransporte || 'aereo') === 'aereo';
        const isRegMT = isAereo && v.tipoVuelo === 'regular' && Array.isArray(v.tramos) && v.tramos.length > 0;

        const numero   = (v.numero || (v.tramos?.[0]?.numero || '')).toString().toUpperCase();
        const empresa  = (v.proveedor || (v.tramos?.[0]?.aerolinea || '')).toString().toUpperCase();
        const ruta     = [ (v.origen || v.tramos?.[0]?.origen || ''), (v.destino || v.tramos?.slice(-1)?.[0]?.destino || '') ]
                         .map(x => (x||'').toUpperCase()).filter(Boolean).join(' — ');
        const ida      = dmy(toISO(v.fechaIda)    || toISO(v.tramos?.[0]?.fechaIda)    || '');
        const vuelta   = dmy(toISO(v.fechaVuelta) || toISO(v.tramos?.slice(-1)?.[0]?.fechaVuelta) || '');

        const block = document.createElement('div');
        let extra = '';

        if (isRegMT){
          // AÉREO REGULAR MULTITRAMO: listar tramos con horarios por tramo
          extra += `<div class="meta"><strong>TIPO:</strong> REGULAR · MULTITRAMO</div>`;
          extra += `<div class="card" style="margin:.4rem 0;">`;
          v.tramos.forEach((t, idxT) => {
            const idaLine = (t.presentacionIdaHora || t.vueloIdaHora)
              ? `IDA: ${dmy(toISO(t.fechaIda)||'')} ${t.presentacionIdaHora ? ' · PRESENTACIÓN '+t.presentacionIdaHora : ''}${t.vueloIdaHora ? ' · VUELO '+t.vueloIdaHora : ''}`
              : `IDA: ${dmy(toISO(t.fechaIda)||'')}`;
            const vtaLine = (t.presentacionVueltaHora || t.vueloVueltaHora)
              ? `REGRESO: ${dmy(toISO(t.fechaVuelta)||'')} ${t.presentacionVueltaHora ? ' · PRESENTACIÓN '+t.presentacionVueltaHora : ''}${t.vueloVueltaHora ? ' · VUELO '+t.vueloVueltaHora : ''}`
              : (toISO(t.fechaVuelta) ? `REGRESO: ${dmy(toISO(t.fechaVuelta))}` : '');

            extra += `
              <div class="meta" style="margin:.25rem 0;">
                <strong>TRAMO ${idxT+1}:</strong> ${(t.aerolinea||'').toUpperCase()} ${(t.numero||'').toUpperCase()} — ${(t.origen||'').toUpperCase()} → ${(t.destino||'').toUpperCase()}
              </div>
              <div class="meta" style="margin-left:.5rem">${idaLine}</div>
              ${vtaLine ? `<div class="meta" style="margin-left:.5rem">${vtaLine}</div>` : ''}`;
          });
          extra += `</div>`;
        } else if (isAereo) {
          // AÉREO SIMPLE / CHARTER / REGULAR simple: usa horarios top-level
          const l1 = (v.presentacionIdaHora || v.vueloIdaHora)
            ? `<div class="meta"><strong>IDA:</strong> ${v.presentacionIdaHora ? 'PRESENTACIÓN '+v.presentacionIdaHora : ''}${v.vueloIdaHora ? (v.presentacionIdaHora ? ' · ' : '') + 'VUELO ' + v.vueloIdaHora : ''}</div>` : '';
          const l2 = (v.presentacionVueltaHora || v.vueloVueltaHora)
            ? `<div class="meta"><strong>REGRESO:</strong> ${v.presentacionVueltaHora ? 'PRESENTACIÓN '+v.presentacionVueltaHora : ''}${v.vueloVueltaHora ? (v.presentacionVueltaHora ? ' · ' : '') + 'VUELO ' + v.vueloVueltaHora : ''}</div>` : '';
          const tipoTxt = v.tipoVuelo ? ` · ${(v.tipoVuelo||'').toString().toUpperCase()}` : '';
          extra += `<div class="meta"><strong>TIPO:</strong> AÉREO${tipoTxt}</div>${l1}${l2}`;
        } else {
          // TERRESTRE (BUS)
          extra += `<div class="meta"><strong>TIPO:</strong> TERRESTRE (BUS)</div>`;
          if (v.idaHora || v.vueltaHora){
            extra += `
              <div class="meta"><strong>SALIDA BUS (IDA):</strong> ${v.idaHora || '—'}</div>
              <div class="meta"><strong>REGRESO BUS:</strong> ${v.vueltaHora || '—'}</div>`;
          }
        }

        block.innerHTML = `
          <div class="meta"><strong>N° / SERVICIO:</strong> ${numero || '—'}</div>
          <div class="meta"><strong>EMPRESA:</strong> ${empresa || '—'}</div>
          <div class="meta"><strong>RUTA:</strong> ${ruta || '—'}</div>
          <div class="meta"><strong>IDA:</strong> ${ida || '—'}</div>
          <div class="meta"><strong>VUELTA:</strong> ${vuelta || '—'}</div>
          ${extra}
        `;
        vuelosBox.appendChild(block);

        if (i < flt.length - 1){
          const hr = document.createElement('div');
          hr.style.cssText = 'border-top:1px dashed var(--line);opacity:.55;margin:.5rem 0;';
          vuelosBox.appendChild(hr);
        }
      });
    }
  }catch(e){
    console.error(e);
    vuelosBox.innerHTML = '<h4>TRANSPORTE / VUELOS</h4><div class="muted">ERROR AL CARGAR.</div>';
  }

  // ===== INFORMACIÓN ADICIONAL =====
  hits += await renderInformacionAdicional(
    g,
    informacionAdicionalBox
  );

  return hits;
}

/* ====== ÍNDICE DE HOTELES ====== */
async function ensureHotelesIndex(){
  if (state.cache.hoteles.loaded) return state.cache.hoteles;
  const byId  = new Map();
  const bySlug= new Map();
  const all   = [];
  const snap = await getDocs(collection(db,'hoteles'));
   snap.forEach(d=>{
     const x = d.data() || {};
     const docu = { id:d.id, ...x };
     const s = norm(x.slug || x.nombre || d.id);
     byId.set(String(d.id), docu);
     if (s) bySlug.set(s, docu);
     all.push(docu);
   });
  state.cache.hoteles = { loaded:true, byId, bySlug, all };
  D_HOTEL('ÍNDICE HOTELES CARGADO', { count: all.length });
  return state.cache.hoteles;
}

/* ====== HOTELES: TODAS LAS ASIGNACIONES DE UN GRUPO ====== */
async function loadHotelesInfo(g){
  const groupDocId = String(g.id || '').trim();
  const groupNum   = String(g.numeroNegocio || '').trim();
  const cacheKey   = `hoteles:${groupDocId || groupNum}`;

  if (state.cache.hotel.has(cacheKey)) {
    D_HOTEL('CACHE HIT loadHotelesInfo', { cacheKey });
    return state.cache.hotel.get(cacheKey);
  }

  let cand = [];

  // Esquema “bueno”: grupoId === docId del grupo
  try {
    if (groupDocId) {
      const qs = await getDocs(query(collection(db,'hotelAssignments'), where('grupoId','==', groupDocId)));
      qs.forEach(d => cand.push({ id:d.id, ...(d.data()||{}) }));
    }
  } catch (e) { D_HOTEL('ERR hotelAssignments.grupoId', e); }

  // Fallbacks legacy
  try {
    if (!cand.length && groupDocId) {
      const qs2 = await getDocs(query(collection(db,'hotelAssignments'), where('grupoDocId','==', groupDocId)));
      qs2.forEach(d => cand.push({ id:d.id, ...(d.data()||{}) }));
    }
  } catch (e) { D_HOTEL('ERR hotelAssignments.grupoDocId', e); }

  try {
    if (!cand.length && groupNum) {
      const qs3 = await getDocs(query(collection(db,'hotelAssignments'), where('grupoNumero','==', groupNum)));
      qs3.forEach(d => cand.push({ id:d.id, ...(d.data()||{}) }));
    }
  } catch (e) { D_HOTEL('ERR hotelAssignments.grupoNumero', e); }

  if (!cand.length){
    state.cache.hotel.set(cacheKey, []);
    return [];
  }

  // Orden por check-in asc
  cand.sort((a,b) => (toISO(a.checkIn)||'').localeCompare(toISO(b.checkIn)||''));

  // Resolver docs hotel
  const { byId, bySlug, all } = await ensureHotelesIndex();
  function pickHotelDoc(asig){
    const tryIds = [];
    if (asig?.hotelId) tryIds.push(String(asig.hotelId));
    if (asig?.hotelDocId) tryIds.push(String(asig.hotelDocId));
    if (asig?.hotel?.id) tryIds.push(String(asig.hotel.id));
    if (asig?.hotelRef && typeof asig.hotelRef === 'object' && 'id' in asig.hotelRef) {
      tryIds.push(String(asig.hotelRef.id));
    }
    if (asig?.hotelPath && typeof asig.hotelPath === 'string') {
      const m = asig.hotelPath.match(/hoteles\/([^/]+)/i);
      if (m) tryIds.push(m[1]);
    }
    for (const id of tryIds){
      if (byId.has(id)) return byId.get(id);
    }

    const s = norm(asig?.nombre || asig?.hotelNombre || '');
    const dest = norm(g.destino || '');
    if (s && bySlug.has(s)) return bySlug.get(s);
    if (s){
      const candidatos = [];
      for (const [slugName, docu] of bySlug){
        if (slugName.includes(s) || s.includes(slugName)) candidatos.push(docu);
      }
      if (candidatos.length === 1) return candidatos[0];
      return candidatos.find(d => norm(d.destino||d.ciudad||'') === dest) || candidatos[0] || null;
    }

    const ci = toISO(asig.checkIn), co = toISO(asig.checkOut);
    const overlapDays = (A,B,C,D)=>{ if(!A||!B||!C||!D) return 0;
      const s = Math.max(new Date(A).getTime(), new Date(C).getTime());
      const e = Math.min(new Date(B).getTime(), new Date(D).getTime());
      return (e>=s) ? Math.round((e - s)/86400000) + 1 : 0;
    };
    let candidatos = all.filter(h => norm(h.destino||h.ciudad||'') === dest);
    if (ci && co){
      candidatos = candidatos
        .map(h => ({ h, ov: overlapDays(ci, co, toISO(h.fechaInicio), toISO(h.fechaFin)) }))
        .sort((a,b)=> b.ov - a.ov).map(x=>x.h);
    }
    return candidatos[0] || null;
  }

  const out = cand.map(a => {
    const H = pickHotelDoc(a);
    const ciISO = toISO(a.checkIn);
    const coISO = toISO(a.checkOut);
    const noches = (typeof a.noches === 'number')
      ? a.noches
      : (ciISO && coISO ? Math.max(0, (new Date(coISO)-new Date(ciISO))/86400000) : '');
    return {
      ...a,
      hotel: H,
      hotelNombre: a?.hotelNombre || a?.nombre || H?.nombre || '',
      checkIn: ciISO,
      checkOut: coISO,
      noches
    };
  });

  state.cache.hotel.set(cacheKey, out);
  if (groupNum) state.cache.hotel.set(groupNum, out);
  return out;
}

/* ====== (LEGACY) HOTEL: UNA ASIGNACIÓN MEJOR — se mantiene por compatibilidad ====== */
async function loadHotelInfo(g){
  const groupDocId = String(g.id || '').trim();
  const groupNum   = String(g.numeroNegocio || '').trim();
  const cacheKey = groupDocId || groupNum || '';
  if (cacheKey && state.cache.hotel.has(cacheKey)) {
    D_HOTEL('CACHE HIT LOADHOTELINFO', { cacheKey, groupDocId, groupNum });
    return state.cache.hotel.get(cacheKey);
  }
  D_HOTEL('INI LOADHOTELINFO', { groupDocId, groupNum, grupoDoc: g.id, destino: g.destino });

  let cand = [];
  try {
    if (groupDocId) {
      const qs1 = await getDocs(query(collection(db,'hotelAssignments'), where('grupoId', '==', groupDocId)));
      qs1.forEach(d => cand.push({ id:d.id, ...(d.data()||{}) }));
    }
  } catch (e) { D_HOTEL('ERROR query grupoId', e); }

  try {
    if (!cand.length && groupDocId) {
      const qs2 = await getDocs(query(collection(db,'hotelAssignments'), where('grupoDocId', '==', groupDocId)));
      qs2.forEach(d => cand.push({ id:d.id, ...(d.data()||{}) }));
    }
  } catch (e) { D_HOTEL('ERROR query grupoDocId', e); }

  try {
    if (!cand.length && groupNum) {
      const qs3 = await getDocs(query(collection(db,'hotelAssignments'), where('grupoNumero', '==', groupNum)));
      qs3.forEach(d => cand.push({ id:d.id, ...(d.data()||{}) }));
    }
  } catch (e) { D_HOTEL('ERROR query grupoNumero', e); }

  if (!cand.length) {
    if (cacheKey) state.cache.hotel.set(cacheKey, null);
    D_HOTEL('SIN ASIGNACIÓN → NULL');
    return null;
  }

  let elegido = null, score = 1e15;
  const rangoIni = toISO(g.fechaInicio), rangoFin = toISO(g.fechaFin);
  for (const x of cand) {
    const ci = toISO(x.checkIn), co = toISO(x.checkOut);
    let s = 5e14;
    if (ci && co && rangoIni && rangoFin) {
      const overlap = !(co < rangoIni || ci > rangoFin);
      s = overlap ? 0 : Math.abs(new Date(ci) - new Date(rangoIni));
    }
    if (s < score) { score = s; elegido = x; }
  }
  D_HOTEL('ASIGNACIÓN ELEGIDA', elegido);

  const { byId, bySlug, all } = await ensureHotelesIndex();
  let hotelDoc = null;

  const tryIds = [];
  if (elegido?.hotelId)     tryIds.push(String(elegido.hotelId));
  if (elegido?.hotelDocId)  tryIds.push(String(elegido.hotelDocId));
  if (elegido?.hotel?.id)   tryIds.push(String(elegido.hotel.id));
  if (elegido?.hotelRef && typeof elegido.hotelRef === 'object' && 'id' in elegido.hotelRef) {
    tryIds.push(String(elegido.hotelRef.id));
  }
  if (elegido?.hotelPath && typeof elegido.hotelPath === 'string') {
    const m = elegido.hotelPath.match(/hoteles\/([^/]+)/i);
    if (m) tryIds.push(m[1]);
  }
  for (const id of tryIds) {
    if (byId.has(id)) { hotelDoc = byId.get(id); D_HOTEL('MATCH ÍNDICE BYID', id); break; }
    try {
      const hd = await getDoc(doc(db,'hoteles', id));
      if (hd.exists()) { hotelDoc = { id:hd.id, ...(hd.data()||{}) }; break; }
    } catch (e) { D_HOTEL('ERROR GETDOC HOTELES por ID', id, e); }
  }

  if (!hotelDoc) {
    const s = norm(elegido?.nombre || elegido?.hotelNombre || '');
    const dest = norm(g.destino || '');
    if (s && bySlug.has(s)) {
      hotelDoc = bySlug.get(s);
    } else if (s) {
      const candidatos = [];
      for (const [slugName, docu] of bySlug) {
        if (slugName.includes(s) || s.includes(slugName)) candidatos.push(docu);
      }
      hotelDoc = candidatos.length === 1
        ? candidatos[0]
        : (candidatos.find(d => norm(d.destino||d.ciudad||'') === dest) || candidatos[0] || null);
      D_HOTEL('MATCH FUZZY', { candidatos, elegido: hotelDoc });
    }
  }

  if (!hotelDoc) {
    const dest = norm(g.destino || '');
    const ci = toISO(elegido?.checkIn), co = toISO(elegido?.checkOut);
    const overlapDays = (A,B,C,D)=>{ if(!A||!B||!C||!D) return 0;
      const s = Math.max(new Date(A).getTime(), new Date(C).getTime());
      const e = Math.min(new Date(B).getTime(), new Date(D).getTime());
      return (e>=s) ? Math.round((e - s)/86400000) + 1 : 0;
    };
    let candidatos = all.filter(h => norm(h.destino||h.ciudad||'') === dest);
    if (ci && co) {
      candidatos = candidatos
        .map(h => ({ h, ov: overlapDays(ci, co, toISO(h.fechaInicio), toISO(h.fechaFin)) }))
        .sort((a,b)=> b.ov - a.ov)
        .map(x=>x.h);
    }
    hotelDoc = candidatos[0] || null;
    D_HOTEL('HEURÍSTICA DESTINO/FECHAS', { elegido: hotelDoc, ci, co });
  }

  const out = {
    ...elegido,
    hotel: hotelDoc,
    hotelNombre: elegido?.nombre || elegido?.hotelNombre || hotelDoc?.nombre || ''
  };

  if (groupDocId) state.cache.hotel.set(groupDocId, out);
  if (groupNum)   state.cache.hotel.set(groupNum,   out);

  D_HOTEL('OUT LOADHOTELINFO', out);
  return out;
}
function normalizeVuelo(v){
  const get = (...keys)=>{
    for (const k of keys){
      const val = k.split('.').reduce((acc, part)=> (acc && acc[part]!==undefined)? acc[part] : undefined, v);
      if (val!==undefined && val!==null && val!=='') return val;
    }
    return '';
  };

  const numero      = get('numero','nro','numVuelo','vuelo','flightNumber','codigo','code');
  const proveedor   = get('proveedor','empresa','aerolinea','compania');

  // NUEVO: tipo transporte / tipo vuelo
  const tipoTransporte = (String(get('tipoTransporte')) || 'aereo').toLowerCase() || 'aereo';
  const tipoVuelo      = (tipoTransporte==='aereo')
    ? (String(get('tipoVuelo')||'charter').toLowerCase())
    : '';

  // Top-level (aéreo simple/charter o regular simple)
  const presentacionIdaHora     = get('presentacionIdaHora');
  const vueloIdaHora            = get('vueloIdaHora');
  const presentacionVueltaHora  = get('presentacionVueltaHora');
  const vueloVueltaHora         = get('vueloVueltaHora');

  // Terrestre (bus)
  const idaHora    = get('idaHora');
  const vueltaHora = get('vueltaHora');

  const origen      = get('origen','desde','from','salida.origen','salida.iata','origenIATA','origenSigla','origenCiudad');
  const destino     = get('destino','hasta','to','llegada.destino','llegada.iata','destinoIATA','destinoSigla','destinoCiudad');
  const fechaIda    = get('fechaIda','ida','salida.fecha','fechaSalida','fecha_ida','fecha');
  const fechaVuelta = get('fechaVuelta','vuelta','regreso.fecha','fechaRegreso','fecha_vuelta');

  // Tramos (aéreo regular multitramo) con horarios por tramo
  const trRaw = Array.isArray(v.tramos) ? v.tramos : [];
  const tramos = trRaw.map(t => ({
    aerolinea: String(t.aerolinea || '').toUpperCase(),
    numero:    String(t.numero    || '').toUpperCase(),
    origen:    String(t.origen    || '').toUpperCase(),
    destino:   String(t.destino   || '').toUpperCase(),
    fechaIda:  t.fechaIda    || '',
    fechaVuelta: t.fechaVuelta || '',
    presentacionIdaHora:     t.presentacionIdaHora     || '',
    vueloIdaHora:            t.vueloIdaHora            || '',
    presentacionVueltaHora:  t.presentacionVueltaHora  || '',
    vueloVueltaHora:         t.vueloVueltaHora         || '',
  }));

  // Reserva (si la manejas desde viajes.js)
  const reservaEstado       = (v.reservaEstado || '').toString().toLowerCase();
  const reservaFechaLimite  = get('reservaFechaLimite');

  return {
    numero, proveedor,
    tipoTransporte, tipoVuelo,
    origen, destino, fechaIda, fechaVuelta,
    presentacionIdaHora, vueloIdaHora, presentacionVueltaHora, vueloVueltaHora,
    idaHora, vueltaHora,
    tramos,
    reservaEstado, reservaFechaLimite
  };
}

/* ====== VUELOS (BÚSQUEDA ROBUSTA POR DOCID Y NUM NEGOCIO) ====== */
async function loadVuelosInfo(g){
  const docId = String(g.id || '').trim();
  const num   = String(g.numeroNegocio || '').trim();

  const cacheKey = `vuelos:${docId || num}`;
  if (state.cache.vuelos.has(cacheKey)) return state.cache.vuelos.get(cacheKey);

  let found = [];

  // 1) Esquema: campo grupoIds = array de docIds
  try {
    if (docId) {
      const qs1 = await getDocs(query(collection(db,'vuelos'), where('grupoIds','array-contains', docId)));
      qs1.forEach(d => found.push({ id:d.id, ...(d.data()||{}) }));
    }
  } catch (_) {}

  // 2) Legacy: grupoIds = array de numeros de negocio
  try {
    if (!found.length && num) {
      const qs2 = await getDocs(query(collection(db,'vuelos'), where('grupoIds','array-contains', num)));
      qs2.forEach(d => found.push({ id:d.id, ...(d.data()||{}) }));
    }
  } catch (_) {}

  // 3) Generalista: recorrer y chequear patrones frecuentes
  if (!found.length) {
    const ss = await getDocs(collection(db,'vuelos'));
    ss.forEach(d => {
      const v = d.data() || {};
      let match = false;

      // a) v.grupos: array de strings (docId o número)
      if (!match && Array.isArray(v.grupos)) {
        match = v.grupos.some(x => {
          if (typeof x === 'string') {
            return (docId && x === docId) || (num && x === num);
          }
          if (x && typeof x === 'object') {
            // b) v.grupos: array de objetos { id?, numeroNegocio?, grupoId? }
            const xid  = String(x.id || x.grupoId || '').trim();
            const xnum = String(x.numeroNegocio || x.numNegocio || '').trim();
            return (docId && xid && xid === docId) || (num && xnum && xnum === num);
          }
          return false;
        });
      }

      // c) campos sueltos: grupoId / grupoNumero en raíz
      if (!match) {
        const rootId  = String(v.grupoId || '').trim();
        const rootNum = String(v.grupoNumero || v.numeroNegocio || '').trim();
        match = (docId && rootId && rootId === docId) || (num && rootNum && rootNum === num);
      }

      if (match) found.push({ id:d.id, ...v });
    });
  }

  // Ordena por fecha de ida
  found.sort((a,b) => (toISO(a.fechaIda) || '').localeCompare(toISO(b.fechaIda) || ''));

  state.cache.vuelos.set(cacheKey, found);
  return found;
}

/* ====== ITINERARIO + BITÁCORA + VOUCHERS ====== */
function getSavedAsistencia(grupo, fechaISO, actividad){
  const byDate=grupo?.asistencias?.[fechaISO]; if(!byDate) return null;
  const key=slug(actividad||'actividad');
  if(Object.prototype.hasOwnProperty.call(byDate,key)) return byDate[key];
  for(const k of Object.keys(byDate)) if(slug(k)===key) return byDate[k];
  return null;
}
function setSavedAsistenciaLocal(grupo, fechaISO, actividad, data){
  const key=slug(actividad||'actividad'); (grupo.asistencias||={}); (grupo.asistencias[fechaISO]||={}); grupo.asistencias[fechaISO][key]=data;
}
function calcPlan(actividad, grupo){
  const a=actividad||{}; const ad=Number(a.adultos||0), es=Number(a.estudiantes||0); const s=ad+es;
  if(s>0) return s; const base=(grupo && (grupo.cantidadgrupo!=null?grupo.cantidadgrupo:grupo.pax)); return Number(base||0);
}

function countItinHits(g, qNorm){
  if(!qNorm) return 0;
  let c=0;
  const map=g.itinerario||{};
  for(const f of Object.keys(map)){
    const arr = Array.isArray(map[f]) ? map[f] : [];
    c += arr.filter(a => norm(textoBusquedaItinerario(a)).includes(qNorm)).length;
  }
  return c;
}

/*
 * Determina cómo presentar una actividad que no está registrada
 * como servicio formal en servicios.js.
 */
function clasificarActividadOperativa(nombre = '') {
  const texto = nombreHorarioItinerario(nombre);

  if (
    texto.includes('DESAYUNO') ||
    texto.includes('ALMUERZO HOTEL') ||
    texto.includes('ALMUERZO EN HOTEL') ||
    texto.includes('CENA HOTEL') ||
    texto.includes('CENA EN HOTEL')
  ) {
    return {
      tipo: 'COMIDA_HOTEL',
      etiqueta: 'COMIDA EN HOTEL'
    };
  }

  if (
    texto === 'SALIDA' ||
    texto.startsWith('SALIDA ') ||
    texto === 'TRASLADO' ||
    texto.startsWith('TRASLADO ') ||
    texto.startsWith('BUS ')
  ) {
    return {
      tipo: 'TRASLADO',
      etiqueta: 'TRASLADO'
    };
  }

  return {
    tipo: 'OTRA',
    etiqueta: 'ACTIVIDAD OPERATIVA'
  };
}


/*
 * Guarda la asistencia y, cuando corresponde, agrega una nota
 * a la bitácora de esa actividad.
 *
 * En un servicio formal la asistencia es obligatoria.
 * En una actividad operativa asistencia y comentario son opcionales.
 */
async function guardarRegistroActividad({
  grupo,
  fechaISO,
  act,
  tarjeta,
  servicioFormal
}) {
  const actName = String(
    act?.actividad ||
    'ACTIVIDAD'
  ).trim();

  const actKey = slug(actName);

  const inputAsistencia = tarjeta.querySelector(
    '.rtAsistenciaActividad'
  );

  const inputComentario = tarjeta.querySelector(
    '.rtComentarioActividad'
  );

  const botonGuardar = tarjeta.querySelector(
    '.rtGuardarActividad'
  );

  const bitItems = tarjeta.querySelector(
    '.bitItems'
  );

  const valorAsistencia = String(
    inputAsistencia?.value ?? ''
  ).trim();

  const nota = String(
    inputComentario?.value ?? ''
  ).trim();

  if (servicioFormal && valorAsistencia === '') {
    alert('Ingresa la asistencia del servicio.');
    inputAsistencia?.focus();
    return;
  }

  if (!servicioFormal && nota === '') {
    alert('Escribe un comentario para guardar.');
    inputComentario?.focus();
    return;
  }

  let pax = null;

  if (valorAsistencia !== '') {
    pax = Number(valorAsistencia);

    if (
      !Number.isFinite(pax) ||
      pax < 0
    ) {
      alert(
        'LA ASISTENCIA DEBE SER UN NÚMERO VÁLIDO.'
      );

      inputAsistencia?.focus();
      return;
    }
  }

  if (botonGuardar) {
    botonGuardar.disabled = true;
    botonGuardar.textContent = 'GUARDANDO…';
  }

  try {
    const usuario = auth.currentUser;

    if (!usuario) {
      throw new Error(
        'No existe una sesión activa.'
      );
    }

    const refGrupo = doc(db, 'grupos', grupo.id);
    const registro = await runTransaction(db, async tx => {
      const snapshot = await tx.get(refGrupo);
      if (!snapshot.exists()) throw new Error('El grupo ya no está disponible.');
      const anterior = getSavedAsistencia(snapshot.data(), fechaISO, actName) || {};
      const declaradaPorGeneral = anterior.origen === 'COORDINACION_GENERAL';
      const cambiaAsistencia = pax !== null && pax !== Number(anterior.paxFinal);
      const esStaff = STAFF_EMAILS.has(String(usuario.email || '').trim().toLowerCase());
      if (declaradaPorGeneral && cambiaAsistencia && !esStaff) {
        throw new Error('Coordinación General ya declaró la asistencia de esta actividad.');
      }

      const datos = { ...anterior, notas: nota };
      if (!declaradaPorGeneral || (esStaff && cambiaAsistencia)) {
        datos.byUid = usuario.uid;
        datos.byEmail = String(usuario.email || '').toLowerCase();
        datos.updatedAt = serverTimestamp();
        if (pax !== null) {
          datos.paxFinal = pax;
          if (cambiaAsistencia) {
            if (esStaff) datos.origen = 'STAFF';
            delete datos.estudiantes;
            delete datos.adultos;
          }
        }
      }
      tx.update(refGrupo, { [`asistencias.${fechaISO}.${actKey}`]: datos });
      return datos;
    });
    setSavedAsistenciaLocal(grupo, fechaISO, actName, {
      ...registro,
      updatedAt: registro.origen === 'COORDINACION_GENERAL' ? registro.updatedAt : new Date()
    });

    /*
     * La bitácora solo recibe un documento cuando efectivamente
     * se escribió un comentario.
     */
    if (nota) {
      const timeId = timeIdNowMs();

      const refBitacora = doc(
        db,
        'grupos',
        grupo.id,
        'bitacora',
        actKey,
        fechaISO,
        timeId
      );

      await setDoc(
        refBitacora,
        {
          texto:
            nota,

          byUid:
            usuario.uid,

          byEmail:
            String(
              usuario.email ||
              ''
            ).toLowerCase(),

          ts:
            serverTimestamp()
        }
      );

      /*
       * Mantiene el comportamiento actual:
       * una nota de bitácora genera una alerta para Operaciones.
       */
      await addDoc(
        collection(
          db,
          'alertas'
        ),
        {
          audience:
            '',

          mensaje:
            `NOTA EN ${actName.toUpperCase()}: ${nota.toUpperCase()}`,

          createdAt:
            serverTimestamp(),

          createdBy: {
            uid:
              state.user.uid,

            email:
              String(
                state.user.email ||
                ''
              ).toLowerCase()
          },

          readBy:
            {},

          groupInfo: {
            grupoId:
              grupo.id,

            nombre:
              nombreOperativoGrupo(
                grupo
              ),

            code:
              String(
                grupo.numeroNegocio ||
                ''
              ) +
              (
                grupo.identificador
                  ? `-${grupo.identificador}`
                  : ''
              ),

            destino:
              grupo.destino ||
              null,

            programa:
              grupo.programa ||
              null,

            fechaActividad:
              fechaISO,

            actividad:
              actName
          }
        }
      );

      if (bitItems) {
        await loadBitacora(
          grupo.id,
          fechaISO,
          actKey,
          bitItems
        );
      }

      if (inputComentario) {
        inputComentario.value = '';
      }

      await window.renderGlobalAlertsV2();
    }

    if(inputAsistencia)inputAsistencia.defaultValue=inputAsistencia.value;
    actualizarResumenRegistroActividad(
      tarjeta,
      grupo,
      fechaISO,
      actName
    );

    if (botonGuardar) {
      botonGuardar.textContent = 'GUARDADO';
    }

    setTimeout(
      () => {
        if (botonGuardar) {
          botonGuardar.textContent = 'GUARDAR';
          botonGuardar.disabled = false;
        }
      },
      900
    );
  } catch (error) {
    console.error(
      'guardarRegistroActividad',
      error
    );

    if (botonGuardar) {
      botonGuardar.disabled = false;
      botonGuardar.textContent = 'GUARDAR';
    }

    alert(
      'NO SE PUDO GUARDAR LA ACTIVIDAD.'
    );
  }
}


/*
 * Actualiza el pequeño indicador que aparece junto al nombre
 * de una actividad operativa.
 */
function actualizarResumenRegistroActividad(
  tarjeta,
  grupo,
  fechaISO,
  actName
) {
  const resumen = tarjeta.querySelector(
    '.rtResumenOperativo'
  );

  if (!resumen) {
    return;
  }

  const guardado = getSavedAsistencia(
    grupo,
    fechaISO,
    actName
  );

  if (
    guardado?.paxFinal !== undefined &&
    guardado?.paxFinal !== null
  ) {
    resumen.textContent =
      `PAX: ${guardado.paxFinal}`;

    resumen.hidden = false;
  } else {
    resumen.textContent = '';
    resumen.hidden = true;
  }
}


/*
 * Abre y cierra el registro opcional de una actividad operativa.
 */
async function alternarRegistroActividadOperativa({
  grupo,
  fechaISO,
  act,
  tarjeta
}) {
  const panel = tarjeta.querySelector(
    '.rtRegistroOperativo'
  );

  const boton = tarjeta.querySelector(
    '.rtAbrirOperativo'
  );

  const bitItems = tarjeta.querySelector(
    '.bitItems'
  );

  if (
    !panel ||
    !boton
  ) {
    return;
  }

  const abrir = panel.hidden;

  panel.hidden = !abrir;

  boton.textContent =
    abrir
      ? '−'
      : '+';

  boton.setAttribute(
    'aria-expanded',
    abrir
      ? 'true'
      : 'false'
  );

  /*
   * La bitácora de actividades operativas se descarga solamente
   * cuando el coordinador abre el panel.
   */
  if (
    abrir &&
    bitItems &&
    bitItems.dataset.loaded !== 'true'
  ) {
    bitItems.dataset.loaded = 'true';

    await loadBitacora(
      grupo.id,
      fechaISO,
      slug(
        act?.actividad ||
        'ACTIVIDAD'
      ),
      bitItems
    );
  }
}

function renderItinerario(g, pane, preferDate) {
  pane.rtActualizarDia=null;
  pane.replaceChildren();

  const itinerario = g?.itinerario || {};
  if (!Object.keys(itinerario).length) {
    pane.innerHTML = '<div class="muted">SIN ITINERARIO CARGADO.</div>';
    return 0;
  }

  const fechas = rangoFechas(g.fechaInicio, g.fechaFin);
  if (!fechas.length) {
    pane.innerHTML = '<div class="muted">FECHAS NO DEFINIDAS.</div>';
    return 0;
  }

  const qNorm = norm(state.groupQ || '');
  const visibles = qNorm
    ? fechas.filter(fecha => (itinerario[fecha] || []).some(act =>
        norm(textoBusquedaItinerario(act))
          .includes(qNorm)
      ))
    : fechas;

  if (!visibles.length) {
    pane.innerHTML = '<div class="muted">SIN COINCIDENCIAS PARA EL ITINERARIO.</div>';
    return 0;
  }

  const columnas = fechas.length <= 4 ? fechas.length : fechas.length <= 6 ? 3 : 4;
  const barra = document.createElement('div');
  barra.className = 'date-pills rtFechasItinerario';
  barra.style.setProperty('--rt-columnas-fechas', columnas);

  const panelActividades = document.createElement('div');
  pane.append(barra, panelActividades);

  let fechaMostrada='';
  function mostrarDia(fecha, conservar=false) {
    let actividades=conservar&&fechaMostrada===fecha?panelActividades.firstElementChild:null;
    if(!actividades){
      actividades=document.createElement('div');actividades.className='acts';
      panelActividades.replaceChildren(actividades);
    }
    fechaMostrada=fecha;
    void renderActs(g,fecha,actividades,conservar).then(()=>rtControlPortal?.pintar());
  }
  pane.rtActualizarDia=()=>mostrarDia(fechaMostrada,true);

  const clave = `rt_last_date_${g.id}`;
  const inicial = [preferDate, localStorage.getItem(clave), toISO(new Date())]
    .find(fecha => visibles.includes(fecha)) || visibles[0];

  const formato = new Intl.DateTimeFormat('es-CL', {
    weekday: 'long',
    timeZone: 'UTC'
  });

  for (const fecha of visibles) {
    const boton = document.createElement('button');
    boton.type = 'button';
    boton.className = 'pill';
    boton.title = dmy(fecha);
    boton.dataset.fecha = fecha;

    const nombre = formato.format(new Date(`${fecha}T12:00:00Z`));
    const dia = document.createElement('span');
    dia.textContent = nombre[0].toUpperCase() + nombre.slice(1);
    const numero = document.createElement('span');
    numero.textContent = String(Number(fecha.slice(-2)));
    boton.append(dia, numero);

    boton.classList.toggle('active', fecha === inicial);
    boton.setAttribute('aria-pressed', String(fecha === inicial));

    boton.onclick = () => {
      for (const otro of barra.querySelectorAll('button')) {
        otro.classList.toggle('active', otro === boton);
        otro.setAttribute('aria-pressed', String(otro === boton));
      }

      localStorage.setItem(clave, fecha);
      mostrarDia(fecha);
    };

    barra.append(boton);
  }

  localStorage.setItem(clave,inicial);
  mostrarDia(inicial);
  return countItinHits(g, qNorm);
}

async function renderActs(
  grupo,
  fechaISO,
  contenedor,
  conservar=false
) {
  const generacion=(contenedor.rtGeneracion||0)+1;contenedor.rtGeneracion=generacion;
  const existentes=new Map();
  if(conservar)for(const card of contenedor.querySelectorAll('.rtTarjetaActividad[data-rt-clave]'))existentes.set(card.dataset.rtClave,card);
  const cont=document.createDocumentFragment();
  const commit=()=>{if(contenedor.rtGeneracion===generacion)contenedor.replaceChildren(cont);};

  /*
   * Banner de alojamiento y último día.
   */
  try {
    const top = document.createElement(
      'div'
    );

    top.className = 'act';

    const hoteles =
      await loadHotelesInfo(
        grupo
      ) || [];

    const contextoHotel = hotelContextForDay(hoteles, fechaISO);
    const matchHotel = contextoHotel.current;
    const nombreHotel = hotel => String(hotel?.hotelNombre || hotel?.hotel?.nombre || '').toUpperCase();
    const hotelName = nombreHotel(matchHotel);
    const nextHotelName = nombreHotel(contextoHotel.nextSameDay);

    const isLastDay =
      toISO(
        grupo.fechaFin
      ) === fechaISO;

    let linea = '';

    if (hotelName) {
      linea =
        contextoHotel.saliente
          ? `CHECK OUT DE "${hotelName}"${nextHotelName ? ' · CHECK IN EN "' + nextHotelName + '"' : ''}`
          : `ALOJAMIENTO EN "${hotelName}"`;
    }

    if (isLastDay) {
      linea = linea
        ? `${linea} · ÚLTIMO DÍA DEL VIAJE`
        : 'ÚLTIMO DÍA DEL VIAJE';
    }

    if (linea) {
      top.innerHTML =
        `<h4>${escapeHTMLServicio(linea)}</h4>`;

      cont.appendChild(
        top
      );
    }
  } catch (error) {
    D_HOTEL(
      'ERROR BANNER ALOJAMIENTO/ÚLTIMO DÍA',
      error
    );
  }

  if(contenedor.rtGeneracion!==generacion)return;
  const busqueda = norm(
    state.groupQ ||
    ''
  );

  let actividades =
    grupo.itinerario?.[fechaISO] ||
    [];

  if (!Array.isArray(actividades)) {
    actividades = Object.values(
      actividades ||
      {}
    ).filter(
      item =>
        item &&
        typeof item === 'object'
    );
  }

  /*
   * IMPORTANTE:
   * Ya no se elimina DESAYUNO HOTEL.
   * Todas las actividades del itinerario se muestran.
   */
  const filasActuales=filasDia(fechaISO,actividades);
  const claves=new Map(actividades.map((act,i)=>[act,filasActuales[i]?.clave]));
  actividades = actividades
    .slice()
    .sort(compararHorarioItinerario);

  if (busqueda) {
    actividades = actividades.filter(
      actividad =>
        norm(
          textoBusquedaItinerario(actividad)
        ).includes(
          busqueda
        )
    );
  }

  if (!actividades.length) {
    const vacio=document.createElement('div');vacio.className='muted';vacio.textContent='SIN ACTIVIDADES PARA ESTE DÍA.';cont.append(vacio);commit();
    return;
  }

  /*
   * Primero se crean todas las tarjetas inmediatamente.
   * Después cada una resuelve su servicio en segundo plano.
   */
  for (const act of actividades) {
    const claveRT=claves.get(act);
    const previa=existentes.get(claveRT);
    if(previa){cont.append(previa);continue;}
    const actName = String(
      act?.actividad ||
      'ACTIVIDAD'
    ).trim();

    const actKey = slug(
      actName
    );

    const estado =
      grupo
        .serviciosEstado
        ?.[fechaISO]
        ?.[actKey]
        ?.estado ||
      '';

    const tarjeta =
      document.createElement(
        'div'
      );

    tarjeta.className =
      'act rtTarjetaActividad';

    tarjeta.dataset.actKey =
      actKey;
    if(claveRT)tarjeta.dataset.rtClave=claveRT;

    const horario = horarioItinerario(act);

    const estadoHTML = estado
      ? (
          ' · <span class="muted">' +
          escapeHTMLServicio(
            String(
              estado
            ).toUpperCase()
          ) +
          '</span>'
        )
      : '';

    /*
     * Encabezado inmediato mientras se determina si es un
     * servicio formal o una actividad operativa.
     */
    tarjeta.innerHTML = `
      <div
        class="rtEncabezadoActividad"
        style="
          display:flex;
          align-items:center;
          gap:.65rem;
        "
      >
        <h4
          style="
            margin:0;
            flex:1;
            min-width:0;
            overflow-wrap:anywhere;
          "
        >
          ${escapeHTMLServicio(
            actName.toUpperCase()
          )}
          ${estadoHTML}
          <span class="muted" style="display:block;font-size:.85em">
            ${escapeHTMLServicio(horario)}
          </span>
        </h4>

        <span
          class="muted rtCargandoActividad"
          style="
            flex:0 0 auto;
            font-size:.8rem;
          "
        >
          CARGANDO…
        </span>
      </div>

      <div class="rtContenidoActividad"></div>
    `;

    cont.appendChild(
      tarjeta
    );

    /*
     * La búsqueda del servicio ocurre sin bloquear la carga
     * del resto del itinerario.
     */
    (async () => {
      let servicio = null;

      try {
        servicio = await findServicio({
          destino:
            act.servicioDestino ||
            grupo.destino,

          anoViaje:
            grupo.anoViaje ||
            state.anoViajeActivo,

          servicioId:
            act.servicioId ||
            '',

          nombre:
            actName
        });
      } catch (error) {
        console.warn(
          'findServicio falló',
          {
            destino:
              grupo.destino,

            actividad:
              actName,

            error
          }
        );

        servicio = null;
      }

      const cargando =
        tarjeta.querySelector(
          '.rtCargandoActividad'
        );

      cargando?.remove();

      const contenido =
        tarjeta.querySelector(
          '.rtContenidoActividad'
        );

      if (!contenido) {
        return;
      }

      const guardado =
        getSavedAsistencia(
          grupo,
          fechaISO,
          actName
        );

      const paxInicial =
        guardado?.paxFinal ??
        '';
      const asistenciaGeneral = guardado?.origen === 'COORDINACION_GENERAL'
        ? '<p class="muted">Asistencia declarada por Coordinación General' +
          (guardado.updatedAt?.toDate ? ' · ' + escapeHTMLServicio(fmtChile(guardado.updatedAt.toDate())) : '') +
          '</p>' : '';

      /*
       * =====================================================
       * SERVICIO FORMAL REGISTRADO EN servicios.js
       * =====================================================
       */
      if (servicio) {
        tarjeta.classList.add(
          'rtServicioFormal'
        );

        const tipoRaw = String(
          servicio.voucher ||
          'No Aplica'
        );

        const tipoVoucher =
          /electron/i.test(tipoRaw)
            ? 'ELECTRONICO'
            : /fisic/i.test(tipoRaw)
              ? 'FISICO'
              : /correo/i.test(tipoRaw)
                ? 'CORREO'
                : 'NOAPLICA';

        contenido.innerHTML = `
          ${asistenciaGeneral}
          <div
            class="rowflex"
            style="margin:.35rem 0"
          >
            <input
              class="rtAsistenciaActividad"
              type="number"
              min="0"
              inputmode="numeric"
              placeholder="N° ASISTENCIA"
              value="${escapeHTMLServicio(
                paxInicial
              )}"
            />

            <label class="rtEtiquetaComentario">
              Comentario para Operaciones
              <textarea
                class="rtComentarioActividad"
                placeholder="Cuéntanos cómo fue esta actividad para el grupo o si hubo algo que debamos saber."
              ></textarea>
            </label>

            <button
              class="btn ok rtGuardarActividad"
              type="button"
            >
              GUARDAR
            </button>

            <span class="btnVchWrap"></span>

            <button
              class="btn sec btnActInfo"
              type="button"
            >
              VER DETALLE
            </button>
          </div>

          <div
            class="bitacora"
            style="margin-top:.4rem"
          >
            <div
              class="muted"
              style="margin-bottom:.25rem"
            >
              BITÁCORA DE ESTA ACTIVIDAD
            </div>

            <div
              class="bitItems"
              style="display:grid;gap:.35rem"
            >
              <div class="muted">
                CARGANDO…
              </div>
            </div>
          </div>
        `;

        const botonGuardar =
          tarjeta.querySelector(
            '.rtGuardarActividad'
          );

        botonGuardar.onclick =
          async () => {
            await guardarRegistroActividad({
              grupo,
              fechaISO,
              act,
              tarjeta,
              servicioFormal:
                true
            });
          };

        const botonDetalle =
          tarjeta.querySelector(
            '.btnActInfo'
          );

        botonDetalle.onclick =
          async () => {
            try {
              await openActividadModal(
                grupo,
                fechaISO,
                act,
                servicio,
                tipoVoucher
              );
            } catch (error) {
              console.error(
                'openActividadModal error',
                error
              );
            }
          };

        /*
         * Solo los servicios formales pueden tener finalización,
         * voucher, clave o confirmación por correo.
         */
        if (
          tipoVoucher !==
          'NOAPLICA'
        ) {
          const wrap =
            tarjeta.querySelector(
              '.btnVchWrap'
            );

          if (wrap) {
            const botonFinalizar =
              document.createElement(
                'button'
              );

            botonFinalizar.type =
              'button';

            botonFinalizar.className =
              'btn sec';

            botonFinalizar.textContent =
              tipoVoucher === 'CORREO'
                ? (grupo.vouchersGestionGeneral?.[fechaISO]?.[slug(actName)]
                  ? 'VER VOUCHER ENVIADO' : 'VOUCHER POR CORREO')
                : 'FINALIZAR…';

            botonFinalizar.onclick =
              async () => {
                await openVoucherModal(
                  grupo,
                  fechaISO,
                  act,
                  servicio,
                  tipoVoucher
                );
              };

            wrap.replaceWith(
              botonFinalizar
            );
          }
        }

        const bitItems =
          tarjeta.querySelector(
            '.bitItems'
          );

        loadBitacora(
          grupo.id,
          fechaISO,
          actKey,
          bitItems
        ).catch(
          error => {
            console.error(
              error
            );

            bitItems.innerHTML =
              '<div class="muted">' +
                'NO SE PUDO CARGAR LA BITÁCORA.' +
              '</div>';
          }
        );

        return;
      }

      /*
       * =====================================================
       * ACTIVIDAD OPERATIVA SIN SERVICIO FORMAL
       * =====================================================
       */
      tarjeta.classList.add(
        'rtActividadOperativa'
      );

      const clasificacion =
        clasificarActividadOperativa(
          actName
        );

      const encabezado =
        tarjeta.querySelector(
          '.rtEncabezadoActividad'
        );

      /*
       * El encabezado queda compacto:
       * nombre, indicador de asistencia si existe y botón +.
       */
      encabezado.insertAdjacentHTML(
        'beforeend',
        `
          <div
            style="
              display:flex;
              align-items:center;
              gap:.5rem;
              flex:0 0 auto;
            "
          >
            <span
              class="muted rtResumenOperativo"
              ${
                paxInicial === ''
                  ? 'hidden'
                  : ''
              }
            >
              ${
                paxInicial === ''
                  ? ''
                  : `PAX: ${escapeHTMLServicio(
                      paxInicial
                    )}`
              }
            </span>

            <button
              class="btn sec rtAbrirOperativo"
              type="button"
              aria-expanded="false"
              aria-label="Abrir registro de actividad"
              title="REGISTRO DE ACTIVIDAD"
              style="
                width:38px;
                min-width:38px;
                height:38px;
                padding:0;
                border-radius:50%;
                font-size:1.4rem;
                line-height:1;
              "
            >
              +
            </button>
          </div>
        `
      );

      contenido.innerHTML = `
        <div
          class="rtRegistroOperativo"
          hidden
          style="
            margin-top:.65rem;
            padding-top:.65rem;
            border-top:1px solid #ddd;
          "
        >
          <div
            class="muted"
            style="margin-bottom:.45rem"
          >
            ${escapeHTMLServicio(
              clasificacion.etiqueta
            )}
            ·
          </div>

          <div
            class="rowflex"
            style="margin:.35rem 0"
          >
            <input
              class="rtAsistenciaActividad"
              type="number"
              min="0"
              inputmode="numeric"
              placeholder="ASISTENCIA (OPCIONAL)"
              value="${escapeHTMLServicio(
                paxInicial
              )}"
            />

            <label class="rtEtiquetaComentario">
              Comentario para Operaciones *
              <textarea
                class="rtComentarioActividad"
                aria-required="true"
                placeholder="Cuéntanos cómo fue esta actividad para el grupo o si hubo algo que debamos saber."
              ></textarea>
            </label>

            <button
              class="btn ok rtGuardarActividad"
              type="button"
            >
              GUARDAR
            </button>
          </div>

          <div
            class="bitacora"
            style="margin-top:.4rem"
          >
            <div
              class="muted"
              style="margin-bottom:.25rem"
            >
              BITÁCORA
            </div>

            <div
              class="bitItems"
              data-loaded="false"
              style="display:grid;gap:.35rem"
            >
              <div class="muted">
                ABRE EL REGISTRO PARA CARGAR LA BITÁCORA.
              </div>
            </div>
          </div>
        </div>
      `;

      const botonAbrir =
        tarjeta.querySelector(
          '.rtAbrirOperativo'
        );

      botonAbrir.onclick =
        async () => {
          await alternarRegistroActividadOperativa({
            grupo,
            fechaISO,
            act,
            tarjeta
          });
        };

      const botonGuardar =
        tarjeta.querySelector(
          '.rtGuardarActividad'
        );

      botonGuardar.onclick =
        async () => {
          await guardarRegistroActividad({
            grupo,
            fechaISO,
            act,
            tarjeta,
            servicioFormal:
              false
          });
        };
    })();
  }
  commit();
}

async function loadBitacora(grupoId, fechaISO, actKey, wrap){
  wrap.innerHTML='<div class="muted">CARGANDO…</div>';
  try{
    const coll = collection(db,'grupos',grupoId,'bitacora',actKey,fechaISO);
    const qs=await getDocs(query(coll,orderBy('ts','desc'),limit(50)));
    const frag=document.createDocumentFragment();
    qs.forEach(d=>{ const x=d.data()||{}; const quien=String(x.byEmail||x.byUid||'USUARIO').toUpperCase();
      const cuando=x.ts?.seconds?new Date(x.ts.seconds*1000):null;
      const hora=cuando?cuando.toLocaleString('es-CL').toUpperCase():'';
      const div=document.createElement('div'); div.className='meta';
      div.textContent=`• ${(x.texto||'').toString().toUpperCase()} — ${quien}${hora?(' · '+hora):''}`; frag.appendChild(div);
    });
    wrap.innerHTML=''; wrap.appendChild(frag); if(!qs.size) wrap.innerHTML='<div class="muted">AÚN NO HAY NOTAS.</div>';
  }catch(e){ console.error(e); wrap.innerHTML='<div class="muted">NO SE PUDO CARGAR LA BITÁCORA.</div>'; }
}

/* ====== VIAJE: INICIO / TÉRMINO / REVERSIÓN ====== */
async function openInicioViajeModal(g){
  const back  = document.getElementById('modalBack');
  const title = document.getElementById('modalTitle');
  const body  = document.getElementById('modalBody');

  title.textContent = `INICIO DE VIAJE — ${dmy(g.fechaInicio)}`;

  const plan = paxOf(g);
  // Fotografía de la nómina para comparar con la asistencia declarada.
  // Una falla de consulta no impide el despacho: queda identificada la fuente alternativa.
  let paxPlanInicio = { total: plan, A: null, E: null, fuente: 'planificacion_grupo' };
  try {
    const nomina = await cargarDatosNomina(g, true);
    const resumen = await resumirPaxNomina(g, nomina);
    paxPlanInicio = {
      total: resumen.total,
      A: resumen.sinTipo ? null : resumen.A.total,
      E: resumen.sinTipo ? null : resumen.E.total,
      fuente: 'nomina'
    };
  } catch (error) {
    console.warn('[INICIO] Nómina no disponible; se utiliza planificación del grupo.', error);
  }
  const preA = Number(g?.paxViajando?.A || 0);
  const preE = Number(g?.paxViajando?.E || 0);

  body.innerHTML = `
    <div class="meta">PLANIFICADO: <strong>${paxPlanInicio.total}</strong> PAX${paxPlanInicio.A !== null ? ` (A:${paxPlanInicio.A} · E:${paxPlanInicio.E})` : ''}${paxPlanInicio.fuente !== 'nomina' ? ' · Nómina no disponible' : ''}</div>
    <div class="rowflex" style="margin:.5rem 0">
      <input id="ivA" type="number" min="0" inputmode="numeric" placeholder="ADULTOS (A)" value="${preA||''}" />
      <input id="ivE" type="number" min="0" inputmode="numeric" placeholder="ESTUDIANTES (E)" value="${preE||''}" />
    </div>
    <div class="meta">TOTAL REAL: <strong id="ivTot">${(preA+preE)||0}</strong></div>
    <div class="rowflex" style="margin-top:.6rem">
      <button id="ivSave" class="btn ok">GUARDAR</button>
    </div>`;

  const $A = body.querySelector('#ivA');
  const $E = body.querySelector('#ivE');
  const $T = body.querySelector('#ivTot');
  const recalc = () => { const t = Number($A.value||0)+Number($E.value||0); $T.textContent = t; };
  $A.oninput = recalc; $E.oninput = recalc;

   // === REEMPLAZA DESDE AQUÍ ===
   const btnGuardarInicio = body.querySelector('#ivSave');
   btnGuardarInicio.onclick = async () => {
     if (btnGuardarInicio.disabled) return;
     const A = Number($A.value || 0);
     const E = Number($E.value || 0);
     const total = A + E;
     if (![A, E, total].every(n => Number.isSafeInteger(n) && n >= 0)) {
       alert('Ingresa cantidades enteras y no negativas.');
       return;
     }
   
     // Si no es el día de inicio y NO es STAFF, pedimos confirmación
     if (!isToday(g.fechaInicio) && !state.is){
       const ok = confirm('No es el día de inicio. ¿Confirmar de todas formas?');
       if (!ok) return;
     }
   
     const path = doc(db,'grupos',g.id);
     btnGuardarInicio.disabled = true;
     const inicioId = crypto.randomUUID();
     const by = (state.user.email || '').toLowerCase();
     // Guardado atómico: un doble clic u otro dispositivo no inicia el mismo viaje dos veces.
     try {
       await runTransaction(db, async tx => {
         const snap = await tx.get(path);
         if (!snap.exists()) throw new Error('El grupo no existe.');
         const actual = snap.data();
         if (actual.viaje?.inicio?.at || ['EN_CURSO','FINALIZADO'].includes(actual.viaje?.estado)) {
           throw new Error('El viaje ya fue iniciado. Actualiza el portal.');
         }
         tx.update(path, {
           paxViajando: { A, E, total, by, updatedAt: serverTimestamp() },
           viaje: {
             ...(actual.viaje || {}), estado: 'EN_CURSO',
             inicio: { at: serverTimestamp(), by, inicioId, paxPlanificado: paxPlanInicio }
           }
         });
       });
     } catch (e) {
       console.error('INICIO: updateDoc FAILED', e?.code, e);
       alert('No fue posible guardar el inicio del viaje. ' + (e?.message || e?.code || ''));
       btnGuardarInicio.disabled = false;
       return; // aborta si falló el guardado principal
     }
   
     // 2) Log inmutable (si falla, no bloquea)
     try {
       await appendViajeLog(g.id, 'INICIO', `INICIO DE VIAJE — A:${A} · E:${E} · TOTAL:${total}`, { A, E, total, inicioId, paxPlanificado: paxPlanInicio });
     } catch (e) {
       console.warn('appendViajeLog falló (no bloquea):', e?.code, e);
     }
   
     // 3) Refresco local + re-render (si falla, no bloquea)
     try {
       g.paxViajando = { A, E, total };
       g.viaje = { ...(g.viaje||{}), estado:'EN_CURSO', inicio:{ at:new Date(), by, inicioId, paxPlanificado: paxPlanInicio } };
       document.getElementById('modalBack').style.display='none';
       await renderOneGroup(g);
     } catch (e) {
       console.warn('renderOneGroup después de inicio falló (no bloquea):', e?.code, e);
     }
   };

  document.getElementById('modalClose').onclick = () => { document.getElementById('modalBack').style.display='none'; };
  back.style.display = 'flex';
}

function coordinadorCierreActual() {
  const id = state.viewingCoordId === '__ALL__' ? '' : getActiveCoordIdForGastos();
  return id && id !== 'self' ? id : '';
}

async function ensureFinanzasSummary(groupId){
  try{
    const d = await getDoc(doc(db,'grupos',groupId,'finanzas','summary'));
    if (!d.exists()) return null;
    const summary = d.data() || {};
    const cid = coordinadorCierreActual();
    return cid ? summary.porCoordinador?.[cid] || null : summary;
  }catch(_){ return null; }
}

async function openTerminoViajeModal(g){
  // BLOQUEO: exige cierre financiero antes de permitir finalizar viaje
  const finSum = await ensureFinanzasSummary(g.id);
  if (!finSum || finSum.closed !== true){
    alert('Debes cerrar FINANZAS (transferencia y boleta) antes de terminar el viaje.');
    // abrir pestaña FINANZAS si existe
    const paneFin = document.getElementById('paneFin');
    if (paneFin){ 
      document.getElementById('paneResumen')?.style && (document.getElementById('paneResumen').style.display='none');
      document.getElementById('paneItin')?.style && (document.getElementById('paneItin').style.display='none');
      paneFin.style.display='';
    }
    return;
  }
   
  if (!g?.viaje?.inicio?.at && !state.is){
    alert('Aún no se ha registrado el inicio del viaje.');
    return;
  }
  const back  = document.getElementById('modalBack');
  const title = document.getElementById('modalTitle');
  const body  = document.getElementById('modalBody');

  title.textContent = `TERMINAR VIAJE — ${dmy(g.fechaFin)}`;

  body.innerHTML = `
    <div class="meta">¿Deseas cerrar el viaje? Esto pedirá confirmación de administración.</div>
    <label class="meta" style="display:flex;gap:.5rem;align-items:center"><input id="rvRend" type="checkbox"> RENDICIÓN HECHA</label>
    <label class="meta" style="display:flex;gap:.5rem;align-items:center"><input id="rvBol"  type="checkbox"> BOLETA ENTREGADA</label>
    <div class="rowflex" style="margin-top:.6rem">
      <button id="tvSave" class="btn warn">FINALIZAR VIAJE</button>
    </div>`;

  body.querySelector('#tvSave').onclick = async () => {
    const rend = !!body.querySelector('#rvRend').checked;
    const bol  = !!body.querySelector('#rvBol').checked;
    try{
      const path = doc(db,'grupos',g.id);
      await updateDoc(path, {
        viaje: { ...(g.viaje||{}), estado:'FINALIZADO', fin:{ at: serverTimestamp(), by:(state.user.email||'').toLowerCase(), rendicionOk: rend, boletaOk: bol } }
      });
      await appendViajeLog(g.id, 'FIN', `FINALIZAR VIAJE${rend?' · RENDICIÓN OK':''}${bol?' · BOLETA OK':''}`, { rend, bol }); 
      g.viaje = { ...(g.viaje||{}), estado:'FINALIZADO', fin:{ at: new Date(), by:(state.user.email||'').toLowerCase(), rendicionOk: rend, boletaOk: bol } };
      document.getElementById('modalBack').style.display='none';
      await renderOneGroup(g);
    }catch(e){
      console.error(e);
      alert('No fue posible finalizar el viaje.');
    }
  };

  document.getElementById('modalClose').onclick = () => { document.getElementById('modalBack').style.display='none'; };
  back.style.display = 'flex';
}

// Reversión (solo STAFF)
async function staffReopenInicio(g){
  if (!state.is){ alert('Solo staff puede reabrir el inicio.'); return; }
  const ok = confirm('¿Reabrir INICIO DE VIAJE? (se habilitará el botón de inicio para el coordinador)');
  if(!ok) return;
  try{
    const path=doc(db,'grupos',g.id);
    await updateDoc(path,{ 'viaje.inicio': deleteField(), 'viaje.estado': 'PENDIENTE' });
    await appendViajeLog(g.id, 'REABRIR_INICIO', 'SE REABRIÓ EL INICIO DEL VIAJE');
    if (g.viaje){ delete g.viaje.inicio; g.viaje.estado='PENDIENTE'; }
    await renderOneGroup(g);
  }catch(e){ console.error(e); alert('No fue posible reabrir el inicio.'); }
}
async function staffReopenCierre(g){
  if (!state.is){ alert('Solo staff puede reabrir el cierre.'); return; }
  const ok = confirm('¿Reabrir CIERRE DE VIAJE? (volverá a estado EN_CURSO)');
  if(!ok) return;
  try{
    const path = doc(db,'grupos',g.id);
    await updateDoc(path,{ 'viaje.fin': deleteField(), 'viaje.estado': 'EN_CURSO' });

    // Log correcto e inmutable + bitácora
    await appendViajeLog(g.id, 'REABRIR_CIERRE', 'SE REABRIÓ EL CIERRE DEL VIAJE');

    if (g.viaje){ delete g.viaje.fin; g.viaje.estado='EN_CURSO'; }
    await renderOneGroup(g);
  }catch(e){
    console.error(e);
    alert('No fue posible reabrir el cierre.');
  }
}

/* ====== SERVICIOS / VOUCHERS ====== */

// Destinos "compuestos" que reutilizan catálogos de otros destinos
const DESTINO_SERVICIOS_ALIASES = {
  // clave: destino normalizado (con norm)
  'sur de chile y bariloche': ['SUR DE CHILE', 'BARILOCHE'],
};

function expandDestinosServicios(destinoRaw){
  const base = (destinoRaw || '').toString().trim();
  if (!base) return [];

  const out = [base];

  // 1) alias explícitos
  const alias = DESTINO_SERVICIOS_ALIASES[norm(base)];
  if (alias && Array.isArray(alias)){
    for (const d of alias){
      if (d && !out.includes(d)) out.push(d);
    }
  } else {
    // 2) fallback genérico: "SUR DE CHILE Y BARILOCHE" → ["SUR DE CHILE","BARILOCHE"]
    const up = base.toUpperCase();
    if (/\sY\s/.test(up)){
      up.split(/\s+Y\s+/).forEach(part => {
        const clean = part.trim();
        if (clean && !out.includes(clean)) out.push(clean);
      });
    }
  }
  return out;
}

/* =========================================================
   DATOS OPERATIVOS Y ACCIONES DE CONTACTO DE SERVICIOS
   ========================================================= */

function escapeHTMLServicio(valor){
  return (valor ?? '')
    .toString()
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#039;');
}

function normalizarTelefonoAccion(valor){
  return (valor || '')
    .toString()
    .trim()
    .replace(/[^\d+]/g, '')
    .replace(/(?!^)\+/g, '');
}

function telefonoWhatsApp(valor){
  return normalizarTelefonoAccion(valor)
    .replace(/\D/g, '');
}

function normalizarAnoViajeServicio(valor){
  const numero = Number(valor);

  if (
    Number.isFinite(numero) &&
    numero >= 2000 &&
    numero <= 2100
  ) {
    return String(Math.trunc(numero));
  }

  return '';
}

function valorServicioPrimero(...valores){
  for (const valor of valores) {
    if (
      valor !== undefined &&
      valor !== null &&
      valor.toString().trim() !== ''
    ) {
      return valor.toString().trim();
    }
  }

  return '';
}

function construirMensajeWhatsAppServicio(
  grupo,
  fechaISO,
  actividad
){
  const grupoNombre = (
    typeof nombreOperativoGrupo === 'function'
      ? nombreOperativoGrupo(grupo)
      : (
          grupo?.aliasGrupo ||
          grupo?.nombreGrupo ||
          grupo?.colegio ||
          'GRUPO RAI TRAI'
        )
  ).toString().trim();

  const codigo = [
    grupo?.numeroNegocio,
    grupo?.identificador
  ].filter(Boolean).join('-');

  const actividadNombre = (
    actividad?.actividad ||
    'SERVICIO'
  ).toString().trim();

  const horario = horarioItinerario(actividad);

  const partes = [
    'Hola, soy coordinador(a) de Rai Trai.',
    `Me comunico por el servicio ${actividadNombre.toUpperCase()}.`,
    `Grupo: ${grupoNombre.toUpperCase()}${codigo ? ` (${codigo})` : ''}.`,
    fechaISO ? `Fecha: ${dmy(fechaISO)}.` : '',
    horario ? `Horario: ${horario}.` : '',
    'Quedo atento(a).'
  ].filter(Boolean);

  return partes.join('\n');
}

function construirAccionesContactoServicio({
  telefono = '',
  correo = '',
  direccion = '',
  ciudad = '',
  destino = '',
  mensajeWhatsApp = '',
  asuntoCorreo = ''
} = {}){
  const telefonoTel = normalizarTelefonoAccion(
    telefono
  );

  const telefonoWa = telefonoWhatsApp(
    telefono
  );

  const correoLimpio = (correo || '')
    .toString()
    .trim()
    .toLowerCase();

  const ubicacion = [
    direccion,
    ciudad,
    destino
  ]
    .map(valor => (valor || '').toString().trim())
    .filter(Boolean)
    .join(', ');

  const botones = [];

  if (telefonoTel) {
    botones.push(`
      <a
        class="btn sec"
        href="tel:${escapeHTMLServicio(telefonoTel)}"
        style="text-decoration:none"
      >
        📞 LLAMAR
      </a>
    `);
  }

  if (telefonoWa) {
    const urlWhatsApp =
      `https://wa.me/${encodeURIComponent(telefonoWa)}` +
      `?text=${encodeURIComponent(mensajeWhatsApp || '')}`;

    botones.push(`
      <a
        class="btn ok"
        href="${escapeHTMLServicio(urlWhatsApp)}"
        target="_blank"
        rel="noopener noreferrer"
        style="text-decoration:none"
      >
        💬 WHATSAPP
      </a>
    `);
  }

  if (correoLimpio) {
    const urlCorreo =
      `mailto:${encodeURIComponent(correoLimpio)}` +
      `?subject=${encodeURIComponent(asuntoCorreo || '')}`;

    botones.push(`
      <a
        class="btn sec"
        href="${escapeHTMLServicio(urlCorreo)}"
        style="text-decoration:none"
      >
        ✉️ CORREO
      </a>
    `);
  }

  if (ubicacion) {
    const urlMaps =
      'https://www.google.com/maps/search/?api=1&query=' +
      encodeURIComponent(ubicacion);

    botones.push(`
      <a
        class="btn sec"
        href="${escapeHTMLServicio(urlMaps)}"
        target="_blank"
        rel="noopener noreferrer"
        style="text-decoration:none"
      >
        📍 VER DIRECCIÓN
      </a>
    `);
  }

  if (!botones.length) {
    return '';
  }

  return `
    <div
      class="rowflex"
      style="
        margin-top:.65rem;
        gap:.45rem;
        flex-wrap:wrap;
      "
    >
      ${botones.join('')}
    </div>
  `;
}

// Cachea catálogos de servicios por ruta Firestore
// key: 'Servicios/BRASIL/Listado'
async function loadServiciosCatalog(pathArr){
  const key = pathArr.join('/');
  if (!state.cache.servicios) state.cache.servicios = new Map();
  if (state.cache.servicios.has(key)) return state.cache.servicios.get(key);

  let out = [];
  try{
    const colRef = collection(db, ...pathArr);
    const qs = await getDocs(colRef);
    qs.forEach(d=>{
      const x = d.data() || {};
      out.push({ id:d.id, ...x });
    });
  }catch(e){
    console.error('[loadServiciosCatalog]', e);
  }
  state.cache.servicios.set(key, out);
  return out;
}

async function findServicio(
  destinoOConfig,
  nombreLegacy = '',
  anoLegacy = '',
  servicioIdLegacy = ''
){
  /*
    Admite ambos formatos:

    NUEVO:
    findServicio({
      destino,
      nombre,
      anoViaje,
      servicioId
    })

    ANTIGUO:
    findServicio(destino, nombre)
  */

  const config =
    destinoOConfig &&
    typeof destinoOConfig === 'object' &&
    !Array.isArray(destinoOConfig)
      ? destinoOConfig
      : {
          destino: destinoOConfig,
          nombre: nombreLegacy,
          anoViaje:
            anoLegacy ||
            state?.anoViajeActivo ||
            '',
          servicioId: servicioIdLegacy
        };

  const destino = (
    config.destino ||
    config.servicioDestino ||
    ''
  ).toString().trim();

  const nombre = (
    config.nombre ||
    config.actividad ||
    ''
  ).toString().trim();

  const servicioId = (
    config.servicioId ||
    config.idServicio ||
    ''
  ).toString().trim();

  const anoViaje = normalizarAnoViajeServicio(
    config.anoViaje ||
    config.ano ||
    state?.anoViajeActivo ||
    ''
  );

  if (
    !destino ||
    (!nombre && !servicioId)
  ) {
    return null;
  }

  const destinos = expandDestinosServicios(
    destino
  );

  if (!destinos.length) {
    return null;
  }

  const nombreBuscado = norm(nombre);
  const idBuscado = norm(servicioId);

  function coincideServicio(servicio){
    if (!servicio) return false;

    const idActual = norm(
      servicio.id ||
      servicio.servicioId ||
      ''
    );

    const nombreActual = norm(
      servicio.actividad ||
      servicio.nombre ||
      servicio.servicio ||
      servicio.id ||
      ''
    );

    const aliases = Array.isArray(servicio.aliases)
      ? servicio.aliases.map(norm)
      : [];

    const prevIds = Array.isArray(servicio.prevIds)
      ? servicio.prevIds.map(norm)
      : [];

    /*
      Primero se intenta por ID, porque es más preciso.
    */
    if (idBuscado) {
      if (idActual === idBuscado) return true;
      if (prevIds.includes(idBuscado)) return true;
      if (aliases.includes(idBuscado)) return true;
    }

    /*
      Luego se intenta por nombre o nombres anteriores.
    */
    if (nombreBuscado) {
      if (nombreActual === nombreBuscado) return true;
      if (aliases.includes(nombreBuscado)) return true;
      if (prevIds.includes(nombreBuscado)) return true;
    }

    return false;
  }

  for (const destinoCandidato of destinos) {
    const destinoNormalizado = (
      destinoCandidato ||
      ''
    ).toString().trim().toUpperCase();

    /*
      Prioridad:
      1. Catálogo anual.
      2. Catálogo histórico antiguo.
      3. Ruta antigua alternativa.
    */
    const rutas = [];

    if (anoViaje) {
      rutas.push([
        'ServiciosPorAno',
        anoViaje,
        'Destinos',
        destinoNormalizado,
        'Listado'
      ]);
    }

    rutas.push(
      [
        'Servicios',
        destinoNormalizado,
        'Listado'
      ]
    );

    for (const ruta of rutas) {
      const servicios = await loadServiciosCatalog(
        ruta
      );

      if (
        !Array.isArray(servicios) ||
        !servicios.length
      ) {
        continue;
      }

      const encontrado = servicios.find(
        coincideServicio
      );

      if (encontrado) {
        return {
          ...encontrado,

          /*
            Metadata útil para diagnóstico y para saber
            desde qué catálogo fue resuelto.
          */
          _catalogoRuta: ruta.join('/'),
          _catalogoDestino: destinoNormalizado,
          _catalogoAno:
            ruta[0] === 'ServiciosPorAno'
              ? anoViaje
              : ''
        };
      }
    }
  }

  return null;
}

/* ====== HILOS GLOBALES (A/B/C) + CHEQ OUT ====== */

// A: actividad con proveedor  → DEST:{dest} | PROV:{proveedorId} | SRV:{servicioId}
// B: actividad sin proveedor  → DEST:{dest} | PROV:GENERAL      | ACT:{actKey}
// C: comidas de hotel         → HOTEL:{hotelId} | MEAL:{DESAYUNO|ALMUERZO|CENA}

function isMealAct(name=''){
  const s = String(name||'').toUpperCase();
  if (/\bDESA(Y|LL)UNO\b|^DESA/i.test(s))  return 'DESAYUNO';
  if (/\bALMUERZO\b|^ALM/i.test(s))       return 'ALMUERZO';
  if (/\bCENA\b|^CEN/i.test(s))           return 'CENA';
  return null;
}

function isCheckoutAct(name=''){
  const s = String(name||'').toUpperCase();
  // acepta variaciones: CHEQ OUT, CHECK OUT, CHECK-OUT, CHECKOUT
  return /^(?:CHECK|CHEQ)\s*OUT(?:\b|$)/.test(nombreHorarioItinerario(s));
}

function threadKeyForGeneral(destino, actName){
  const dest = (destino||'').toString().toUpperCase().trim();
  const actKey = slug(actName||'');
  return `DEST:${dest}|PROV:GENERAL|ACT:${actKey}`;
}

function threadKeyForProv(destino, proveedorId, servicioId){
  const dest = (destino||'').toString().toUpperCase().trim();
  return `DEST:${dest}|PROV:${String(proveedorId).toUpperCase()}|SRV:${String(servicioId).toUpperCase()}`;
}

function threadKeyForHotelMeal(hotelId, meal){
  return `HOTEL:${String(hotelId).toUpperCase()}|MEAL:${String(meal).toUpperCase()}`;
}

// Colección única para hilos globales
function threadColl(threadKey){
  return collection(db, 'threads', threadKey, 'msgs');
}

// Proveedor por DESTINO (coincide con tu fetchProveedorByDestino, pero local a este bloque)
async function findProveedorDocByDestino(destino, proveedorName){
  if(!destino || !proveedorName) return null;
  try{
    const qs = await getDocs(collection(db,'Proveedores', String(destino).toUpperCase(), 'Listado'));
    let hit=null;
    qs.forEach(d=>{
      const x=d.data()||{};
      const nom=(x.proveedor || x.nombre || d.id || '').toString();
      if (norm(nom)===norm(proveedorName)) hit={ id:d.id, ...x };
    });
    return hit;
  }catch(_){ return null; }
}

// Alias global idempotente (no redeclara si ya existe en otra parte del bundle)
if (typeof window !== 'undefined' && !window.fetchProveedorByDestino) {
  window.fetchProveedorByDestino = (...args) => findProveedorDocByDestino(...args);
}

/* ====== Lógica de hotel por día con CHEQ OUT ====== */

// Devuelve las actividades del día como array (tolera objeto indexado)
function getDayActsArray(grupo, fechaISO){
  let acts = (grupo?.itinerario && grupo.itinerario[fechaISO]) ? grupo.itinerario[fechaISO] : [];
  if (!Array.isArray(acts)) acts = Object.values(acts || {}).filter(x => x && typeof x === 'object');
  // Orden por hora
  return acts.slice().sort(compararHorarioItinerario);
}

// Encuentra el hotel "vigente" para ese día (checkIn <= día < checkOut)
// y, si hay cambio de hotel el MISMO día, detecta el "siguiente del mismo día".
function hotelContextForDay(hoteles, fechaISO){
  const f = String(fechaISO || '');
  const lista = (hoteles || []).filter(h => toISO(h.checkIn) && toISO(h.checkOut));
  const saliente = lista.find(h => toISO(h.checkIn) < f && toISO(h.checkOut) === f) || null;
  const vigente = lista.find(h => toISO(h.checkIn) <= f && f < toISO(h.checkOut)) || null;
  const entrante = lista.find(h => toISO(h.checkIn) === f && f < toISO(h.checkOut)) || null;
  return { current: saliente || vigente, nextSameDay: saliente ? entrante : null, saliente };
}

function isAfterCheckout(act, dayActs){
  const co = dayActs.find(a => isCheckoutAct(a?.actividad) &&
    (horaValidaItinerario(a?.horaInicio) || horaValidaItinerario(a?.hora)));
  if (!co) return false;
  const actT = ordenHorarioItinerario(act);
  const coT = ordenHorarioItinerario(co);
  return actT < 1e9 && coT < 1e9 && actT >= coT;
}

function pickHotelForMeal(grupo, fechaISO, act, hoteles){
  const { current, nextSameDay, saliente } = hotelContextForDay(hoteles, fechaISO);
  const meal = isMealAct(act?.actividad || '');
  if (!meal) return null;
  // El desayuno de salida corresponde al hotel de la noche anterior.
  if (meal === 'DESAYUNO') return current || nextSameDay || null;
  if (saliente && isAfterCheckout(act, getDayActsArray(grupo, fechaISO))) {
    return nextSameDay || null;
  }
  return current || nextSameDay || null;
}

/* ====== Resolver ThreadKey global (A/B/C) ====== */
async function resolveThreadKey(
  grupo,
  fechaISO,
  act,
  servicioHint = null
){
  const actName = (
    act?.actividad ||
    ''
  ).toString();

  const destino = (
    act?.servicioDestino ||
    grupo?.destino ||
    ''
  ).toString().toUpperCase().trim();

  const meal = isMealAct(actName);

  /*
    C: comida de hotel.
  */
  if (meal) {
    const hoteles =
      await loadHotelesInfo(grupo) ||
      [];

    const hotel = pickHotelForMeal(
      grupo,
      fechaISO,
      act,
      hoteles
    );

    const hotelId =
      hotel?.hotel?.id ||
      hotel?.hotelId ||
      hotel?.id ||
      '';

    if (hotelId) {
      return {
        key: threadKeyForHotelMeal(
          hotelId,
          meal
        ),
        scope: 'C'
      };
    }
  }

  /*
    A: servicio asociado a proveedor.
  */
  let servicio = servicioHint;

  if (!servicio) {
    try {
      servicio = await findServicio({
        destino,
        anoViaje:
          grupo?.anoViaje ||
          state?.anoViajeActivo ||
          '',
        servicioId:
          act?.servicioId ||
          '',
        nombre: actName
      });
    } catch (_) {
      servicio = null;
    }
  }

  const servicioId =
    servicio?.id ||
    act?.servicioId ||
    null;

  const proveedorName = valorServicioPrimero(
    servicio?.proveedor,
    act?.proveedor
  );

  let proveedorId = null;

  if (proveedorName) {
    try {
      const proveedorDoc =
        await findProveedorDocByDestino(
          destino,
          proveedorName
        );

      if (proveedorDoc?.id) {
        proveedorId = proveedorDoc.id;
      }
    } catch (_) {}
  }

  if (
    servicioId &&
    proveedorId
  ) {
    return {
      key: threadKeyForProv(
        destino,
        proveedorId,
        servicioId
      ),
      scope: 'A'
    };
  }

  /*
    B: actividad general.
  */
  return {
    key: threadKeyForGeneral(
      destino,
      actName
    ),
    scope: 'B'
  };
}

function renderVoucherHTMLSync(g, fechaISO, act, proveedorDoc=null, compact=false){
  const paxPlan=calcPlan(act,g); const asis=getSavedAsistencia(g,fechaISO,act.actividad); const paxAsist=asis?.paxFinal??'';
  const code=(g.numeroNegocio||'')+(g.identificador?('-'+g.identificador):'');
  const provTexto = proveedorDoc
    ? `${(proveedorDoc.nombre||'').toString().toUpperCase()}${proveedorDoc.rut?(' · '+String(proveedorDoc.rut).toUpperCase()):''}${proveedorDoc.direccion?(' · '+String(proveedorDoc.direccion).toUpperCase()):''}`
    : (String(act.proveedor||'').toUpperCase());
  return `
    <div class="card">
      <h3>${(act.actividad||'SERVICIO').toString().toUpperCase()}</h3>
      <div class="meta">PROVEEDOR: ${provTexto||'—'}</div>
      <div class="meta">GRUPO: ${(nombreOperativoGrupo(g)).toString().toUpperCase()} (${code})</div>
      <div class="meta">FECHA: ${dmy(fechaISO)}</div>
      <div class="meta">PAX PLAN: ${paxPlan} · PAX ASISTENTES: ${paxAsist}</div>
      ${compact?'':'<hr><div class="meta">FIRMA COORDINADOR: ________________________________</div>'}
    </div>`;
}

async function openVoucherModal(g, fechaISO, act, servicio, tipo){
  if (tipo === 'CORREO') {
    const clave = slug(act.actividad);
    let datos;
    try {
      datos = (await getDocFromServer(doc(db, 'grupos', g.id))).data();
    } catch (error) {
      alert('No se pudo consultar el estado actual del voucher.');
      return;
    }
    if (datos) g.asistencias = datos.asistencias || {};
    const correo = datos?.vouchersGestionGeneral?.[fechaISO]?.[clave] ||
      datos?.serviciosEstado?.[fechaISO]?.[clave]?.correo;
    if (correo?.gestionadoPorGeneral || (correo?.estado === 'ENVIADA' && correo.canal === 'MANUAL')) {
      document.getElementById('modalTitle').textContent = 'Voucher enviado por Coordinación General';
      const body = document.getElementById('modalBody');
      const fechaEnvio = correo.enviadaAt?.toDate?.();
      body.textContent = [
        correo.canal === 'MANUAL' ? 'Envío registrado manualmente' : 'Envío aceptado por SendGrid',
        correo.anticipado ? 'Voucher anticipado' : '',
        correo.destinatario, correo.usuarioEmail, fechaEnvio && fmtChile(fechaEnvio)
      ].filter(Boolean).join(' · ');
      const modal = document.getElementById('modalBack');
      document.getElementById('modalClose').onclick = () => { modal.style.display = 'none'; };
      modal.style.display = 'flex';
      return;
    }
  }
  if (tipo === 'CORREO' && getSavedAsistencia(g, fechaISO, act.actividad)?.paxFinal == null) {
    alert('Primero guarda la asistencia de la actividad.');
    return;
  }
  const back=document.getElementById('modalBack');
  const title=document.getElementById('modalTitle');
  const body=document.getElementById('modalBody');
  title.textContent=`VOUCHER — ${(act.actividad||'').toString().toUpperCase()} — ${dmy(fechaISO)}`;

   let proveedorDoc = null;
   try {
     if ((servicio?.proveedor || act.proveedor) && (tipo !== 'CORREO' || !servicio?.correoProveedor)) {
       proveedorDoc = await findProveedorDocByDestino(
         (g.destino || '').toString().toUpperCase(),
         servicio?.proveedor || act.proveedor
       );
     }
   } catch(_) {}

  const voucherHTML=renderVoucherHTMLSync(g,fechaISO,act,proveedorDoc,false);

  if (tipo==='FISICO'){
    body.innerHTML= `${voucherHTML}
      <div class="rowflex" style="margin-top:.6rem">
        <button id="vchPrint" class="btn sec">IMPRIMIR</button>
        <button id="vchOk" class="btn ok">FINALIZAR</button>
        <button id="vchPend" class="btn warn">PENDIENTE</button>
      </div>`;
    document.getElementById('vchPrint').onclick=()=>{ const w=window.open('','_blank'); w.document.write(`<!doctype html><html><body>${voucherHTML}</body></html>`); w.document.close(); w.print(); };
    document.getElementById('vchOk').onclick   =()=> setEstadoServicio(g,fechaISO,act,'FINALIZADA', true);
    document.getElementById('vchPend').onclick =()=> setEstadoServicio(g,fechaISO,act,'PENDIENTE',  true);

  } else if (tipo === 'CORREO') {
    const asis = getSavedAsistencia(g, fechaISO, act.actividad);

    const provEmail = String(servicio?.correoProveedor || proveedorDoc?.correo || proveedorDoc?.email || '').trim();
    const code = (g.numeroNegocio || '') + (g.identificador ? '-' + g.identificador : '');
    const actividadTX = String(act.actividad || '').toUpperCase();
    const grupoTX = nombreOperativoGrupo(g);
    const fechaTX = dmy(fechaISO);
    const paxTX = asis.paxFinal;
    const referencia = code ? `${grupoTX} (${code})` : grupoTX;
    const subject = `RAITRAI - Confirmación de asistencia — ${actividadTX} — ${fechaTX} — ${referencia}`;
    const defaultBody = `Hola,

Confirmamos ${paxTX} asistentes para ${actividadTX} el ${fechaTX}.
Grupo: ${referencia}.

Saludos,
${g.coordinadorNombre || 'Equipo Rai Trai'}`;
    const actKey = slug(act.actividad || 'actividad');
    let correoGuardado = g.serviciosEstado?.[fechaISO]?.[actKey]?.correo;
    let envioConfirmado = correoGuardado?.estado === 'ENVIADA' && !correoGuardado.anticipado;
    const estudiantesGuardados = correoGuardado?.estudiantes ?? (Number(paxTX) === 0 ? 0 : '');
    const adultosGuardados = correoGuardado?.adultos ?? (Number(paxTX) === 0 ? 0 : '');

    body.innerHTML = `
      <form class="rtVoucherCorreo">
        <label>Para <input name="destinatario" type="email" required maxlength="254" value="${escapeHTMLServicio(provEmail)}"></label>
        <details>
          <summary>Revisar o editar el mensaje</summary>
          <p>CC del envío real: operaciones@raitrai.cl</p>
          <label>Asunto <input name="asunto" required maxlength="250" value="${escapeHTMLServicio(subject)}"></label>
          <label>Mensaje <textarea name="mensaje" required maxlength="10000" rows="7">${escapeHTMLServicio(defaultBody)}</textarea></label>
        </details>
        <fieldset>
          <legend>Asistencia real · Total guardado: ${escapeHTMLServicio(String(paxTX))}</legend>
          <label>Estudiantes <input name="estudiantes" type="number" inputmode="numeric" min="0" step="1" required value="${escapeHTMLServicio(String(estudiantesGuardados))}"></label>
          <label>Adultos <input name="adultos" type="number" inputmode="numeric" min="0" step="1" required value="${escapeHTMLServicio(String(adultosGuardados))}"></label>
        </fieldset>
        <label>Observaciones del voucher (opcional)
          <textarea name="observaciones" rows="3" maxlength="600">${escapeHTMLServicio(correoGuardado?.observaciones || '')}</textarea>
        </label>
        <div class="rowflex">
          <button type="submit" name="enviar" class="btn sec"${envioConfirmado ? ' disabled' : ''}>Enviar voucher</button>
          <button type="button" name="finalizar" class="btn ok"${envioConfirmado ? '' : ' disabled'}>Finalizar actividad</button>
        </div>
        <label>Correo para la prueba <input name="correoPrueba" type="email" maxlength="254" autocomplete="email"></label>
        <button type="button" name="testMail" class="btn sec">TestMail</button>
        <p role="status" aria-live="polite"></p>
      </form>`;

    const form = body.querySelector('.rtVoucherCorreo');
    const { destinatario, asunto, mensaje, enviar, finalizar, correoPrueba, testMail, estudiantes, adultos, observaciones } = form.elements;
    const estado = form.querySelector('[role="status"]');
    if (envioConfirmado) estado.textContent = 'El voucher ya se envió. Puedes finalizar la actividad.';

    async function enviarVoucher(prueba) {
      if (testMail.disabled || (!prueba && envioConfirmado)) return;
      const correo = prueba ? correoPrueba : destinatario;
      if (!correo.value.trim()) {
        estado.textContent = prueba ? 'Ingresa un correo para la prueba.' : 'Ingresa el correo del proveedor.';
        correo.focus();
        return;
      }
      if (!correo.reportValidity() || !asunto.reportValidity() || !mensaje.reportValidity()) return;
      if (!estudiantes.reportValidity() || !adultos.reportValidity()) return;
      if (estudiantes.valueAsNumber + adultos.valueAsNumber !== Number(paxTX)) {
        estado.textContent = 'Estudiantes y adultos deben sumar la asistencia guardada (' + paxTX + ').';
        estudiantes.focus();
        return;
      }
      if (!prueba && !confirm('¿Enviar el voucher a ' + correo.value.trim() + '?')) return;

      enviar.disabled = testMail.disabled = finalizar.disabled = true;
      estado.textContent = prueba ? 'Enviando correo de prueba…' : 'Enviando voucher…';
      try {
        const resultado = await llamarApiPerfil(prueba ? 'voucherTestMail' : 'voucherEnviar', {
          grupoId: g.id,
          fecha: fechaISO,
          actividad: act.actividad,
          destinatario: correo.value.trim(),
          asunto: asunto.value.trim(),
          mensaje: mensaje.value.trim(),
          estudiantes: estudiantes.valueAsNumber,
          adultos: adultos.valueAsNumber,
          observaciones: observaciones.value.trim()
        });
        if (!prueba) {
          envioConfirmado = true;
          correoGuardado = { estado: 'ENVIADA', enviadaAt: serverTimestamp() };
          const detalle = await getDocFromServer(doc(db, 'grupos', g.id)).catch(() => null);
          correoGuardado = detalle?.data()?.serviciosEstado?.[fechaISO]?.[actKey]?.correo || correoGuardado;
          (g.serviciosEstado ||= {});
          (g.serviciosEstado[fechaISO] ||= {});
          (g.serviciosEstado[fechaISO][actKey] ||= {}).correo = correoGuardado;
        }
        estado.textContent = resultado.mensaje;
      } catch (error) {
        estado.textContent = error.message || 'No se pudo confirmar el envío.';
      } finally {
        enviar.disabled = envioConfirmado;
        testMail.disabled = false;
        finalizar.disabled = !envioConfirmado;
      }
    }

    form.onsubmit = evento => {
      evento.preventDefault();
      void enviarVoucher(false);
    };
    testMail.onclick = () => void enviarVoucher(true);

    finalizar.onclick = async () => {
      finalizar.disabled = true;
      const correo = correoGuardado;
      const yaFinalizada = g.serviciosEstado?.[fechaISO]?.[actKey]?.estado === 'FINALIZADA';
      const guardado = await setEstadoServicio(g, fechaISO, act, 'FINALIZADA', true, correo);
      if (!guardado) {
        finalizar.disabled = false;
        return;
      }
      if (!correo || yaFinalizada) return;
      try {
        await appendViajeLog(
          g.id,
          'DECLARACION_CORREO',
          `DECLARACIÓN ENVIADA — ${actividadTX} — ${fechaTX} — PAX:${paxTX}`,
          { actividad: actividadTX, fecha: fechaTX, pax: paxTX }
        );
        await addDoc(collection(db,'alertas'),{
          audience:'',
          mensaje: `DECLARACIÓN ENVIADA — ${actividadTX} — ${fechaTX} — PAX:${paxTX}`,
          createdAt: serverTimestamp(),
          createdBy:{ uid:state.user.uid, email:(state.user.email||'').toLowerCase() },
          readBy:{},
          groupInfo:{
            grupoId:g.id,
            nombre:(nombreOperativoGrupo(g)),
            code: (g.numeroNegocio||'')+(g.identificador?('-'+g.identificador):''),
            destino:(g.destino||null),
            programa:(g.programa||null),
            fechaActividad:fechaISO,
            actividad: actividadTX
          }
        });
        await window.renderGlobalAlertsV2();
      } catch (error) {
        console.warn('No se pudo registrar la alerta de confirmación por correo.', error);
      }
    };

  } else {
    // ELECTRÓNICO (clave / NFC)
    const clave=(servicio?.clave||'').toString();
    body.innerHTML= `${voucherHTML}
      <div class="rowflex" style="margin-top:.6rem">
        <div style="display:flex;gap:.4rem;align-items:center;width:100%">
          <input id="vchClave" type="password" placeholder="CLAVE (O ACERQUE TARJETA NFC)" style="flex:1"/>
          <button id="vchEye" class="btn sec" title="MOSTRAR/OCULTAR">👁</button>
        </div>
        <button id="vchFirmar" class="btn ok">FIRMAR</button>
        <button id="vchPend" class="btn warn">PENDIENTE</button>
      </div>
      <div class="meta">TIP: SI TU MÓVIL SOPORTA NFC, PUEDES ACERCAR LA TARJETA PARA LEER LA CLAVE AUTOMÁTICAMENTE.</div>`;
    document.getElementById('vchEye').onclick=()=>{ const inp=document.getElementById('vchClave'); inp.type = (inp.type==='password'?'text':'password'); };
    document.getElementById('vchFirmar').onclick=async ()=>{
      const val=(document.getElementById('vchClave').value||'').trim();
      if(!val){ alert('INGRESA LA CLAVE.'); return; }
      if(norm(val)!==norm(clave||'')){ alert('CLAVE INCORRECTA.'); return; }
      await setEstadoServicio(g,fechaISO,act,'FINALIZADA', true);
    };
    document.getElementById('vchPend').onclick =()=> setEstadoServicio(g,fechaISO,act,'PENDIENTE',  true);

    if('NDEFReader' in window){
      try{ const reader=new window.NDEFReader(); await reader.scan();
        reader.onreading=(ev)=>{ const rec=ev.message.records[0]; let text=''; try{ text=(new TextDecoder().decode(rec.data)||'').trim(); }catch(_){}
          if(text){ const inp=document.getElementById('vchClave'); inp.value=text; }
        };
      }catch(_){}
    }
  }

  document.getElementById('modalClose').onclick=()=>{ document.getElementById('modalBack').style.display='none'; };
  back.style.display='flex';
}

async function openCorreoConfirmModal(grupo, fechaISO, act, proveedorEmail) {
  // exige asistencia guardada
  const asis = getSavedAsistencia(grupo, fechaISO, act.actividad);
  if (asis?.paxFinal == null) { alert('Primero guarda la ASISTENCIA (PAX).'); return; }

  const back  = document.getElementById('modalBack');
  const title = document.getElementById('modalTitle');
  const body  = document.getElementById('modalBody');

  const code = (grupo.numeroNegocio||'') + (grupo.identificador?('-'+grupo.identificador):'');
  const asunto =
    `CONFIRMACIÓN DE ASISTENCIA — ${(act.actividad||'').toString().toUpperCase()} — ${dmy(fechaISO)} — ${(nombreOperativoGrupo(grupo)).toString().toUpperCase()} (${code})`;

  title.textContent = 'ENVIAR CONFIRMACIÓN POR CORREO';

  body.innerHTML = `
    <div class="meta"><strong>PARA:</strong> ${(proveedorEmail||'—').toUpperCase()}</div>
    <div class="meta"><strong>CC:</strong> OPERACIONES@RAITRAI.CL</div>
    <div class="meta"><strong>ASUNTO:</strong> ${asunto}</div>
    <div class="meta">NOTA ADICIONAL (opcional):</div>
    <textarea id="rt-nota-extra" placeholder="Escribe una nota corta…"></textarea>
    <div class="rowflex" style="margin-top:.6rem">
      <button id="rtSendMail" class="btn ok">ENVIAR</button>
    </div>
  `;

   // === MAIL PATCH START (reemplazo del onclick) ===
   document.getElementById('rtSendMail').onclick = async () => {
     console.group('[MAIL] Enviar');
     const btn = document.getElementById('rtSendMail');
     if (btn.dataset.busy === '1') return;      // anti doble-click
     btn.dataset.busy = '1';
     btn.disabled = true;
   
     try {
       const to = (proveedorEmail || '').trim().toLowerCase();
       console.log('[MAIL] to:', to);
       if (!to) { alert('No hay correo del proveedor. Completa su ficha.'); return; }
   
       const coordNom = (grupo.coordinadorNombre || '').toString().toUpperCase();
       const nota = (document.getElementById('rt-nota-extra').value || '').trim();
   
       const asunto =
         `CONFIRMACIÓN DE ASISTENCIA — ${(act.actividad||'').toString().toUpperCase()} — ${dmy(fechaISO)} — ${(nombreOperativoGrupo(grupo)).toString().toUpperCase()} (${(grupo.numeroNegocio||'') + (grupo.identificador?('-'+grupo.identificador):'')})`;
   
       const htmlBody =
         `<p>Estimados ${(act.proveedor||'PROVEEDOR').toString().toUpperCase()}:</p>
          <p>Confirmamos la asistencia para el servicio indicado:</p>
          <ul>
            <li><b>Actividad:</b> ${(act.actividad||'').toString().toUpperCase()}</li>
            <li><b>Fecha:</b> ${dmy(fechaISO)}</li>
            <li><b>Grupo:</b> ${(nombreOperativoGrupo(grupo)).toString().toUpperCase()} (${(grupo.numeroNegocio||'') + (grupo.identificador?('-'+grupo.identificador):'')})</li>
            <li><b>Destino / Programa:</b> ${(grupo.destino||'—').toString().toUpperCase()} / ${(grupo.programa||'—').toString().toUpperCase()}</li>
            <li><b>Pax asistentes:</b> ${getSavedAsistencia(grupo, fechaISO, act.actividad)?.paxFinal ?? '—'}</li>
            <li><b>Coordinador(a):</b> ${coordNom || '—'}</li>
          </ul>
          <p><b>Observaciones:</b><br>${nota ? nota.replace(/\n/g,'<br>') : '—'}</p>
          <p>— Enviado por Administración RT.</p>`;
   
       const oldTxt = btn.textContent;
       btn.textContent = 'ENVIANDO…';
   
       // — Intento vía GAS (servidor)
       console.time('[MAIL] fetch');
       const out = await sendMailViaGAS({
         key: GAS_KEY,
         to,
         cc: 'operaciones@raitrai.cl',
         subject: asunto,
         htmlBody,
         replyTo: 'operaciones@raitrai.cl'
       }, { retries: 0 });
       console.timeEnd('[MAIL] fetch');
       console.log('[MAIL] OK:', out);
   
       showFlash('CORREO ENVIADO');
       document.getElementById('modalBack').style.display = 'none';
     } catch (e) {
       console.error('[MAIL] ERROR', e);
   
       // — Fallback: abre cliente de correo del usuario SIEMPRE con asunto/cuerpo correctos
       const nota = (document.getElementById('rt-nota-extra').value || '').trim();
       const fallbackSubject =
         `CONFIRMACIÓN DE ASISTENCIA — ${(act.actividad||'').toString().toUpperCase()} — ${dmy(fechaISO)} — ${(nombreOperativoGrupo(grupo)).toString().toUpperCase()} (${(grupo.numeroNegocio||'') + (grupo.identificador?('-'+grupo.identificador):'')})`;
   
       const fallbackBody =
   `ESTIMADOS ${(act.proveedor||'PROVEEDOR').toString().toUpperCase()}:
   
   CONFIRMAMOS LA ASISTENCIA PARA EL SERVICIO INDICADO:
   
   • ACTIVIDAD: ${(act.actividad||'').toString().toUpperCase()}
   • FECHA: ${dmy(fechaISO)}
   • GRUPO: ${(nombreOperativoGrupo(grupo)).toString().toUpperCase()} (${(grupo.numeroNegocio||'') + (grupo.identificador?('-'+grupo.identificador):'')})
   • DESTINO / PROGRAMA: ${(grupo.destino||'—').toString().toUpperCase()} / ${(grupo.programa||'—').toString().toUpperCase()}
   • PAX ASISTENTES: ${getSavedAsistencia(grupo, fechaISO, act.actividad)?.paxFinal ?? '—'}
   • COORDINADOR(A): ${(grupo.coordinadorNombre || '—').toString().toUpperCase()}
   
   OBSERVACIONES:
   ${nota || '—'}
   
   — ENVIADO POR ADMINISTRACIÓN RT.`;
   
       const mailto = buildMailto({
         to: (proveedorEmail || '').trim(),
         cc: 'operaciones@raitrai.cl',
         subject: fallbackSubject,
         htmlBody: fallbackBody
       });
   
       // evitar que SPA intercepte: usamos un <a> temporal
       const a = document.createElement('a');
       a.href = mailto;
       a.style.display = 'none';
       document.body.appendChild(a);
       a.click();
       a.remove();
   
       showFlash('ABRÍ TU CORREO PARA ENVIARLO');
     } finally {
       btn.textContent = 'ENVIAR';
       btn.disabled = false;
       btn.dataset.busy = '0';
       console.groupEnd();
     }
   };
   // === MAIL PATCH END ===

}

/* === IMPRESIÓN — helpers de formato === */
function formatDateReadable(isoStr){
  if(!isoStr) return '—';
  const [yyyy, mm, dd] = isoStr.split('-').map(Number);
  const d = new Date(yyyy, (mm||1)-1, dd||1);
  const wd = d.toLocaleDateString('es-CL', { weekday: 'long' });
  const name = wd.charAt(0).toUpperCase() + wd.slice(1);
  const ddp = String(dd||'').padStart(2,'0');
  const mmp = String(mm||'').padStart(2,'0');
  return `${name} ${ddp}/${mmp}`;
}

/* Construye el texto “simple y elegante” del despacho */
/* === DESPACHO (texto estilo Word) — con HOTELES, VUELOS, CONTACTOS, FINANZAS === */
function buildPrintTextDespacho(grupo, opts){
  // opts trae: { itinLines, hoteles, vuelos, contactos, finanzas }
  const { itinLines=[], hoteles=[], vuelos=[], contactos=[], finanzas=null } = (opts||{});

  const up = s => (s||'').toString().toUpperCase();
  const code = (grupo.numeroNegocio||'') + (grupo.identificador?('-'+grupo.identificador):'');
  const paxPlan = paxOf(grupo);
  const paxReal = paxRealOf(grupo);
  const { A: A_real, E: E_real } = paxBreakdown(grupo);

  // ===== Encabezado =====
   // ===== Encabezado (HTML) =====
   let out = '';
   out += '<div class="h1">DESPACHO DE VIAJE</div>\n';
   out += `<div><span class="b">GRUPO:</span> ${up(nombreOperativoGrupo(grupo))}  ·  <span class="b">CÓDIGO:</span> ${code}</div>\n`;
   out += `<div><span class="b">DESTINO:</span> ${up(grupo.destino||'—')}  ·  <span class="b">PROGRAMA:</span> ${up(grupo.programa||'—')}</div>\n`;
   out += `<div><span class="b">FECHAS:</span> ${dmy(grupo.fechaInicio||'')} — ${dmy(grupo.fechaFin||'')}  ·  <span class="b">PAX:</span> ${paxPlan}${paxReal?`  <span class="muted">(REAL ${paxReal} · A:${A_real} · E:${E_real})</span>`:''}</div>\n`;
   out += '<div>────────────────────────────────────────────────────────</div>\n\n';


  // ===== Hoteles =====
  out += `HOTELES (${hoteles.length||0}):\n\n`;
  if (!hoteles.length){
    out += '— SIN ASIGNACIÓN DE HOTELES —\n\n\n';
  } else {
    hoteles.forEach((h,i)=>{
      const nombre    = up(h.hotelNombre || h.hotel?.nombre || '');
      const ci        = dmy(toISO(h.checkIn));
      const co        = dmy(toISO(h.checkOut));
      const noches    = (h.noches!=='' && h.noches!=null)? String(h.noches): '';
      const estado    = up(h.status||'');
      const est       = h.estudiantes || {F:0,M:0,O:0};
      const estTot    = Number(h.estudiantesTotal ?? (est.F+est.M+est.O));
      const adu       = h.adultos || {F:0,M:0,O:0};
      const aduTot    = Number(h.adultosTotal ?? (adu.F+adu.M+adu.O));
      const hhab      = h.habitaciones || {};
      const habLine   = (hhab.singles!=null||hhab.dobles!=null||hhab.triples!=null||hhab.cuadruples!=null)
        ? `HABITACIONES: ${[
            (hhab.singles!=null?`SINGLES: ${hhab.singles}`:''),
            (hhab.dobles!=null?`DOBLES: ${hhab.dobles}`:''),
            (hhab.triples!=null?`TRIPLES: ${hhab.triples}`:''),
            (hhab.cuadruples!=null?`CUÁDRUPLES: ${hhab.cuadruples}`:'')
          ].filter(Boolean).join(' · ')}`
        : '';
      const dir       = up(h.hotel?.direccion || h.direccion || '');
      const tel       = up(h.hotel?.contactoTelefono || h.contactoTelefono || '');

      out += `NOMBRE: ${nombre}  CHECK-IN/OUT: ${ci} — ${co}${noches?`  NOCHES: ${noches}`:''}\n`;
      if (estado) out += `ESTADO: ${estado}  `;
      out += `ESTUDIANTES: F: ${est.F||0} · M: ${est.M||0} · O: ${est.O||0} (TOTAL ${estTot||0}) · ` +
             `ADULTOS: F: ${adu.F||0} · M: ${adu.M||0} · O: ${adu.O||0} (TOTAL ${aduTot||0})\n`;
      if (habLine) out += `${habLine}\n`;
      if (dir)     out += `DIRECCIÓN: ${dir}\n`;
      if (tel)     out += `TELÉFONO: ${tel}\n`;
      out += '\n';
    });
    out += '\n';
  }

  // ===== Transportes / Vuelos =====
  out += 'TRANSPORTE / VUELOS:\n\n';
  if (!vuelos.length){
    out += '— SIN VUELOS/TRANSPORTE —\n\n\n';
  } else {
    vuelos.forEach(v=>{
      const numero  = up(v.numero || v.tramos?.[0]?.numero || '');
      const empresa = up(v.proveedor || v.tramos?.[0]?.aerolinea || '');
      const ruta    = [up(v.origen || v.tramos?.[0]?.origen || ''), up(v.destino || v.tramos?.slice(-1)?.[0]?.destino || '')]
                       .filter(Boolean).join(' — ');
      const ida     = dmy(toISO(v.fechaIda)    || toISO(v.tramos?.[0]?.fechaIda) || '');
      const vta     = dmy(toISO(v.fechaVuelta) || toISO(v.tramos?.slice(-1)?.[0]?.fechaVuelta) || '');

      out += `N° / SERVICIO: ${numero || '—'}  EMPRESA: ${empresa || '—'}  RUTA: ${ruta || '—'}\n`;
      out += `IDA: ${ida||'—'}  VUELTA: ${vta||'—'}\n`;

      // tipo
      const isAereo   = (v.tipoTransporte || 'aereo') === 'aereo';
      const isMulti   = isAereo && v.tipoVuelo === 'regular' && Array.isArray(v.tramos) && v.tramos.length>0;
      if (isMulti){
        out += 'TIPO: REGULAR · MULTITRAMO\n';
        (v.tramos||[]).forEach((t,i)=>{
          const idaL = [ dmy(toISO(t.fechaIda)||''), t.presentacionIdaHora?`PRESENTACIÓN ${t.presentacionIdaHora}`:'', t.vueloIdaHora?`VUELO ${t.vueloIdaHora}`:'' ].filter(Boolean).join(' · ');
          const vtaL = toISO(t.fechaVuelta)
                        ? [ dmy(toISO(t.fechaVuelta)||''), t.presentacionVueltaHora?`PRESENTACIÓN ${t.presentacionVueltaHora}`:'', t.vueloVueltaHora?`VUELO ${t.vueloVueltaHora}`:'' ].filter(Boolean).join(' · ')
                        : '';
          out += `TRAMO ${i+1}: ${up(t.aerolinea||'')} ${up(t.numero||'')} — ${up(t.origen||'')} → ${up(t.destino||'')}\n`;
          out += `IDA: ${idaL}\n`;
          if (vtaL) out += `REGRESO: ${vtaL}\n`;
        });
      } else if (isAereo){
        const l1 = [ v.presentacionIdaHora?`PRESENTACIÓN ${v.presentacionIdaHora}`:'', v.vueloIdaHora?`VUELO ${v.vueloIdaHora}`:'' ].filter(Boolean).join(' · ');
        const l2 = [ v.presentacionVueltaHora?`PRESENTACIÓN ${v.presentacionVueltaHora}`:'', v.vueloVueltaHora?`VUELO ${v.vueloVueltaHora}`:'' ].filter(Boolean).join(' · ');
        out += `TIPO: AÉREO${v.tipoVuelo?` · ${up(v.tipoVuelo)}`:''}\n`;
        if (l1) out += `IDA: ${l1}\n`;
        if (l2) out += `REGRESO: ${l2}\n`;
      } else {
        out += 'TIPO: TERRESTRE (BUS)\n';
        if (v.idaHora || v.vueltaHora){
          if (v.idaHora)    out += `SALIDA BUS (IDA): ${v.idaHora}\n`;
          if (v.vueltaHora) out += `REGRESO BUS: ${v.vueltaHora}\n`;
        }
      }
      out += '\n';
    });
    out += '\n';
  }

  // ===== Itinerario (por días) =====
  out += 'ITINERARIO:  (ORDEN Y HORARIOS DE ACTIVIDADES PUEDEN SER MODIFICADOS)\n\n';
  // agrupar por fecha
  const byDate = new Map();
  (itinLines||[]).forEach(x => { if (!byDate.has(x.fechaISO)) byDate.set(x.fechaISO, []); byDate.get(x.fechaISO).push(x); });
  const fechas = Array.from(byDate.keys()).sort();
  fechas.forEach((f, idx)=>{
    out += `<div class="h2">DÍA ${idx+1} – ${formatDateReadable(f)}</div>\n`;
    const items = (byDate.get(f)||[]).slice().sort((a,b)=>(a.orden ?? 1e9)-(b.orden ?? 1e9));
    items.forEach(a=>{
      out += `${a.hora || 'Hora por confirmar'} · ${a.actividad}\n`;
    });
    out += '\n';
  });
  out += '\n';

  // ===== Contactos importantes =====
  out += 'CONTACTOS IMPORTANTES:\n\n';
  if (!contactos.length){
    out += '— SIN CONTACTOS —\n\n';
  } else {
    contactos.forEach(c=>{
      // formato: NOMBRE SERVICIO/PROVEEDOR · CONTACTO · TELEFONO · CORREO
      const line = [ up(c.etiqueta||c.nombre||''), up(c.persona||''), up(c.telefono||''), up(c.email||'') ]
                    .filter(Boolean).join(' · ');
      out += `${line}\n`;
    });
    out += '\n';
  }

  // ===== Finanzas (abonos) =====
  out += 'FINANZAS:\n\n';
  if (!finanzas || !Array.isArray(finanzas.rows)){
    out += '— SIN ABONOS REGISTRADOS —\n';
  } else {
    out += `ABONOS CLP ${ (finanzas.totales?.CLP||0).toLocaleString('es-CL') } · USD ${ (finanzas.totales?.USD||0) } · BRL ${ (finanzas.totales?.BRL||0) } · ARS ${ (finanzas.totales?.ARS||0) } · TOTAL CLP: ${ (finanzas.totalCLP||0).toLocaleString('es-CL') }\n\n`;
    finanzas.rows.forEach(r=>{
      out += `${up(r.asunto||'')} \n`;
      out += `FECHA: ${r.fecha||'—'}\n`;
      out += `MONEDA/VALOR: ${r.moneda||''} ${r.valor!=null?Number(r.valor).toLocaleString('es-CL'):''}\n`;
      if (r.medio) out += `MEDIO: ${up(r.medio)}\n`;
      if (r.detalle) out += `${up(r.detalle)}\n`;
      out += '\n';
    });
  }

  return out.trimEnd();
}

/* ====== IMPRESIÓN DE DESPACHO (PDF por print) ====== */

// Reúne una línea por actividad del itinerario con contacto de proveedor
async function collectItinLines(grupo){
  const out = [];
  const fechas = rangoFechas(grupo.fechaInicio, grupo.fechaFin);
  for (const f of fechas){
    // tolerar objeto indexado
    let acts = (grupo.itinerario && grupo.itinerario[f]) ? grupo.itinerario[f] : [];
    if (!Array.isArray(acts)) acts = Object.values(acts||{}).filter(x => x && typeof x === 'object');

    // Todas las actividades, ordenadas por día operativo.
    acts = acts.slice().sort(compararHorarioItinerario);

    for (const a of acts){
      try{
        const actName = (a?.actividad || '').toString();
        const servicio = await findServicio({ destino: a.servicioDestino || grupo.destino, anoViaje: grupo.anoViaje || state.anoViajeActivo, servicioId: a.servicioId || '', nombre: actName }).catch(()=>null);
        const provNom  = (servicio?.proveedor || a?.proveedor || '').toString();
        let provDoc    = null;
        if (provNom) provDoc = await fetchProveedorByDestino((grupo.destino||'').toString().toUpperCase(), provNom).catch(()=>null);

        const telefono = (provDoc?.telefono || '').toString().toUpperCase();
        const correo   = (provDoc?.correo   || '').toString().toUpperCase();
        const contacto = (provDoc?.contacto || '').toString().toUpperCase();
        const provTxt  = (provDoc?.proveedor || provNom || '—').toString().toUpperCase();
        const estado   = (grupo?.serviciosEstado?.[f]?.[slug(actName)]?.estado || '').toString().toUpperCase();

        out.push({
          fechaISO: f,
          hora: horarioItinerario(a),
          orden: ordenHorarioItinerario(a),
          actividad: actName.toUpperCase(),
          proveedor: provTxt,
          contacto: [contacto, telefono, correo].filter(Boolean).join(' · '),
          estado
        });
      }catch(_){}
    }
  }
  return out;
}

/* Recolector RÁPIDO: no consulta proveedores/servicios, solo usa lo que ya está en g.itinerario */
async function collectItinLinesFast(grupo){
  const out = [];
  const fechas = rangoFechas(grupo.fechaInicio, grupo.fechaFin);

  for (const f of fechas){
    // tolera objeto indexado
    let acts = (grupo.itinerario && grupo.itinerario[f]) ? grupo.itinerario[f] : [];
    if (!Array.isArray(acts)) acts = Object.values(acts||{}).filter(x => x && typeof x === 'object');

    // Todas las actividades, ordenadas por día operativo.
    acts = acts.slice().sort(compararHorarioItinerario);

    for (const a of acts){
      const actName = (a?.actividad || '').toString().toUpperCase();
      const estado  = (grupo?.serviciosEstado?.[f]?.[slug(actName)]?.estado || '').toString().toUpperCase();

      out.push({
        fechaISO: f,
        hora: horarioItinerario(a),
        orden: ordenHorarioItinerario(a),
        actividad: actName,
        proveedor: (a?.proveedor || '').toString().toUpperCase(),  // lo que venga en el act
        contacto: '',                                              // sin consultas (rápido)
        estado
      });
    }
  }
  return out;
}

async function openPrintDespacho(g, w){
  if (!g){
    alert('No hay viaje activo.');
    return;
  }
  console.log('[PRINT] Inicia generación', { grupoId: g.id });

  // ==== DATOS BASE ====
  const code = (g.numeroNegocio||'') + (g.identificador?('-'+g.identificador):'');
  const paxPlan = paxOf(g);
  const paxReal = paxRealOf(g);
  const { A: A_real, E: E_real } = paxBreakdown(g);
  const fechasTxt = `${dmy(g.fechaInicio||'')} — ${dmy(g.fechaFin||'')}`;

  // 1) Itinerario (líneas con proveedor/contacto)
  console.time('[PRINT] collectItinLines');
  const itin = await collectItinLines(g).catch((e)=>{ console.error(e); return []; });
  console.timeEnd('[PRINT] collectItinLines');

  // 2) Finanzas: ABONOS (defensivo si faltan helpers externos)
  const haveLoadAbonos = (typeof loadAbonos === 'function');

  let abonos = [];
  if (haveLoadAbonos){
    try {
      console.time('[PRINT] loadAbonos');
      abonos = await loadAbonos(g.id);
      console.timeEnd('[PRINT] loadAbonos');
    } catch (e) {
      console.warn('[PRINT] loadAbonos falló:', e);
      abonos = [];
    }
  } else {
    console.warn('[PRINT] loadAbonos no definido. Se omiten abonos.');
  }

  const abonosRows = (abonos || []).map(a => ({
    fecha : dmy(toISO(a.fecha || '')),
    medio : (a.medio || '').toString().toUpperCase(),
    asunto: (a.asunto || '').toString().toUpperCase(),
    moneda: (a.moneda || '').toString().toUpperCase(),
    valor : Number(a.valor || 0),
  }));

  // ==== HTML IMPRESIÓN ====
  const css = `
  <style>
    @page { size: A4; margin: 14mm; }
    body { font-family: system-ui, Arial, sans-serif; font-size: 12px; color:#0a0a0a; }
    .head { display:flex; align-items:center; justify-content:space-between; margin-bottom:10px; }
    .logo { height: 40px; object-fit:contain; }
    h1 { font-size: 18px; margin: 0 0 6px; }
    h2 { font-size: 14px; margin: 12px 0 6px; border-bottom:1px solid #ddd; padding-bottom:4px; }
    .grid2 { display:grid; grid-template-columns: 1fr 1fr; gap:6px 16px; }
    .muted { color:#555; }
    table { width:100%; border-collapse:collapse; }
    th, td { padding:4px 6px; border-bottom:1px solid #eee; vertical-align:top; }
    th { text-align:left; font-size:11px; color:#444; }
    .t-tight td { padding:3px 4px; }
    .right { text-align:right; }
    .badge { font-weight:700; }
    .small { font-size:11px; }
    .cut { page-break-inside: avoid; }
    .footer { margin-top:8px; font-size:10px; color:#666; }
  </style>`;

  const infoGeneral = `
    <div class="head">
      <div>
        <h1>DESPACHO DE VIAJE</h1>
        <div class="small muted">GENERADO: ${new Date().toLocaleString('es-CL').toUpperCase()}</div>
      </div>
      <img src="RaitraiLogo.png" class="logo" alt="RAITRAI"/>
    </div>

    <div class="grid2">
      <div><strong>GRUPO:</strong> ${(nombreOperativoGrupo(g)).toString().toUpperCase()}</div>
      <div><strong>CÓDIGO:</strong> ${code.toUpperCase()}</div>
      <div><strong>DESTINO:</strong> ${(g.destino||'—').toString().toUpperCase()}</div>
      <div><strong>PROGRAMA:</strong> ${(g.programa||'—').toString().toUpperCase()}</div>
      <div><strong>FECHAS:</strong> ${fechasTxt}</div>
      <div><strong>PAX:</strong> PLAN ${paxPlan} ${paxReal?` · REAL ${paxReal} (A:${A_real} · E:${E_real})`:''}</div>
    </div>
  `;

  const resumen = `
    <h2>RESUMEN</h2>
    <div class="small">VIAJE: ${fechasTxt} · DESTINO: ${(g.destino||'—').toString().toUpperCase()} · PROGRAMA: ${(g.programa||'—').toString().toUpperCase()}</div>
  `;

  const itinRows = (itin||[]).map(x => `
    <tr>
      <td>${dmy(x.fechaISO)}</td>
      <td>${escapeHTMLServicio(x.hora || 'Hora por confirmar')}</td>
      <td>${(x.actividad||'').toString().toUpperCase()}</td>
      <td>${(x.proveedor||'').toString().toUpperCase()}</td>
      <td>${x.contacto||'—'}</td>
      <td>${(x.estado||'').toString().toUpperCase()}</td>
    </tr>`).join('');

  const itinerario = `
    <h2>ITINERARIO</h2>
    <table class="t-tight">
      <thead>
        <tr><th>FECHA</th><th>HORA</th><th>ACTIVIDAD</th><th>PROVEEDOR</th><th>CONTACTO</th><th>ESTADO</th></tr>
      </thead>
      <tbody>${itinRows || '<tr><td colspan="6" class="muted">SIN ACTIVIDADES.</td></tr>'}</tbody>
    </table>
  `;

  // Si no hay loadAbonos, ocultamos la tabla de abonos para no confundir
  const finRows = (abonosRows || []).map(r => `
    <tr>
      <td>${r.fecha || '—'}</td>
      <td>${r.medio || '—'}</td>
      <td>${r.asunto || '—'}</td>
      <td>${r.moneda || ''}</td>
      <td class="right">${(r.valor || 0).toLocaleString('es-CL')}</td>
    </tr>`).join('');

  const finanzas = haveLoadAbonos ? `
    <h2>FINANZAS — ABONOS</h2>
    <table class="t-tight">
      <thead>
        <tr><th>FECHA</th><th>MEDIO</th><th>ASUNTO</th><th>MONEDA</th><th class="right">MONTO</th></tr>
      </thead>
      <tbody>${finRows || '<tr><td colspan="5" class="muted">SIN ABONOS REGISTRADOS.</td></tr>'}</tbody>
    </table>
  ` : '';

  const html = `
    <!doctype html><html><head><meta charset="utf-8">${css}</head>
    <body>
      ${infoGeneral}
      ${resumen}
      <div class="cut">${itinerario}</div>
      ${finanzas ? `<div class="cut">${finanzas}</div>` : ''}
      <div class="footer">RAITRAI — Despacho de Viaje. Para PDF usa “Guardar como PDF”.</div>
      <script>
        window.addEventListener('load', ()=>{
          try { window.print(); } catch(_) {}
          setTimeout(()=>{ try{ window.close(); }catch(_){ } }, 600);
        });
      </script>
    </body></html>
  `;

  // 3) Escribir en la ventana ya abierta
  try{
    w.document.open('text/html');
    w.document.write(html);
    w.document.close();
    console.log('[PRINT] HTML escrito en ventana.');
  }catch(e){
    console.error('[PRINT] No se pudo escribir el HTML final', e);
    alert('No se pudo escribir el documento de impresión.');
    try{ w.close(); }catch(_){}
  }
}

// Busca proveedor en la ruta por DESTINO (según la actividad/servicio)
async function fetchProveedorByDestino(destino, proveedorName){
  if (!destino || !proveedorName) return null;
  const destKey = String(destino).toUpperCase();
  const provKey = norm(proveedorName);

  if (!state.cache.proveedores) state.cache.proveedores = new Map();
  const cacheKey = `${destKey}::${provKey}`;
  if (state.cache.proveedores.has(cacheKey)){
    return state.cache.proveedores.get(cacheKey);
  }

  let hit = null;
  try{
    const qs = await getDocs(collection(db,'Proveedores', destKey, 'Listado'));
    qs.forEach(d=>{
      const x = d.data() || {};
      const nom = (x.proveedor || d.id || '').toString();
      if (norm(nom) === provKey) hit = { id:d.id, ...x };
    });
  }catch(e){
    console.error('[fetchProveedorByDestino]', e);
  }

  state.cache.proveedores.set(cacheKey, hit);
  return hit;
}

function prepararModalDetalleConScroll() {
  const STYLE_ID = 'estilos-modal-detalle-scroll';

  // Evita insertar los estilos más de una vez.
  if (!document.getElementById(STYLE_ID)) {
    const style = document.createElement('style');

    style.id = STYLE_ID;
    style.textContent = `
      /*
       * Fondo general del modal.
       * Ocupa exactamente la pantalla y no permite que el modal salga
       * fuera del área visible.
       */
      #modalBack.modal-detalle-scroll {
        position: fixed !important;
        inset: 0 !important;
        width: 100% !important;
        height: 100vh !important;
        height: 100dvh !important;
        box-sizing: border-box !important;

        display: flex;
        align-items: center !important;
        justify-content: center !important;

        padding:
          max(10px, env(safe-area-inset-top))
          10px
          max(10px, env(safe-area-inset-bottom)) !important;

        overflow: hidden !important;
        overscroll-behavior: contain;
        touch-action: none;
      }

      /*
       * Caja blanca del modal.
       * Se transforma en una columna:
       * título arriba y contenido desplazable debajo.
       */
      #modalBack.modal-detalle-scroll > :first-child {
        display: flex !important;
        flex-direction: column !important;

        width: min(760px, 100%) !important;
        max-width: 760px !important;

        max-height: calc(100vh - 20px) !important;
        max-height: calc(100dvh - 20px) !important;

        margin: 0 !important;
        box-sizing: border-box !important;
        overflow: hidden !important;
      }

      /*
       * El título y el botón de cierre permanecen visibles.
       */
      /*
       * La caja del modal será la referencia para ubicar la X.
       */
      #modalBack.modal-detalle-scroll > :first-child {
        position: relative !important;
      }
      
      /*
       * Título del modal.
       * Deja espacio a la derecha para que nunca tape la X.
       */
      #modalBack.modal-detalle-scroll #modalTitle {
        display: block !important;
        width: 100% !important;
        min-width: 0 !important;
        max-width: 100% !important;
      
        padding-right: 58px !important;
        box-sizing: border-box !important;
      
        white-space: normal !important;
        overflow-wrap: anywhere !important;
        word-break: break-word !important;
      
        line-height: 1.2 !important;
      }
      
      /*
       * Botón cerrar siempre visible arriba a la derecha.
       */
      #modalBack.modal-detalle-scroll #modalClose {
        position: absolute !important;
        top: 10px !important;
        right: 10px !important;
        z-index: 1000 !important;
      
        display: flex !important;
        align-items: center !important;
        justify-content: center !important;
      
        width: 42px !important;
        height: 42px !important;
        min-width: 42px !important;
      
        margin: 0 !important;
        padding: 0 !important;
      
        border: none !important;
        border-radius: 50% !important;
      
        background: #ffffff !important;
        color: #1f315f !important;
      
        font-size: 24px !important;
        font-weight: 700 !important;
        line-height: 1 !important;
      
        box-shadow: 0 2px 8px rgba(0, 0, 0, 0.22) !important;
        cursor: pointer !important;
      }

      /*
       * Únicamente el cuerpo del modal se desplaza.
       */
      #modalBack.modal-detalle-scroll #modalBody {
        flex: 1 1 auto !important;
        min-height: 0 !important;

        overflow-y: auto !important;
        overflow-x: hidden !important;

        -webkit-overflow-scrolling: touch;
        overscroll-behavior-y: contain;
        touch-action: pan-y;

        padding-bottom:
          max(24px, env(safe-area-inset-bottom)) !important;

        box-sizing: border-box !important;
      }

      /*
       * En teléfonos el modal utiliza toda la pantalla.
       */
      @media (max-width: 640px) {
        #modalBack.modal-detalle-scroll {
          align-items: stretch !important;
          justify-content: stretch !important;
          padding: 0 !important;
        }

        #modalBack.modal-detalle-scroll > :first-child {
          width: 100% !important;
          max-width: none !important;

          height: 100vh !important;
          height: 100dvh !important;

          max-height: 100vh !important;
          max-height: 100dvh !important;

          border-radius: 0 !important;
        }

        #modalBack.modal-detalle-scroll #modalBody {
          padding-left:
            max(12px, env(safe-area-inset-left)) !important;
          padding-right:
            max(12px, env(safe-area-inset-right)) !important;
          padding-bottom:
            max(30px, env(safe-area-inset-bottom)) !important;
        }

        #modalBack.modal-detalle-scroll #modalTitle {
          padding: 18px 58px 14px 16px !important;
          font-size: 20px !important;
        
          /* Máximo dos líneas para no quitar demasiado espacio */
          display: -webkit-box !important;
          -webkit-box-orient: vertical;
          -webkit-line-clamp: 2;
          overflow: hidden !important;
        }
        
        #modalBack.modal-detalle-scroll #modalClose {
          position: fixed !important;
        
          top: max(10px, env(safe-area-inset-top)) !important;
          right: max(10px, env(safe-area-inset-right)) !important;
        }
      }
    `;

    document.head.appendChild(style);
  }

  const modalBack = document.getElementById('modalBack');
  const modalBody = document.getElementById('modalBody');

  if (!modalBack || !modalBody) {
    console.warn(
      'No se pudo preparar el desplazamiento del modal:',
      'faltan #modalBack o #modalBody.'
    );
    return;
  }

  modalBack.classList.add('modal-detalle-scroll');

  // Cada vez que se abre una actividad, comienza desde arriba.
  modalBody.scrollTop = 0;

  requestAnimationFrame(() => {
    modalBody.scrollTop = 0;
  });
}

const MOSTRAR_TIPS_ACTIVIDAD = false;

async function openActividadModal(
  g,
  fechaISO,
  act,
  servicio = null,
  tipoVoucher = 'NOAPLICA'
){
  const back = document.getElementById(
    'modalBack'
  );

  const title = document.getElementById(
    'modalTitle'
  );

  const body = document.getElementById(
    'modalBody'
  );

  const actName = (
    act?.actividad ||
    'ACTIVIDAD'
  ).toString();

  const destino = (
    act?.servicioDestino ||
    g?.destino ||
    ''
  ).toString().toUpperCase().trim();

  /*
    Si el servicio no llegó resuelto, buscarlo usando
    año, destino, ID y nombre.
  */
  if (!servicio) {
    try {
      servicio = await findServicio({
        destino,
        anoViaje:
          g?.anoViaje ||
          state?.anoViajeActivo ||
          '',
        servicioId:
          act?.servicioId ||
          '',
        nombre:
          actName
      });
    } catch (_) {
      servicio = null;
    }
  }

  /*
    Resolver el hilo global usado por Tips/Comentarios.
  */
  let thread = {
    key: '',
    scope: 'B'
  };

  try {
    thread = await resolveThreadKey(
      g,
      fechaISO,
      act,
      servicio
    );
  } catch (_) {}

  /*
    Consultar proveedor general como fallback.
  */
  const proveedorNombreBuscado =
    valorServicioPrimero(
      servicio?.proveedor,
      act?.proveedor
    );

  let proveedorDoc = null;

  try {
    if (proveedorNombreBuscado) {
      proveedorDoc =
        await fetchProveedorByDestino(
          destino,
          proveedorNombreBuscado
        );
    }
  } catch (_) {
    proveedorDoc = null;
  }

  /*
    Prioridad:
    1. Servicio específico.
    2. Actividad del itinerario.
    3. Proveedor general.
  */
  const nombreProveedor =
    valorServicioPrimero(
      servicio?.proveedor,
      act?.proveedor,
      proveedorDoc?.proveedor,
      proveedorDoc?.nombre
    );

  const nombreContacto =
    valorServicioPrimero(
      servicio?.contacto,
      servicio?.nombreContacto,
      act?.contacto,
      act?.nombreContacto,
      proveedorDoc?.contacto,
      proveedorDoc?.nombreContacto
    );

  const telefono =
    valorServicioPrimero(
      servicio?.telefono,
      servicio?.fono,
      act?.telefono,
      act?.fono,
      proveedorDoc?.telefono,
      proveedorDoc?.fono
    );

  const correo =
    valorServicioPrimero(
      servicio?.correo,
      servicio?.email,
      act?.correo,
      act?.email,
      proveedorDoc?.correo,
      proveedorDoc?.email
    );

  const direccion =
    valorServicioPrimero(
      servicio?.direccion,
      act?.direccion,
      proveedorDoc?.direccion
    );

  const ciudad =
    valorServicioPrimero(
      servicio?.ciudad,
      act?.ciudad
    );

  const indicaciones =
    valorServicioPrimero(
      servicio?.indicaciones,
      servicio?.instrucciones,
      act?.indicaciones,
      act?.instrucciones
    );

  const restricciones =
    valorServicioPrimero(
      servicio?.restricciones,
      act?.restricciones
    );

  const voucherRaw = valorServicioPrimero(
    servicio?.voucher,
    tipoVoucher,
    'NO APLICA'
  );

  const voucherLabel =
    /electron/i.test(voucherRaw)
      ? 'ELECTRÓNICO'
      : /fisic/i.test(voucherRaw)
        ? 'FÍSICO'
        : /correo/i.test(voucherRaw)
          ? 'CORREO'
          : /ticket/i.test(voucherRaw)
            ? 'TICKET'
            : 'NO APLICA';

  const mensajeWhatsApp =
    construirMensajeWhatsAppServicio(
      g,
      fechaISO,
      act
    );

  const asuntoCorreo = [
    'CONSULTA SERVICIO RAI TRAI',
    actName.toUpperCase(),
    fechaISO ? dmy(fechaISO) : ''
  ]
    .filter(Boolean)
    .join(' — ');

  const accionesContacto =
    construirAccionesContactoServicio({
      telefono,
      correo,
      direccion,
      ciudad,
      destino,
      mensajeWhatsApp,
      asuntoCorreo
    });

  const scopeBadge =
    thread.scope === 'A'
      ? 'PROVEEDOR'
      : thread.scope === 'C'
        ? 'HOTEL/COMIDA'
        : 'GENERAL';

  title.textContent =
    `DETALLE — ${actName.toUpperCase()} — ${dmy(fechaISO)}`;

  body.innerHTML = `
    <div class="meta rtHiloTecnico">
      <strong>HILO:</strong>
      ${escapeHTMLServicio(scopeBadge)}
      ${thread.key
        ? ` · ${escapeHTMLServicio(thread.key)}`
        : ''
      }
    </div>

    <div class="card">
      <h4 style="margin-top:0">
        INFORMACIÓN DEL SERVICIO
      </h4>

      <div class="meta">
        <strong>ACTIVIDAD:</strong>
        ${escapeHTMLServicio(actName.toUpperCase())}
      </div>

      <div class="meta">
        <strong>PROVEEDOR:</strong>
        ${escapeHTMLServicio(
          nombreProveedor
            ? nombreProveedor.toUpperCase()
            : '—'
        )}
      </div>

      ${nombreContacto
        ? `
          <div class="meta">
            <strong>CONTACTO:</strong>
            ${escapeHTMLServicio(
              nombreContacto.toUpperCase()
            )}
          </div>
        `
        : ''
      }

      ${telefono
        ? `
          <div class="meta">
            <strong>TELÉFONO:</strong>
            ${escapeHTMLServicio(telefono)}
          </div>
        `
        : ''
      }

      ${correo
        ? `
          <div class="meta">
            <strong>CORREO:</strong>
            ${escapeHTMLServicio(
              correo.toLowerCase()
            )}
          </div>
        `
        : ''
      }

      ${ciudad
        ? `
          <div class="meta">
            <strong>CIUDAD:</strong>
            ${escapeHTMLServicio(
              ciudad.toUpperCase()
            )}
          </div>
        `
        : ''
      }

      ${direccion
        ? `
          <div class="meta">
            <strong>DIRECCIÓN:</strong>
            ${escapeHTMLServicio(
              direccion.toUpperCase()
            )}
          </div>
        `
        : ''
      }

      <div class="meta">
        <strong>HORARIO:</strong>
        ${escapeHTMLServicio(horarioItinerario(act))}
      </div>

      <div class="meta">
        <strong>VOUCHER:</strong>
        ${escapeHTMLServicio(voucherLabel)}
      </div>

      ${accionesContacto}
    </div>

    <div class="act">
      <h4>INDICACIONES</h4>

      ${indicaciones
        ? `
          <div
            class="meta"
            style="white-space:pre-wrap"
          >${autoLinkPhones(
            escapeHTMLServicio(
              indicaciones.toUpperCase()
            )
          )}</div>
        `
        : `
          <div class="muted">
            SIN INDICACIONES.
          </div>
        `
      }

      ${restricciones
        ? `
          <div
            class="meta"
            style="
              white-space:pre-wrap;
              margin-top:.65rem;
            "
          >
            <strong>RESTRICCIONES:</strong><br>
            ${escapeHTMLServicio(
              restricciones.toUpperCase()
            )}
          </div>
        `
        : ''
      }
    </div>

    ${MOSTRAR_TIPS_ACTIVIDAD ? `
    <div class="act" id="foroBox">
      <h4>TIPS O COMENTARIOS</h4>

      <div
        class="rowflex"
        style="margin:.35rem 0"
      >
        <textarea
          id="foroText"
          placeholder="ESCRIBE UN COMENTARIO (SE PUBLICA CON TU CORREO)"
        ></textarea>

        <button
          id="foroSend"
          class="btn ok"
        >
          PUBLICAR
        </button>
      </div>

      <div class="muted">-------</div>

      <div
        id="foroList"
        style="
          display:grid;
          gap:.4rem;
          margin-top:.5rem;
        "
      ></div>

      <div
        class="rowflex"
        style="
          justify-content:center;
          margin-top:.4rem;
        "
      >
        <button
          id="foroMore"
          class="btn sec"
          style="display:none"
        >
 
          CARGAR MÁS
        </button>
      </div>
    </div>
    ` : ''}
  `;

  /*
    Paginación de Tips/Comentarios.
  */
  const paging = {
    cursor: null,
    exhausted: false,
    loading: false,
    pageSize: 10,
    items: []
  };

  const renderForo = () => {
    const wrap =
      body.querySelector('#foroList');

    wrap.innerHTML = '';

    const staff = paging.items
      .filter(item => item.isStaff)
      .sort((a, b) => b.tsMs - a.tsMs);

    const resto = paging.items
      .filter(item => !item.isStaff)
      .sort((a, b) => b.tsMs - a.tsMs);

    const ordered = [
      ...staff,
      ...resto
    ];

    if (!ordered.length) {
      wrap.innerHTML =
        '<div class="muted">AÚN NO HAY COMENTARIOS.</div>';

      const moreBtn =
        body.querySelector('#foroMore');

      if (moreBtn) {
        moreBtn.style.display = 'none';
      }

      return;
    }

    ordered.forEach(item => {
      const div =
        document.createElement('div');

      div.className = 'card';

      div.innerHTML = `
        <div
          class="meta"
          style="
            display:flex;
            gap:.5rem;
            align-items:center;
          "
        >
          ${item.isStaff
            ? `
              <span
                class="badge"
                style="
                  background:#1d4ed8;
                  color:#fff;
                "
              >
                STAFF
              </span>
            `
            : ''
          }

          <strong>
            ${escapeHTMLServicio(
              (item.byEmail || '').toUpperCase()
            )}
          </strong>

          · ${escapeHTMLServicio(
            fmtFechaHoraMs(
              item.tsMs ||
              Date.now()
            )
          )}
        </div>

        <div
          style="
            margin-top:.25rem;
            white-space:pre-wrap;
          "
        >${escapeHTMLServicio(
          (item.texto || '').toString().toUpperCase()
        )}</div>
      `;

      wrap.appendChild(div);
    });

    const moreBtn =
      body.querySelector('#foroMore');

    if (moreBtn) {
      moreBtn.style.display =
        paging.exhausted
          ? 'none'
          : '';
    }
  };

  const loadPage = async () => {
    if (
      paging.loading ||
      paging.exhausted
    ) {
      return;
    }

    if (!thread.key) {
      paging.exhausted = true;
      renderForo();
      return;
    }

    paging.loading = true;

    try {
      let consulta = query(
        threadColl(thread.key),
        orderBy('ts', 'desc'),
        limit(paging.pageSize + 1)
      );

      if (paging.cursor) {
        consulta = query(
          threadColl(thread.key),
          orderBy('ts', 'desc'),
          startAfter(paging.cursor),
          limit(paging.pageSize + 1)
        );
      }

      const snap = await getDocs(
        consulta
      );

      const documentos = snap.docs;

      if (
        documentos.length >
        paging.pageSize
      ) {
        paging.cursor =
          documentos[paging.pageSize - 1];
      } else {
        paging.cursor =
          documentos[documentos.length - 1] ||
          paging.cursor;

        paging.exhausted = true;
      }

      const nuevos = documentos
        .slice(0, paging.pageSize)
        .map(documento => {
          const data =
            documento.data() ||
            {};

          const tsMs =
            data.ts?.seconds
              ? data.ts.seconds * 1000
              : Date.now();

          return {
            id: documento.id,
            texto: String(
              data.texto ||
              ''
            ),
            byEmail: String(
              data.byEmail ||
              data.by ||
              ''
            ).toLowerCase(),
            isStaff: !!data.isStaff,
            tsMs
          };
        });

      const vistos = new Set(
        paging.items.map(
          item => item.id
        )
      );

      nuevos.forEach(item => {
        if (!vistos.has(item.id)) {
          paging.items.push(item);
        }
      });

      renderForo();
    } catch (error) {
      console.error(
        'FORO loadPage',
        error
      );

      alert(
        'NO SE PUDO CARGAR COMENTARIOS.'
      );
    } finally {
      paging.loading = false;
    }
  };

  const foroMore =
    body.querySelector('#foroMore');

  if (foroMore) {
    foroMore.onclick = loadPage;
  }

  const foroSend =
    body.querySelector('#foroSend');

  if (foroSend) {
    foroSend.onclick = async () => {
      const textarea =
        body.querySelector('#foroText');

      const texto = (
        textarea?.value ||
        ''
      ).trim();

      if (!texto) {
        alert(
          'ESCRIBE UN COMENTARIO.'
        );
        return;
      }

      if (!thread.key) {
        alert(
          'NO SE PUDO IDENTIFICAR EL HILO DE ESTA ACTIVIDAD.'
        );
        return;
      }

      try {
        await addDoc(
          threadColl(thread.key),
          {
            texto,
            byUid:
              state.user.uid,

            byEmail: (
              state.user.email ||
              ''
            ).toLowerCase(),

            isStaff:
              !!state.is,

            ts:
              serverTimestamp()
          }
        );

        textarea.value = '';

        paging.cursor = null;
        paging.exhausted = false;
        paging.items = [];

        await loadPage();
      } catch (error) {
        console.error(
          'FORO send',
          error
        );

        alert(
          'NO SE PUDO PUBLICAR.'
        );
      }
    };
  }

  document.getElementById(
    'modalClose'
  ).onclick = () => {
    back.style.display = 'none';
  
    // Dejar el modal preparado para la próxima actividad.
    body.scrollTop = 0;
  };

  prepararModalDetalleConScroll();

  back.style.display = 'flex';
  
  // Esperar a que el navegador calcule la altura definitiva.
  requestAnimationFrame(() => {
    const modalBody = document.getElementById('modalBody');
  
    if (modalBody) {
      modalBody.scrollTop = 0;
    }
  });

  if (MOSTRAR_TIPS_ACTIVIDAD) {
    await loadPage();
  }
}

async function setEstadoServicio(g, fechaISO, act, estado, logBitacora=false, correo=null){
  try{
    const key=slug(act.actividad||'');
    const path=doc(db,'grupos',g.id);
    const base = `serviciosEstado.${fechaISO}.${key}`;
    await updateDoc(path, {
      [base + '.estado']: estado,
      [base + '.updatedAt']: serverTimestamp(),
      [base + '.by']: (state.user.email || '').toLowerCase()
    });
    (g.serviciosEstado ||= {});
    (g.serviciosEstado[fechaISO] ||= {});
    (g.serviciosEstado[fechaISO][key] ||= {}).estado = estado;
    document.getElementById('modalBack').style.display='none';
    renderItinerario(g, document.getElementById('paneItin'), fechaISO);

    if(logBitacora){
      const timeId = timeIdNowMs();
      const ref = doc(db,'grupos',g.id,'bitacora',key,fechaISO,timeId);
      await setDoc(ref, {
        texto: `ACTIVIDAD ${estado.toLowerCase()}`,
        byUid: state.user.uid,
        byEmail: (state.user.email||'').toLowerCase(),
        ts: serverTimestamp()
      }).catch(error => console.warn('No se pudo registrar el cambio en bitácora.', error));
    }
    return true;
  } catch(e) {
    console.error(e);
    alert('NO FUE POSIBLE ACTUALIZAR EL ESTADO.');
    return false;
  }
}

/* ====== VIAJE: RESTABLECER (STAFF) ====== */
async function resetInicioFinViaje(grupo){
  if (!state.is){
    alert('Solo el STAFF puede restablecer el inicio/fin de viaje.');
    return;
  }
  if (!confirm('¿Restablecer INICIO/FIN DE VIAJE y borrar PAX VIAJANDO?')){
    return;
  }
  try{
    const ref = doc(db, 'grupos', grupo.id);

    // Borra override y marcas de inicio/fin (cubrimos nombres posibles)
    await updateDoc(ref, {
      paxViajando: deleteField(),
      trip: deleteField(),
      viaje: deleteField(),
      viajeInicioAt: deleteField(),
      viajeFinAt: deleteField(),
      viajeInicioBy: deleteField(),
      viajeFinBy: deleteField(),
    });

    // Limpia en memoria/local
    delete grupo.paxViajando;
    delete grupo.trip;
    delete grupo.viaje;
    delete grupo.viajeInicioAt;
    delete grupo.viajeFinAt;
    delete grupo.viajeInicioBy;
    delete grupo.viajeFinBy;
    try{
      localStorage.removeItem('rt__paxStart_'+grupo.id);
    }catch(_){}

    // Re-render para que desaparezca el “tachado”
    await renderOneGroup(grupo);
  }catch(e){
    console.error(e);
    alert('No se pudo restablecer el viaje.');
  }
}

/* ====== ALERTAS ====== */

/** AYUDA: OBTENER NOMBRE POR EMAIL (MAYÚSCULAS) */
function upperNameByEmail(email){
  const e=(email||'').toLowerCase();
  const c=state.coordinadores.find(x=>(x.email||'').toLowerCase()===e);
  const n=(c?.nombre||'').toString().toUpperCase();
  return n || e.toUpperCase();
}

/** DESTINATARIOS POR FILTROS (DESTINOS, RANGO/FECHA) ESCANEANDO TODOS LOS GRUPOS */
async function recipientsFromFilters(destinos, rango){
  // Normaliza inputs
  const wants = (Array.isArray(destinos) ? destinos : [])
    .map(x => String(x || '').trim().toUpperCase())
    .filter(Boolean);
  const wantAll = new Set(wants); // AND: deben cumplirse todos los destinos listados

  // parseo de fecha/rango: "DD-MM-AAAA" o "DD-MM-AAAA.DD-MM-AAAA"
  const parseDMY = s => {
    const m = String(s||'').match(/^(\d{2})-(\d{2})-(\d{4})$/);
    if (!m) return null;
    const [_, dd, mm, yyyy] = m;
    return `${yyyy}-${mm}-${dd}`; // ISO simple
  };
  let sinceISO = null, untilISO = null;
  if (rango){
    const parts = String(rango).split('.').map(x => x.trim()).filter(Boolean);
    if (parts.length === 2){
      sinceISO = parseDMY(parts[0]);
      untilISO = parseDMY(parts[1]);
    } else if (parts.length === 1){
      sinceISO = parseDMY(parts[0]);
      untilISO = parseDMY(parts[0]);
    }
  }

  // helper de fecha: incluye si cae dentro (inclusive); si no hay rango, no filtra
  const dateOK = (g) => {
    const d = String(g?.fechaActividad || g?.fecha || g?.fechaInicio || '').slice(0,10);
    if (!sinceISO || !untilISO) return true;
    return (d >= sinceISO && d <= untilISO);
  };

  // mapa email→coordId
  const mapEmailToId = new Map((state.coordinadores || [])
    .map(c => [String(c.email || '').toLowerCase(), c.id]));

  // Acumulador por coordId de destinos cumplidos
  const matchedByCoord = new Map(); // coordId -> Set(destinosCumplidos)

  // Consulta grupos (puedes optimizar con filtros si tienes índices)
  const snap = await getDocs(collection(db, 'grupos'));
  snap.forEach(d => {
    const g = { id: d.id, ...(d.data() || {}) };

    // fecha
    if (!dateOK(g)) return;

    // destino del grupo normalizado
    const gd = String(g.destino || g.Destino || '').toUpperCase().trim();
    if (wantAll.size > 0 && !wantAll.has(gd)) return; // si quiero AND, solo cuenta si el grupo está en alguno de los "wants"

    // coord ids del grupo
    const ids = coordDocIdsOf ? coordDocIdsOf(g) : []; // usa tu helper existente si está definido
    if (!ids || !ids.length){
      // fallback por email si no hay ids
      (emailsOf ? emailsOf(g) : []).forEach(e => {
        const cid = mapEmailToId.get(String(e || '').toLowerCase());
        if (cid) ids.push(cid);
      });
    }
    if (!ids.length) return;

    // marca destino cumplido para cada coord
    ids.forEach(cid => {
      if (!matchedByCoord.has(cid)) matchedByCoord.set(cid, new Set());
      if (gd) matchedByCoord.get(cid).add(gd);
    });
  });

  // Devuelve solo los coordIds que cumplen TODOS los destinos solicitados (AND)
  const out = [];
  if (wantAll.size === 0){
    // sin destinos: devuelve TODOS los coordinadores que tienen grupos en el rango (si rango existe)
    matchedByCoord.forEach((_set, cid) => out.push(cid));
  } else {
    matchedByCoord.forEach((setD, cid) => {
      // deben estar todos los "wants" dentro de setD
      let ok = true;
      for (const w of wantAll){ if (!setD.has(w)) { ok = false; break; } }
      if (ok) out.push(cid);
    });
  }
  return out;
}

/** MODAL: CREAR ALERTA () */
async function openCreateAlertModal(){
  const back=document.getElementById('modalBack'), body=document.getElementById('modalBody'), title=document.getElementById('modalTitle');
  title.textContent='CREAR ALERTA';
  const coordOpts=state.coordinadores.map(c=>`<option value="${c.id}">${(c.nombre||'').toUpperCase()} — ${(c.email||'').toUpperCase()}</option>`).join('');
  body.innerHTML=`
    <div class="rowflex">
      <input id="alertDestinos" type="text" placeholder="DESTINOS (SEPARADOS POR COMA = AND)"/>
      <input id="alertRango" type="text" placeholder="FECHA (DD-MM-AAAA) o RANGO DD-MM-AAAA.DD-MM-AAAA"/>
    </div>
  
    <div class="rowflex" style="align-items:center;justify-content:space-between;gap:.5rem">
      <label style="margin:0">DESTINATARIOS (COORDINADORES)</label>
      <label style="margin:0;font-size:.9rem">
        <input type="checkbox" id="alertSelectAll"/> SELECCIONAR TODOS (VISIBLES)
      </label>
    </div>
  
    <div class="rowflex">
      <select id="alertCoords" multiple size="10" style="width:100%">${coordOpts}</select>
    </div>
  
    <div class="rowflex" style="justify-content:flex-end">
      <div id="alertCount" class="muted" style="font-size:.9rem">0 encontrados</div>
    </div>
  
    <div class="rowflex"><textarea id="alertMsg" placeholder="MENSAJE" style="width:100%"></textarea></div>
    <div class="rowflex"><button id="alertSave" class="btn ok">ENVIAR</button></div>`;

  // cache: todos los coordinadores (no renombramos nada)
  const _allCoords = (state.coordinadores || []).map(c => ({
    id: c.id,
    email: String(c.email || '').toLowerCase(),
    nombre: (c.nombre || '').toString().toUpperCase()
  }));
  
  const $dest   = document.getElementById('alertDestinos');
  const $rango  = document.getElementById('alertRango');
  const $sel    = document.getElementById('alertCoords');
  const $count  = document.getElementById('alertCount');
  const $all    = document.getElementById('alertSelectAll');
  
  let _lastFilterIds = null; // ids filtrados por (destinos AND + rango), para mostrar en el select
  
  function renderCoordOptions(ids){
    const show = Array.isArray(ids) && ids.length ? new Set(ids) : null;
    const opts = (show
      ? _allCoords.filter(c => show.has(c.id))
      : _allCoords
    );
  
    $sel.innerHTML = opts.map(c =>
      `<option value="${c.id}">${c.nombre} — ${c.email.toUpperCase()}</option>`
    ).join('');
    $count.textContent = `${opts.length} encontrados`;
  }
  
  let _fTimer = null;
  async function applyCoordFilter(){
    // lee filtros de UI
    const destinosRaw = ($dest.value || '');
    const rangoRaw    = ($rango.value || '');
  
    try{
      // usa tu función existente para consultar por filtros
      const ids = await recipientsFromFilters(
        destinosRaw.split(',').map(x => x.trim()).filter(Boolean), // coma = AND (lo reforzamos en la función abajo)
        rangoRaw.trim()
      );
      _lastFilterIds = Array.isArray(ids) ? ids : [];
    }catch(e){
      console.error('[ALERTAS] filtro coordinadores', e);
      _lastFilterIds = [];
    }
    renderCoordOptions(_lastFilterIds);
    // si estaba activado "seleccionar todos", re-aplicamos selección
    if ($all && $all.checked){
      for (const opt of $sel.options) opt.selected = true;
    }
  }
  
  // eventos de filtro (con debounce simple)
  function debouncedFilter(){
    clearTimeout(_fTimer);
    _fTimer = setTimeout(applyCoordFilter, 250);
  }
  $dest.addEventListener('input', debouncedFilter);
  $rango.addEventListener('input', debouncedFilter);
  
  // seleccionar todos (visibles)
  if ($all){
    $all.onchange = () => {
      const on = !!$all.checked;
      for (const opt of $sel.options) opt.selected = on;
    };
  }
  
  // primera pasada: ya filtra si hay valores pre-cargados; si no, lista completa
  applyCoordFilter();

  document.getElementById('alertSave').onclick = async () => {
    const msg   = (document.getElementById('alertMsg').value || '').trim();
    const sel   = Array.from(document.getElementById('alertCoords').selectedOptions).map(o => o.value);
    const dests = (document.getElementById('alertDestinos').value || '').split(',').map(x => x.trim()).filter(Boolean);
    const rango = (document.getElementById('alertRango').value || '').trim();
  
    if (!msg && !dests.length){ alert('ESCRIBE UN MENSAJE O USA FILTROS.'); return; }
  
    let forCoordIds = sel.slice(); // prioridad a selección manual
    if (forCoordIds.length === 0){
      try {
        const fromFilters = await recipientsFromFilters(dests, rango);
        forCoordIds = Array.isArray(fromFilters) ? fromFilters.slice() : [];
      } catch(e) {
        console.error(e);
      }
    }
  
    if (!forCoordIds.length){
      alert('NO HAY DESTINATARIOS. REVISA FILTROS/SELECCIÓN.');
      return;
    }
  
    await addDoc(collection(db,'alertas'),{
      audience:'coord',
      mensaje: msg.toUpperCase(),
      forCoordIds,
      meta:{ filtros:{ destinos: dests, rango } },
      createdAt: serverTimestamp(),
      createdBy:{ uid: state.user.uid, email: (state.user.email || '').toLowerCase() },
      readBy:{}
    });
  
    document.getElementById('modalBack').style.display = 'none';
    await window.renderGlobalAlertsV2();
  };

  document.getElementById('modalClose').onclick=()=>{ document.getElementById('modalBack').style.display='none'; };
  back.style.display='flex';
}

// ====== PANEL GLOBAL DE ALERTAS (COMPLETO) ======
async function renderGlobalAlerts(){
  const box = document.getElementById('alertsPanel');
  if (!box) return;

  // Estado inicial (evita parpadeo)
  box.innerHTML = `
    <div class="alert-head" style="display:flex;align-items:center;gap:.5rem;justify-content:space-between">
      <h4 style="margin:0">ALERTAS</h4>
      ${state.is ? '<button id="btnCreateAlert" class="btn ok">CREAR ALERTA</button>' : ''}
    </div>
    <div class="muted">CARGANDO…</div>
  `;

  // ADICIÓN: engancha el botón del HTML inicial (si existe y si es STAFF)
  if (state.is) {
    const btn = document.getElementById('btnCreateAlert');
    if (btn) btn.onclick = openCreateAlertModal;
  }

  // Cargar todas las alertas
  let all = [];
  try{
    const qs = await getDocs(collection(db,'alertas'));
    qs.forEach(d => all.push({ id:d.id, ...d.data() }));
  }catch(e){
    console.error(e);
    box.innerHTML = '<div class="muted">NO SE PUDIERON CARGAR LAS ALERTAS.</div>';
    return;
  }

  // Coord actual (para filtrar "para mí")
  const myCoordId = state.is
    ? (state.viewingCoordId || (state.coordinadores.find(c => (c.email||'').toLowerCase() === (state.user.email||'').toLowerCase())?.id || 'self'))
    : (state.coordinadores.find(c => (c.email||'').toLowerCase() === (state.user.email||'').toLowerCase())?.id || 'self');

  // Dos listas: a) “para mí” (audience !== '' y me incluye), b) “ops” (audience === '' → Operaciones)
  const paraMi = all.filter(a => (a.audience !== '') && Array.isArray(a.forCoordIds) && a.forCoordIds.includes(myCoordId));
  const ops    = state.is ? all.filter(a => a.audience === '') : [];

  // Renderizador de listas con pestañas "No leídas / Leídas"
  const renderList = (arr, scope) => {
    const readerKey = (scope === 'ops') ? `:${(state.user.email||'').toLowerCase()}` : `coord:${myCoordId}`;

    const isRead = (a) => {
      const rb = a.readBy || {};
      if (scope === 'ops') {
        // para ops marcamos lectura por email con prefijo ':'
        return Object.keys(rb||{}).some(k => k.startsWith(':'));
      }
      return !!rb[readerKey];
    };

    const unread = arr.filter(a => !isRead(a));
    const read   = arr.filter(a =>  isRead(a));

    const mkReadersLine = (a) => {
      const rb = a.readBy || {};
      const entries = Object.entries(rb).map(([k,v]) => {
        const who  = (k || '').toString().toUpperCase();
        const when = (v?.seconds) ? new Date(v.seconds*1000).toLocaleString('es-CL').toUpperCase() : '';
        return `${who}${when ? (' · ' + when) : ''}`;
      });
      return entries.length ? `<div class="meta"><strong>LEÍDO POR:</strong> ${entries.join(' · ')}</div>` : '';
    };

    const mkCard = (a) => {
      const li = document.createElement('div');
      li.className = 'alert-card';

      const fecha = a.createdAt?.seconds ? new Date(a.createdAt.seconds*1000).toLocaleDateString('es-CL').toUpperCase() : '';
      const autorEmail  = (a.createdBy?.email || '').toUpperCase();
      const autorNombre = upperNameByEmail(a.createdBy?.email || '');
      const gi = a.groupInfo || null;

      const cab = (scope === 'ops') ? 'NUEVO COMENTARIO' : 'NOTIFICACIÓN';
      const tipoCoord = (scope !== 'ops')
        ? (Array.isArray(a.forCoordIds) && a.forCoordIds.length > 1 ? 'GLOBAL' : 'PERSONAL')
        : null;

      li.innerHTML = `
        <div class="alert-title">${cab}${tipoCoord ? ` · ${tipoCoord}` : ''}</div>
        <div class="meta">FECHA: ${fecha} · AUTOR: ${autorNombre} (${autorEmail})</div>
        ${gi ? `
          <div class="meta">GRUPO: ${(gi.nombre||'').toString().toUpperCase()} (${(gi.code||'').toString().toUpperCase()}) · DESTINO: ${(gi.destino||'').toString().toUpperCase()} · PROGRAMA: ${(gi.programa||'').toString().toUpperCase()}</div>
          <div class="meta">FECHA ACTIVIDAD: ${dmy(gi.fechaActividad||'')} · ACTIVIDAD: ${(gi.actividad||'').toString().toUpperCase()}</div>
        ` : ''}
        <div style="margin:.45rem 0">${(a.mensaje||'').toString().toUpperCase()}</div>
        ${mkReadersLine(a)}
        <div class="rowflex"><button class="btn ok btnRead">CONFIRMAR LECTURA</button></div>
      `;

      li.querySelector('.btnRead').onclick = async () => {
        try{
          const path = doc(db,'alertas', a.id);
          const payload = {};
          if (scope === 'ops') {
            payload[`readBy.:${(state.user.email||'').toLowerCase()}`] = serverTimestamp();
          } else {
            payload[`readBy.coord:${myCoordId}`] = serverTimestamp();
          }
          await updateDoc(path, payload);
          await window.renderGlobalAlertsV2();
        }catch(e){
          console.error(e);
          alert('NO SE PUDO CONFIRMAR.');
        }
      };

      return li;
    };

    const wrap = document.createElement('div');
    const tabs = document.createElement('div'); tabs.className = 'tabs';
    const t1 = document.createElement('div'); t1.className = 'tab active'; t1.textContent = `NO LEÍDAS (${unread.length})`;
    const t2 = document.createElement('div'); t2.className = 'tab';         t2.textContent = `LEÍDAS (${read.length})`;
    tabs.appendChild(t1); tabs.appendChild(t2); wrap.appendChild(tabs);

    const cont = document.createElement('div'); wrap.appendChild(cont);

    const renderTab = (which) => {
      cont.innerHTML = '';
      t1.classList.toggle('active', which === 'unread');
      t2.classList.toggle('active', which === 'read');
      const arr2 = (which === 'unread') ? unread : read;
      if (!arr2.length) {
        cont.innerHTML = '<div class="muted">SIN MENSAJES.</div>';
        return;
      }
      arr2.forEach(a => cont.appendChild(mkCard(a)));
    };

    t1.onclick = () => renderTab('unread');
    t2.onclick = () => renderTab('read');
    renderTab('unread');

    return { ui: wrap, unreadCount: unread.length, readCount: read.length };
  };

  // Construcción final del panel
  const head = document.createElement('div');
  head.className = 'alert-head';
  head.style.cssText = 'display:flex;align-items:center;gap:.5rem;justify-content:space-between';

  const left = document.createElement('div');
  left.innerHTML = '<h4 style="margin:0">ALERTAS</h4>';

  const right = document.createElement('div');
  if (state.is){
    const btn = document.createElement('button');
    btn.id = 'btnCreateAlert';
    btn.className = 'btn ok';
    btn.textContent = 'CREAR ALERTA';
    btn.onclick = openCreateAlertModal;
    right.appendChild(btn);
  }

  head.appendChild(left);
  head.appendChild(right);

  const area = document.createElement('div');

  const mi = renderList(paraMi, 'mi');
  const op = state.is ? renderList(ops, 'ops') : null;

  // Limpia y compone
  box.innerHTML = '';
  box.appendChild(head);

  // Sección "Para mí"
  const secMi = document.createElement('div');
  secMi.className = 'act';
  secMi.innerHTML = `<h4>PARA MÍ</h4>`;
  secMi.appendChild(mi ? mi.ui : document.createTextNode(''));
  if (!mi || (mi.unreadCount + mi.readCount) === 0){
    const empty = document.createElement('div');
    empty.className = 'muted';
    empty.textContent = 'SIN ALERTAS.';
    secMi.appendChild(empty);
  }
  area.appendChild(secMi);

  // Sección "Operaciones" (solo STAFF)
  if (state.is){
    const secOp = document.createElement('div');
    secOp.className = 'act';
    secOp.innerHTML = `<h4>OPERACIONES</h4>`;
    secOp.appendChild(op ? op.ui : document.createTextNode(''));
    if (!op || (op.unreadCount + op.readCount) === 0){
      const empty2 = document.createElement('div');
      empty2.className = 'muted';
      empty2.textContent = 'SIN MENSAJES PARA OPERACIONES.';
      secOp.appendChild(empty2);
    }
    area.appendChild(secOp);
  }

  box.appendChild(area);

  // Hook del botón (en caso de que el DOM se haya recreado)
  const btnCreate = box.querySelector('#btnCreateAlert');
  if (btnCreate) btnCreate.onclick = openCreateAlertModal;
}
/* ====== GASTOS ====== */
async function renderGastos(g, pane, paneRef){
  pane.innerHTML='';
  const form=document.createElement('div'); form.className='act';
  form.innerHTML=`
    <h4>REGISTRAR GASTO</h4>
    <div class="rowflex" style="margin:.4rem 0">
      <input id="spAsunto" type="text" placeholder="ASUNTO"/>
    </div>
    <div class="rowflex" style="margin:.4rem 0">
      <select id="spMoneda">
        <option value="CLP">CLP</option><option value="USD">USD</option><option value="BRL">BRL</option><option value="ARS">ARS</option><option value="OTRA">Otra moneda</option>
      </select>
      <input id="spValor" type="number" min="0" step="any" inputmode="decimal" placeholder="Monto original"/>
      <input id="spOtraMoneda" maxlength="3" placeholder="Código de moneda" hidden/>
      <input id="spEquivalenteClp" type="number" min="1" step="1" placeholder="Equivalente en CLP" hidden/>
            <!-- QUITAMOS capture PARA PERMITIR GALERÍA / ARCHIVOS EN CELULAR -->
            <input id="spImg" type="file" accept="image/*"/>
            <button id="spSave" class="btn ok">GUARDAR GASTO</button>
    </div>`;
  pane.appendChild(form);

  const listBox=document.createElement('div'); listBox.className='act';
  listBox.innerHTML='<h4>GASTOS DEL GRUPO</h4><div class="muted">CARGANDO…</div>';
  pane.appendChild(listBox);

  // ⛔️ Si el STAFF está en "TODOS", no consultamos subcolecciones inválidas
  if (state.is && state.viewingCoordId === '__ALL__'){
    form.style.display = 'none';
    listBox.innerHTML = '<h4>GASTOS DEL GRUPO</h4><div class="muted">SELECCIONA UN COORDINADOR EN EL SELECTOR PARA VER/REGISTRAR GASTOS.</div>';
    return 0;
  }

  const coordId = getActiveCoordIdForGastos();

  const selectorMoneda = form.querySelector('#spMoneda');
  const otraMoneda = form.querySelector('#spOtraMoneda');
  const equivalenteClp = form.querySelector('#spEquivalenteClp');
  selectorMoneda.onchange = () => {
    otraMoneda.hidden = selectorMoneda.value !== 'OTRA';
    equivalenteClp.hidden = ['CLP', 'USD'].includes(selectorMoneda.value);
    equivalenteClp.value = '';
  };
  form.querySelector('#spSave').onclick=async ()=>{
    const btn=form.querySelector('#spSave');
    try{
      const asunto=(form.querySelector('#spAsunto').value||'').trim();
      const monedaOriginal = selectorMoneda.value === 'OTRA'
        ? otraMoneda.value.trim().toUpperCase() : selectorMoneda.value;
      const convertir = !['CLP','USD'].includes(selectorMoneda.value);
      const montoOriginal = form.querySelector('#spValor').valueAsNumber;
      const moneda = convertir ? 'CLP' : monedaOriginal;
      const valor = convertir ? equivalenteClp.valueAsNumber : montoOriginal;
      if (!Number.isFinite(montoOriginal) || montoOriginal <= 0 ||
          moneda === 'CLP' && (!Number.isSafeInteger(valor) || valor <= 0) ||
          convertir && (!/^[A-Z]{3}$/.test(monedaOriginal) || ['CLP','USD'].includes(monedaOriginal))) {
        alert('Completa el monto original y, si corresponde, su moneda y el equivalente en pesos chilenos.');
        return;
      }
      const file  =form.querySelector('#spImg').files[0]||null;
      if(!asunto || !valor){ alert('ASUNTO Y VALOR OBLIGATORIOS.'); return; }

      btn.disabled=true;
      let imgUrl=null, imgPath=null;
      if(file){
        if (file.size > 10*1024*1024){ alert('LA IMAGEN SUPERA 10MB.'); btn.disabled=false; return; }
        const safe = file.name.replace(/[^a-z0-9.\-_]/gi,'_');
        const uid  = (auth.currentUser && auth.currentUser.uid) || state.user.uid;
        const path = `gastos/${uid}/${Date.now()}_${safe}`;
        const r    = sRef(storage, path);
        await uploadBytes(r, file, { contentType: file.type || 'image/jpeg' });
        imgUrl  = await getDownloadURL(r); imgPath = path;
      }

      await addDoc(collection(db,'coordinadores',coordId,'gastos'),{
        asunto, moneda, valor, imgUrl, imgPath,
        ...(convertir ? { monedaOriginal, montoOriginal } : {}),
        grupoId:g.id, numeroNegocio:g.numeroNegocio, identificador:g.identificador||null,
        grupoNombre:nombreOperativoGrupo(g), destino:g.destino||null, programa:g.programa||null,
        fechaInicio:g.fechaInicio||null, fechaFin:g.fechaFin||null,
        byUid: state.user.uid, byEmail:(state.user.email||'').toLowerCase(),
        estado: 'APROBADO',
        createdAt: serverTimestamp()
      });
      form.querySelector('#spAsunto').value=''; form.querySelector('#spValor').value=''; form.querySelector('#spImg').value='';
      equivalenteClp.value = ''; otraMoneda.value = '';
      await loadGastosList(g, listBox, coordId, paneRef);
      if (paneRef) await renderFinanzas(g, paneRef);
    }catch(e){ console.error(e); alert('NO FUE POSIBLE GUARDAR EL GASTO.'); }finally{ btn.disabled=false; }
  };

  const hits = await loadGastosList(g, listBox, coordId, paneRef);
  return hits;
}

/* ===================== FINANZAS ===================== */

function toNumber(n){ return Number(n||0); }
function fmtCL(n){ return toNumber(n).toLocaleString('es-CL'); }

/* ===== TASAS DESDE FIRESTORE: Config/Finanzas (USD como pivote) ===== */
async function loadTasasFinanzas(){
  if (state.cache.tasas && state.cache.tasas.__from==='Config/Finanzas') return state.cache.tasas;
  try{
    const snap = await getDoc(doc(db,'Config','Finanzas'));
    if (snap.exists()){
      const x = snap.data() || {};
      const perUSD = {
        USD: 1,
        CLP: Number(x.tcUSD || 945),   // CLP por USD
        BRL: Number(x.tcBRL || 5.5),   // BRL por USD
        ARS: Number(x.tcARS || 1370),  // ARS por USD
      };
      state.cache.tasas = { __from:'Config/Finanzas', perUSD };
      return state.cache.tasas;
    }
  }catch(_){}
  const perUSD = { USD:1, CLP:945, BRL:5.5, ARS:1370 };
  state.cache.tasas = { __from:'fallback', perUSD };
  return state.cache.tasas;
}

/* Conversión genérica usando USD como pivote */
async function convertirMoneda(monto, from='USD', to='CLP'){
  const { perUSD } = await loadTasasFinanzas();
  const f = String(from||'').toUpperCase();
  const t = String(to||'').toUpperCase();
  const val = Number(monto||0);
  if (!val || !perUSD[f] || !perUSD[t]) return 0;
  if (f === t) return val;
  return val * (perUSD[t] / perUSD[f]);
}

/* Atajos: de USD a otras */
const usdAPesosChilenos = (montoUSD) => convertirMoneda(montoUSD, 'USD', 'CLP');
const usdAReal          = (montoUSD) => convertirMoneda(montoUSD, 'USD', 'BRL');
const usdAPesosArg      = (montoUSD) => convertirMoneda(montoUSD, 'USD', 'ARS');

// Suma todo a CLP usando USD como pivote y tasas de Config/Finanzas
async function sumCLPByMoneda(montos, tasasOpt){
  // Si te pasaron tasas (legacy), respétalas; si no, carga desde Config/Finanzas.
  let perUSD;
  if (tasasOpt && (tasasOpt.USD || tasasOpt.CLP || tasasOpt.BRL || tasasOpt.ARS)){
    // Permite ambos formatos: perUSD o campos tc*
    if (tasasOpt.perUSD){
      perUSD = { ...tasasOpt.perUSD, USD:1 };
    } else {
      perUSD = {
        USD: 1,
        CLP: Number(tasasOpt.tcUSD || tasasOpt.CLP || 945),
        BRL: Number(tasasOpt.tcBRL || tasasOpt.BRL || 5.5),
        ARS: Number(tasasOpt.tcARS || tasasOpt.ARS || 1370),
      };
    }
  } else {
    ({ perUSD } = await loadTasasFinanzas());
  }

  const toCLP = (amount, code) => Number(amount||0) * (perUSD.CLP / perUSD[String(code||'').toUpperCase()]);
  const CLP = Number(montos.CLP||0);
  const USD = toCLP(montos.USD, 'USD'); // USD→CLP
  const BRL = toCLP(montos.BRL, 'BRL'); // BRL→CLP vía USD
  const ARS = toCLP(montos.ARS, 'ARS'); // ARS→CLP vía USD
  return { CLP, USD, BRL, ARS, CLPconv: CLP + USD + BRL + ARS };
}

// -------- ABONOS CRUD  (grupos/{gid}/finanzas_abonos) ----------

// PIN para los respaldos financieros
const FIN_SNAPSHOT_PIN = '2025';

async function loadAbonos(gid, abonosRendicion = [], desdeServidor = false){
  const confirmados = new Map(abonosRendicion.map(item => [String(item.id), item]));
  const leer = desdeServidor ? getDocsFromServer : getDocs;
  const qs = await leer(collection(db,'grupos', gid, 'finanzas_abonos'));
  const list = [];
  const cid = coordinadorCierreActual();
  qs.forEach(d => {
    const dato = d.data() || {};
    const rendicion = confirmados.get(d.id);
    if (cid ? dato.coordinadorId === cid || (!dato.coordinadorId && Boolean(rendicion)) : state.is) {
      list.push({ ...dato, id:d.id,
        ...(rendicion ? { asunto: dato.asunto || rendicion.asunto, valor: rendicion.monto ?? dato.valor } : {})
      });
      confirmados.delete(d.id);
    }
  });
  for (const item of confirmados.values()) {
    list.push({ ...item, coordinadorId: cid, valor: item.monto, soloConsulta: true });
  }
  list.sort((a,b)=> String(b.fecha||'').localeCompare(String(a.fecha||'')));
  return list;
}

async function saveAbono(gid, abono){
  if (!state.is) throw new Error('Solo el staff puede guardar abonos.');
  const cid = String(abono?.coordinadorId || coordinadorCierreActual()).trim();
  if (!cid) throw new Error('Selecciona el coordinador que recibió el abono.');
  const { id, ...raw } = abono;
  const data = Object.fromEntries(
    Object.entries(raw).filter(([, valor]) => valor !== undefined)
  );
  const abonos = collection(db, 'grupos', gid, 'finanzas_abonos');
  const ref = id ? doc(abonos, id) : doc(abonos);
  const actor = { uid: state.user.uid, email: (state.user.email || '').toLowerCase() };
  const campos = { ...data, coordinadorId: cid };

  await runTransaction(db, async tx => {
    if (id) {
      const existente = await tx.get(ref);
      if (!existente.exists()) throw new Error('El abono ya no existe.');
      const antes = existente.data();
      tx.update(ref, { ...campos, updatedAt: serverTimestamp(), updatedBy: actor });
      registrarHistorialAbono(tx, gid, ref.id, 'EDITADO', actor, antes, { ...antes, ...campos });
    } else {
      const nuevo = { ...campos, locked: true, createdBy: actor };
      tx.set(ref, { ...nuevo, createdAt: serverTimestamp() });
      registrarHistorialAbono(tx, gid, ref.id, 'CREADO', actor, null, nuevo);
    }
  });
  return ref.id;
}

function registrarHistorialAbono(tx, gid, abonoId, accion, actor, antes, despues, origen = 'PORTAL'){
  const referencia = doc(collection(db, 'grupos', gid, 'finanzas_abonos_historial'));
  tx.set(referencia, { abonoId, accion, actor, antes, despues, origen, fechaEvento: serverTimestamp() });
}

async function deleteAbono(gid, abonoId, origen = 'PORTAL'){
  if (!state.is) throw new Error('Solo el staff puede eliminar abonos.');
  const ref = doc(db, 'grupos', gid, 'finanzas_abonos', abonoId);
  const actor = { uid: state.user.uid, email: (state.user.email || '').toLowerCase() };
  return runTransaction(db, async tx => {
    const existente = await tx.get(ref);
    if (!existente.exists()) return false;
    tx.delete(ref);
    registrarHistorialAbono(tx, gid, abonoId, 'ELIMINADO', actor, existente.data(), null, origen);
    return true;
  });
}

async function abrirHistorialAbonos(gid){
  if (!state.is) return;
  const modal = document.getElementById('modalBack');
  const body = document.getElementById('modalBody');
  const panel = document.createElement('div');
  panel.style.cssText = 'max-height:65vh;overflow:auto;display:grid;gap:.6rem';
  panel.textContent = 'Cargando historial…';
  document.getElementById('modalTitle').textContent = 'HISTORIAL DE ABONOS DEL GRUPO';
  body.replaceChildren(panel);
  document.getElementById('modalClose').onclick = () => { modal.style.display = 'none'; };
  modal.style.display = 'flex';

  try {
    const [historial, abonos] = await Promise.all([
      getDocsFromServer(collection(db, 'grupos', gid, 'finanzas_abonos_historial')),
      getDocsFromServer(collection(db, 'grupos', gid, 'finanzas_abonos'))
    ]);
    const eventos = historial.docs.map(registro => registro.data());
    const instante = evento => evento.fechaEvento?.toMillis?.() ?? -Infinity;
    eventos.sort((a, b) => instante(b) - instante(a));

    const primerEventoPorAbono = new Map();
    for (const evento of eventos) primerEventoPorAbono.set(evento.abonoId, evento);
    const anteriores = new Map(abonos.docs.map(registro => [registro.id, registro.data()]));
    for (const [id, evento] of primerEventoPorAbono) {
      anteriores.set(id, evento.antes);
    }
    for (const [abonoId, datos] of anteriores) {
      if (!datos) continue;
      eventos.push({
        abonoId, accion: 'CREACIÓN REGISTRADA EN EL ABONO', actor: datos.createdBy,
        fechaEvento: datos.createdAt, despues: datos
      });
      if (datos.updatedAt) {
        eventos.push({
          abonoId, accion: 'ÚLTIMA EDICIÓN PREVIA REGISTRADA', actor: datos.updatedBy,
          fechaEvento: datos.updatedAt, despues: datos
        });
      }
    }
    eventos.sort((a, b) => instante(b) - instante(a));

    const fechaHora = new Intl.DateTimeFormat('es-CL', {
      timeZone: 'America/Santiago', dateStyle: 'short', timeStyle: 'medium'
    });
    const descripcion = abono => [
      abono.asunto || abono.detalle || abono.concepto || 'Abono',
      abono.fecha ? 'Fecha del abono ' + dmy(abono.fecha) : '',
      abono.valor == null ? '' : [abono.moneda, fmtCL(abono.valor)].filter(Boolean).join(' '),
      abono.medio,
      abono.coordinadorId && 'Recibió ' + (
        state.coordinadores.find(c => c.id === abono.coordinadorId)?.nombre || abono.coordinadorId
      ),
      abono.comentarios
    ].filter(Boolean).join(' · ');

    panel.replaceChildren();
    if (!eventos.length) panel.textContent = 'Este grupo aún no tiene historial de abonos.';
    for (const evento of eventos) {
      const tarjeta = document.createElement('article');
      tarjeta.className = 'card';
      const titulo = document.createElement('strong');
      titulo.textContent = evento.accion + (
        evento.origen === 'RESTABLECER_VIAJE' ? ' AL RESTABLECER EL VIAJE' : ''
      );
      const meta = document.createElement('div');
      meta.className = 'meta';
      meta.textContent = [
        evento.fechaEvento?.toDate ? fechaHora.format(evento.fechaEvento.toDate()) : 'Fecha sin registro',
        evento.actor?.email || evento.actor?.uid || 'Usuario sin registro',
        'ID ' + evento.abonoId
      ].join(' · ');
      tarjeta.append(titulo, meta);
      for (const [etiqueta, datos] of [['Antes', evento.antes], ['Después', evento.despues]]) {
        if (!datos) continue;
        const fila = document.createElement('div');
        fila.textContent = (evento.accion === 'EDITADO' ? etiqueta + ' · ' : '') + descripcion(datos);
        tarjeta.append(fila);
      }
      panel.append(tarjeta);
    }
  } catch (error) {
    console.error('[FIN] No se pudo cargar el historial de abonos', error);
    panel.textContent = 'No se pudo cargar el historial de abonos. Revisa los permisos e inténtalo nuevamente.';
  }
}

// ==== REEMPLAZO: SOLO APROBADOS EN EL SALDO ====
async function sumGastosPorMonedaDelGrupo(g, qNorm){
  // coordId activo (igual que en el resto de tu app)
  const meEmail = (state.user?.email||'').toLowerCase();
  const coordId = state.viewingCoordId && state.viewingCoordId !== '__ALL__'
    ? state.viewingCoordId
    : (state.coordinadores?.find(c => (c.email||'').toLowerCase() === meEmail)?.id) || state.user?.uid;

  const base = collection(db,'coordinadores', coordId,'gastos');
  const qs   = await getDocs(query(base, where('grupoId','==', g.id)));

  const out = { CLP:0, USD:0, BRL:0, ARS:0 };
  qs.forEach(d=>{
    const x = d.data() || {};
    if (x.archivado === true) return;
    // Filtro de búsqueda (si aplica)
    if (qNorm){
      const hay = norm([x.asunto,x.byEmail,x.moneda,String(x.valor||0)].join(' ')).includes(qNorm);
      if (!hay) return;
    }
    // *** SOLO APROBADOS ***
    const estado = estadoGastoParaFinanzas(x);
    if (estado !== 'APROBADO') return;

    const m = String(x.moneda||'CLP').toUpperCase();
    const v = Number(x.montoAprobado ?? x.valor ?? 0);
    if (out[m] != null) out[m] += v;
  });
  return out;
}

// -------- Summary / Cierre finanzas ----------
async function updateFinanzasSummary(gid, patch){
  const cid = coordinadorCierreActual();
  if (!cid) throw new Error('Selecciona un coordinador para guardar las finanzas.');
  await setDoc(
    doc(db,'grupos',gid,'finanzas','summary'),
    { porCoordinador:{[cid]:{ ...(patch || {}), lastUpdate:{ ts:serverTimestamp(), uid:state.user.uid, email:(state.user.email||'').toLowerCase() } }} },
    { merge:true }
  );
}

// ===== SNAPSHOTS DE FINANZAS (HISTORIAL) — NUEVO =====
// Crea una "foto" del estado del grupo en este momento:
// - Datos clave del grupo
// - Itinerario/asistencias/serviciosEstado
// - Abonos, gastos aprobados, totales y saldos
// Se guarda como documento independiente en la subcolección:
//   grupos/{gid}/finanzas_snapshots
// -------- FOTO DE FINANZAS (snapshot interno) ----------
async function crearSnapshotFinanzas(grupo, ctx){
  const payload = {
    grupoId: grupo.id,
    numeroNegocio: grupo.numeroNegocio || null,
    identificador: grupo.identificador || null,
    nombreGrupo: grupo.nombreGrupo || grupo.aliasGrupo || null,
    destino: grupo.destino || null,
    anoViaje: grupo.anoViaje || null,
    createdAt: serverTimestamp(),
    createdBy: (state.user?.email || '').toLowerCase(),
    motivo: ctx.motivo || 'snapshot_manual',
    resumen:{
      totalesAbonos: ctx.totAb || {},
      totalesGastos: ctx.totGa || {},
      saldos: ctx.saldos || {}
    },
    cierrePrevio: ctx.sumPrev || {},
    abonos: (ctx.abonos || []).filter(abonoEfectuadoPortal).map(a => ({
      id: a.id || null,
      asunto: a.asunto || '',
      moneda: String(a.moneda || 'CLP').toUpperCase(),
      valor: Number(a.valor || 0),
      medio: a.medio || '',
      fecha: a.fecha || null,
      autoCalc: !!a.autoCalc,
      locked: !!a.locked,
      estado: a.estado || '',
      confirmado: true
    })),
    gastosAprobados: (ctx.gastosAprob || []).map(x => ({
      id: x.id || null,
      proveedor: x.proveedor || '',
      actividad: x.actividad || '',
      moneda: String(x.moneda || 'CLP').toUpperCase(),
      valor: Number(x.valor || 0),
      fecha: x.fecha || null,
      estado: x.estado || ''
    }))
  };

  const col = collection(db,'grupos', grupo.id, 'finanzas_snapshots');
  const ref = await addDoc(col, payload);

  D_FIN('crearSnapshotFinanzas', {
    grupoId: grupo.id,
    snapId: ref.id,
    totAb: ctx.totAb,
    totGa: ctx.totGa,
    saldos: ctx.saldos
  });

  return ref.id;
}


// Trae las últimas fotos de finanzas de un grupo (ordenadas desc por fecha)
async function listarSnapshotsFinanzas(gid, max = 20){
  const qs = await getDocs(
    query(
      collection(db,'grupos',gid,'finanzas_snapshots'),
      orderBy('createdAt','desc'),
      limit(max)
    )
  );
  const out = [];
  qs.forEach(d => out.push({ id:d.id, ...(d.data() || {}) }));
  return out;
}

// =============== RESTABLECER VIAJE COMPLETO — HELPERS ===============
async function resetViajeCompleto(g) {
  if (!state.is || !g?.id) {
    alert('Solo STAFF puede restablecer un viaje.');
    return;
  }

  const boton = document.getElementById('btnResetInicio');
  if (boton?.disabled) return;

  const confirmado = confirm(
    'Se restablecerá este viaje a PENDIENTE.\n\n' +
    'Se borrarán la asistencia, la bitácora, sus alertas, ' +
    'todos los abonos (incluidos los confirmados), los gastos con sus comprobantes ' +
    'y el cierre financiero con sus archivos y respaldos guardados.\n\n' +
    '¿Continuar?'
  );

  if (!confirmado) return;

  if (boton) boton.disabled = true;
  showFlash('RESTABLECIENDO VIAJE…', 'warn');

  const gid = g.id;
  const grupoRef = doc(db, 'grupos', gid);
  let paso = 'Lectura del viaje';
  let borradoIniciado = false;

  try {
    const actual = await getDocFromServer(grupoRef);
    if (!actual.exists()) throw new Error('El grupo ya no existe.');
    const datos = actual.data();
    const grupoActual = {
      ...g,
      asistencias: datos.asistencias || {},
      itinerarioActual: normalizeItinerario(datos.itinerario)
    };
    const tareas = [
      ['Gastos', soloLectura => wipeGastosForGroup(gid, soloLectura)],
      ['Archivos de cierre', soloLectura => wipeFinanzasFiles(gid, soloLectura)],
      ['Abonos', soloLectura => wipeViajeCollection(gid, 'finanzas_abonos', soloLectura)],
      ['Respaldos financieros', soloLectura => wipeViajeCollection(gid, 'finanzas_snapshots', soloLectura)],
      ['Bitácora', soloLectura => wipeBitacoraFromItinerario(grupoActual, soloLectura)],
      ['Alertas de bitácora', soloLectura => wipeAlertasBitacora(gid, soloLectura)]
    ];

    for (const [nombre, tarea] of tareas) {
      paso = `Comprobación de ${nombre.toLowerCase()}`;
      await tarea(true);
    }
    paso = 'Comprobación del cierre financiero';
    await getDocFromServer(doc(db, 'grupos', gid, 'finanzas', 'summary'));

    const conteos = {};
    borradoIniciado = true;
    for (const [nombre, tarea] of tareas) {
      paso = nombre;
      conteos[nombre] = await tarea(false);
    }
    paso = 'Estado del viaje y cierre';
    await resetGroupFlags(gid);

    const detalle =
      `Gastos eliminados: ${conteos.Gastos || 0}. ` +
      `Notas eliminadas: ${conteos.Bitácora || 0}. ` +
      `Alertas eliminadas: ${conteos['Alertas de bitácora'] || 0}. ` +
      `Abonos eliminados: ${conteos.Abonos || 0}. ` +
      `Respaldos financieros eliminados: ${conteos['Respaldos financieros'] || 0}.`;

    await logHistorial(gid, 'RESTABLECER_VIAJE_COMPLETO', detalle);

    try {
      await addDoc(collection(db, 'grupos', gid, 'viajeLog'), {
        type: 'RESTABLECER_VIAJE_COMPLETO',
        text: detalle,
        meta: null,
        by: (state.user.email || '').toLowerCase(),
        byUid: state.user.uid,
        ts: serverTimestamp()
      });
    } catch (error) {
      console.error('[reset] No se pudo registrar el historial del viaje', error);
      alert('El viaje quedó restablecido, pero no se pudo registrar la entrada en su historial.');
    }

    await reloadGroupAndRender(gid);
    showFlash('VIAJE RESTABLECIDO', 'ok');
  } catch (error) {
    console.error(`[reset] ${paso}`, error);
    showFlash(borradoIniciado ? 'RESTABLECIMIENTO INCOMPLETO' : 'NO SE PUDO RESTABLECER EL VIAJE', 'warn');
    alert(`${paso}: ${error.message || error}\n\n` +
      (borradoIniciado ? 'Algunos datos pueden haberse borrado. Puedes reintentar.' : 'El restablecimiento se detuvo antes de borrar registros.'));
  } finally {
    if (boton?.isConnected) boton.disabled = false;
  }
}

async function borrarArchivoRestablecimiento(archivoRef) {
  try {
    await deleteObject(archivoRef);
  } catch (error) {
    if (error.code !== 'storage/object-not-found') throw error;
  }
}

async function wipeFinanzasFiles(grupoId, soloLectura) {
  async function borrarCarpeta(carpeta) {
    const listado = await listAll(carpeta);
    let cantidad = 0;

    for (const archivo of listado.items) {
      if (!soloLectura) await borrarArchivoRestablecimiento(archivo);
      cantidad++;
    }

    for (const subcarpeta of listado.prefixes) {
      cantidad += await borrarCarpeta(subcarpeta);
    }

    return cantidad;
  }

  const carpeta = sRef(storage, `finanzas/${grupoId}`);
  const cantidad = await borrarCarpeta(carpeta);
  if (soloLectura) return cantidad;
  const restante = await listAll(carpeta);

  if (restante.items.length || restante.prefixes.length) {
    throw new Error('Quedan archivos en la carpeta de cierre financiero.');
  }

  return cantidad;
}

async function wipeViajeCollection(grupoId, nombre, soloLectura) {
  const coleccion = collection(db, 'grupos', grupoId, nombre);
  const snapshot = await getDocsFromServer(coleccion);
  if (soloLectura) return snapshot.size;

  for (const registro of snapshot.docs) {
    if (nombre === 'finanzas_abonos') {
      await deleteAbono(grupoId, registro.id, 'RESTABLECER_VIAJE');
    } else {
      await deleteDoc(registro.ref);
    }
  }

  if (!(await getDocsFromServer(coleccion)).empty) {
    throw new Error(`Todavía quedan registros en ${nombre}.`);
  }

  return snapshot.size;
}

async function consultarGastosGrupoStaff(grupoId, leer) {
  const filtro = where('grupoId', '==', grupoId);
  try {
    const snapshot = await leer(query(collectionGroup(db, 'gastos'), filtro));
    return snapshot.docs;
  } catch (error) {
    const faltaIndice = error.code === 'failed-precondition' &&
      /index|índice/i.test(error.message || '');
    if (!faltaIndice) throw error;
  }

  // Los gastos del portal se guardan en coordinadores/{id}/gastos.
  // Consultar cada subcolección usa el índice normal de grupoId.
  const coordinadores = await leer(collection(db, 'coordinadores'));
  const gastos = [];
  const tamanioLote = 8;

  for (let inicio = 0; inicio < coordinadores.docs.length; inicio += tamanioLote) {
    const lote = coordinadores.docs.slice(inicio, inicio + tamanioLote);
    const resultados = await Promise.all(lote.map(coordinador =>
      leer(query(collection(coordinador.ref, 'gastos'), filtro))
    ));
    for (const resultado of resultados) gastos.push(...resultado.docs);
  }
  return gastos;
}

async function wipeGastosForGroup(grupoId, soloLectura) {
  const gastos = await consultarGastosGrupoStaff(grupoId, getDocsFromServer);
  if (soloLectura) return gastos.length;

  for (const gasto of gastos) {
    const ruta = gasto.data().imgPath;
    if (ruta) await borrarArchivoRestablecimiento(sRef(storage, ruta));
    await deleteDoc(gasto.ref);
  }

  if ((await consultarGastosGrupoStaff(grupoId, getDocsFromServer)).length) {
    throw new Error('Todavía quedan gastos asociados al grupo.');
  }
  return gastos.length;
}

async function wipeBitacoraFromItinerario(g, soloLectura) {
  const rutasPorFecha = new Map();

  function agregar(fecha, clave) {
    if (!fecha || !clave || clave === HIST_ACTKEY) return;

    if (!rutasPorFecha.has(fecha)) rutasPorFecha.set(fecha, new Set());
    rutasPorFecha.get(fecha).add(clave);
  }

  for (const itinerario of [g.itinerario || {}, g.itinerarioActual || {}]) {
    for (const [fecha, actividades] of Object.entries(itinerario)) {
      for (const actividad of Object.values(actividades || {})) {
        agregar(
          fecha,
          slug(
            actividad?.actKey ||
            actividad?.actividad ||
            actividad?.nombre ||
            actividad?.titulo ||
            actividad?.servicio ||
            'actividad'
          )
        );
      }
    }
  }

  // Incluye actividades retiradas del itinerario que aún tienen un registro.
  for (const [fecha, registros] of Object.entries(g.asistencias || {})) {
    for (const clave of Object.keys(registros || {})) {
      agregar(fecha, clave);
    }
  }

  let cantidad = 0;

  for (const [fecha, claves] of rutasPorFecha) {
    for (const clave of claves) {
      const ruta = collection(db, 'grupos', g.id, 'bitacora', clave, fecha);
      const snapshot = await getDocsFromServer(ruta);

      cantidad += snapshot.size;
      if (soloLectura) continue;
      for (const nota of snapshot.docs) await deleteDoc(nota.ref);

      if (!(await getDocsFromServer(ruta)).empty) {
        throw new Error(`Quedan notas de la actividad ${clave} del ${fecha}.`);
      }
    }
  }

  return cantidad;
}

async function wipeAlertasBitacora(grupoId, soloLectura) {
  const consulta = query(
    collection(db, 'alertas'),
    where('groupInfo.grupoId', '==', grupoId)
  );

  function esNotaDeActividad(documento) {
    const alerta = documento.data();
    const actividad = alerta.groupInfo?.actividad;

    return Boolean(
      actividad &&
      alerta.groupInfo?.fechaActividad &&
      String(alerta.mensaje || '').startsWith(
        `NOTA EN ${String(actividad).toUpperCase()}: `
      )
    );
  }

  const snapshot = await getDocsFromServer(consulta);
  const alertas = snapshot.docs.filter(esNotaDeActividad);
  if (soloLectura) return alertas.length;

  for (const alerta of alertas) {
    await deleteDoc(alerta.ref);
  }

  const restante = await getDocsFromServer(consulta);
  if (restante.docs.some(esNotaDeActividad)) {
    throw new Error('Todavía quedan alertas generadas por notas de bitácora.');
  }

  return alertas.length;
}

async function resetGroupFlags(grupoId) {
  const grupoRef = doc(db, 'grupos', grupoId);
  const cierreRef = doc(db, 'grupos', grupoId, 'finanzas', 'summary');

  const batch = writeBatch(db);
  batch.delete(cierreRef);
  batch.update(grupoRef, {
    asistencias: deleteField(),
    paxViajando: deleteField(),
    'viaje.inicio': deleteField(),
    'viaje.fin': deleteField(),
    'viaje.estado': 'PENDIENTE',
    viajeInicioAt: deleteField(),
    viajeFinAt: deleteField(),
    viajeInicioBy: deleteField(),
    viajeFinBy: deleteField(),
    trip: deleteField(),
    finanzasSummary: deleteField()
  });

  await batch.commit();

  const [grupo, cierre] = await Promise.all([
    getDocFromServer(grupoRef),
    getDocFromServer(cierreRef)
  ]);

  const datos = grupo.data();

  if (
    !grupo.exists() ||
    cierre.exists() ||
    datos.asistencias !== undefined ||
    datos.paxViajando !== undefined ||
    datos.viaje?.estado !== 'PENDIENTE' ||
    datos.viaje?.inicio !== undefined ||
    datos.viaje?.fin !== undefined
  ) {
    throw new Error('El servidor todavía muestra datos de asistencia o cierre.');
  }
}


// Auditoría (mantener historial)
async function logHistorial(grupoId, accion, detalle){
  try{
    await addDoc(collection(db,'grupos',grupoId,'historial'), {
      accion,
      detalle,
      by: (state.user?.email||'').toLowerCase(),
      ts: serverTimestamp()
    });
  }catch{}
}
// =============== /HELPERS RESTABLECER ===============

// Guarda el saldo y los gastos enviados como referencia para los ajustes de auditoría.
async function closeFinanzas(g, cid, baseRendicion) {
  if (!cid || cid !== coordinadorCierreActual()) {
    throw new Error('La selección de coordinador cambió. Vuelve a abrir Finanzas.');
  }
  const grupoRef = doc(db, 'grupos', g.id);
  const summaryRef = doc(db, 'grupos', g.id, 'finanzas', 'summary');
  const usuario = { uid: state.user.uid, email: (state.user.email || '').toLowerCase() };
  const avisoId = doc(collection(db, 'avisosAuditoriaRendicion')).id;
  await runTransaction(db, async tx => {
    const resumen = (await tx.get(summaryRef)).data()?.porCoordinador?.[cid] || {};
    if (resumen.closed) return;
    const { CLP, USD } = baseRendicion.devolucionEsperada;
    if (!resumen.boleta?.uploaded && !resumen.revisionDocs?.boleta?.respaldo) {
      throw new Error('Sube la boleta antes de solicitar revisión.');
    }
    if (CLP > 0 && (!resumen.transfer?.comprobanteUrl || Number(resumen.transfer.monto) !== CLP)) {
      throw new Error('Sube el comprobante por el total actualizado en pesos chilenos.');
    }
    if (USD > 0 && !resumen.cashUsd?.comprobanteUrl) {
      throw new Error('Sube una foto de los billetes antes de solicitar revisión.');
    }
    tx.set(summaryRef, { porCoordinador: { [cid]: {
      devolucionEsperada: baseRendicion.devolucionEsperada,
      baseRendicion: {
        ...baseRendicion,
        montoRespaldadoCLP: Number(resumen.transfer?.monto ?? 0),
        montoDeclaradoUSD: Number(resumen.cashUsd?.monto ?? 0)
      },
      closed: true,
      closedAt: serverTimestamp(),
      closedBy: usuario,
      avisoAuditoria: { id: avisoId, estado: 'pendiente' },
      lastUpdate: { ts: serverTimestamp(), ...usuario }
    } } }, { merge: true });
    tx.update(grupoRef, {
      'viaje.fin.rendicionOk': true,
      'viaje.fin.boletaOk': true
    });
  });
}

// ====== HELPERS FINANZAS (GASTOS APROBADOS) ======
// Devuelve SOLO gastos con estado APROBADO del grupo.
// STAFF “Todos” -> busca con collectionGroup; si hay coordinador seleccionado -> subcolección del coord.
// Coordinador -> su propia subcolección.
// ===== HELPERS FINANZAS (GASTOS APROBADOS) =====
async function loadGastosParaFinanzas(grupoId, desdeServidor = false) {
  const verTodos = !!state.is && state.viewingCoordId === '__ALL__';

  const leer = desdeServidor ? getDocsFromServer : getDocs;
  const documentos = verTodos
    ? await consultarGastosGrupoStaff(grupoId, leer)
    : (await leer(query(
      collection(db, 'coordinadores', getActiveCoordIdForGastos(), 'gastos'),
      where('grupoId', '==', grupoId)
    ))).docs;

  return documentos.filter(documento => documento.get('archivado') !== true).map(documento => ({
    ...documento.data(),
    id: documento.id
  }));
}

function estadoGastoParaFinanzas(gasto) {
  const estado = String(gasto?.estado ?? '').trim().toUpperCase();
  return ['', 'GUARDADO', 'PENDIENTE'].includes(estado) ? 'APROBADO' : estado;
}

function totalesPorMoneda(items){
  const t = { CLP:0, USD:0, BRL:0, ARS:0 };
  (items||[]).forEach(x=>{
    const m = String(x.moneda||'').toUpperCase();
    const v = Number(x.valor||0);
    if (m==='CLP') t.CLP += v;
    else if (m==='USD') t.USD += v;
    else if (m==='BRL') t.BRL += v;
    else if (m==='ARS') t.ARS += v;
  });
  return t;
}


// Misma regla que control-coordinadores-rendicion.js.
// autoCalc indica el origen del importe, no si fue confirmado.
function abonoEfectuadoPortal(abono) {
  const estado = String(abono?.estado || '').trim().toUpperCase();
  if (!abono || ['ANULADO','CANCELADO','ELIMINADO','RECHAZADO'].includes(estado)) return false;
  // Los movimientos de solo consulta vienen de ficha.abonos del backend.
  // No inferir confirmación de un documento local solo por ser manual.
  return abono.locked === true || estado === 'FINALIZADO' ||
    (abono.soloConsulta === true && abono.confirmado === true && abono.locked !== false);
}

function totalesAbonosRecibidos(abonos) {
  return totalesPorMoneda((abonos || []).filter(abonoEfectuadoPortal));
}

function requiereConversionGasto(gasto) {
  return estadoGastoParaFinanzas(gasto) !== 'RECHAZADO' &&
    !['CLP','USD'].includes(String(gasto.moneda || '').trim().toUpperCase());
}

async function renderFinanzas(g, pane){
  const cid = coordinadorCierreActual();
  const vistaTodos = state.is && !cid;
  if (!cid && !vistaTodos) {
    pane.textContent = 'Selecciona un coordinador para ver sus finanzas.';
    return 0;
  }
  pane.innerHTML='<div class="muted">CARGANDO…</div>';
  const qNorm = norm(state.groupQ||'');

  const honorariosPendientes = vistaTodos ? Promise.resolve({}) : llamarApiPerfil('myHonorariosContratoGet', {
    coordinadorId:cid,grupoId:g.id,incluirAbonos:true
  }).catch(() => ({estado:'error'}));

  const honorariosContrato = await honorariosPendientes;
  const brutoBoleta = Number(honorariosContrato.totalBruto);
  const brutoDisponible = Number.isSafeInteger(brutoBoleta) && brutoBoleta > 0;
  const detalleBruto = honorariosContrato.dias && honorariosContrato.tarifaDiaria
    ? ' · ' + fmtCL(honorariosContrato.dias) + ' días × CLP ' + fmtCL(honorariosContrato.tarifaDiaria) : '';
  const detalleRegreso = honorariosContrato.extraMedianoche
    ? ' · Incluye CLP ' + fmtCL(honorariosContrato.extraMedianoche) + ' por regreso' : '';

  // 1) Carga abonos y gastos APROBADOS (base)
  const abonos = await loadAbonos(g.id, honorariosContrato.abonosRendicion || []);
  let gastosRegistrados;

  try {
    gastosRegistrados = vistaTodos ? [] : await loadGastosParaFinanzas(g.id);
  } catch (error) {
    console.error('[FINANZAS] No se pudieron cargar los gastos', error);
    gastosRegistrados = null;
  }

  const gastosAprob = (gastosRegistrados || []).filter(
    gasto => estadoGastoParaFinanzas(gasto) === 'APROBADO'
  );

  const gastosDisponibles = !vistaTodos && Array.isArray(gastosRegistrados);
  const faltaConversion = (gastosRegistrados || []).some(requiereConversionGasto);

  D_FIN('renderFinanzas: abonos/gastos cargados', {
    grupoId: g?.id,
    abonos: abonos.length,
    gastosAprob: gastosAprob.length
  });

  // 2) Totales por moneda (sin conversión)
  const totAb = totalesAbonosRecibidos(abonos);
  const abonosSinGastos = gastosDisponibles && gastosRegistrados.length === 0
    ? ['CLP','USD'].filter(moneda => totAb[moneda] > 0)
        .map(moneda => moneda + ' ' + fmtCL(totAb[moneda])).join(' · ')
    : '';
  const totGa = totalesPorMoneda(gastosAprob.map(x=>({...x,valor:x.montoAprobado ?? x.valor})));  // {CLP,USD,BRL,ARS}

  const totGaRegistrados = totalesPorMoneda((gastosRegistrados || []).filter(gasto => estadoGastoParaFinanzas(gasto) !== 'RECHAZADO'));

  const saldosOperativos = {
    CLP: totAb.CLP - totGaRegistrados.CLP,
    USD: totAb.USD - totGaRegistrados.USD,
    BRL: totAb.BRL - totGaRegistrados.BRL,
    ARS: totAb.ARS - totGaRegistrados.ARS
  };

  // === Saldos por moneda (bolsillos internos, pero UI unificada) ===
  const saldos = {
    CLP: (totAb.CLP||0) - (totGa.CLP||0),
    USD: (totAb.USD||0) - (totGa.USD||0),
    BRL: (totAb.BRL||0) - (totGa.BRL||0),
    ARS: (totAb.ARS||0) - (totGa.ARS||0),
  };
  
  // 4) ¿Quedan gastos PENDIENTES? (bloquea cierre)
  const wrap=document.createElement('div'); wrap.style.cssText='display:grid;gap:.8rem'; pane.innerHTML=''; pane.appendChild(wrap);
  agregarBotonFondosPersonales(wrap);

  // RESUMEN
  const resum=document.createElement('div'); resum.className='act';
  resum.innerHTML = `
    <h4>RESUMEN FINANZAS</h4>
    <div class="grid-mini">
      <div class="lab">ABONOS EFECTUADOS</div>
      <div>
        CLP ${fmtCL(totAb.CLP||0)} · USD ${fmtCL(totAb.USD||0)}
      </div>
      <div class="lab">GASTOS REGISTRADOS</div>
      <div>
        CLP ${fmtCL(totGaRegistrados.CLP)} · USD ${fmtCL(totGaRegistrados.USD)}
      </div>
      <div class="lab">SALDO OPERATIVO</div>
      <div>
        CLP ${fmtCL(saldosOperativos.CLP)} · USD ${fmtCL(saldosOperativos.USD)}
      </div>
    </div>
  `;
  if (!vistaTodos && gastosRegistrados) wrap.appendChild(resum);

  // ABONOS (STAFF edita)
  const boxAb=document.createElement('div'); boxAb.className='act';
    boxAb.innerHTML = `
      <h4>ABONOS ${state.is?'<span class="muted">(STAFF PUEDE EDITAR)</span>':''}</h4>
      ${state.is ? `
        <div class="rowflex" style="margin:.4rem 0;gap:.4rem;flex-wrap:wrap">
          <button id="btnNewAbono" class="btn ok">NUEVO ABONO</button>
          <button id="btnHistorialAbonos" class="btn sec">HISTORIAL DE ABONOS</button>
        </div>` : ''}
      ${vistaTodos ? '<p class="meta">Selecciona un coordinador para ver su resumen y cierre financiero.</p>' : ''}
      <div id="abonosList" style="display:grid;gap:.4rem"></div>
    `;
    wrap.appendChild(boxAb);

  const renderAbonosList = (items)=>{
    const cont = boxAb.querySelector('#abonosList');
    cont.innerHTML = '';
    if (!items.length){
      cont.innerHTML = '<div class="muted">SIN ABONOS.</div>';
      return;
    }

    const contabilizados = items.filter(abonoEfectuadoPortal);
    const noContabilizados = items.filter(a => !abonoEfectuadoPortal(a));
    const contEfectuados = document.createElement('div');
    contEfectuados.style.cssText = 'display:grid;gap:.4rem';
    cont.appendChild(contEfectuados);
    if (!contabilizados.length) {
      contEfectuados.innerHTML = '<div class="muted">SIN ABONOS EFECTUADOS.</div>';
    }
    let contPendientes;
    if (noContabilizados.length) {
      const plegable = document.createElement('details');
      const resumen = document.createElement('summary');
      resumen.textContent = 'ABONOS NO CONTABILIZADOS (' + noContabilizados.length + ')';
      resumen.style.cursor = 'pointer';
      contPendientes = document.createElement('div');
      contPendientes.style.cssText = 'display:grid;gap:.4rem;margin-top:.4rem';
      plegable.append(resumen, contPendientes);
      cont.appendChild(plegable);
    }

    items.forEach(a=>{
      const card = document.createElement('div');
      card.className = 'card';
      const efectuado = abonoEfectuadoPortal(a);
      const estadoOrigen = String(a.estado || '').trim().toUpperCase();
      const estadoVisible = efectuado ? 'EFECTUADO' :
        (['ANULADO','CANCELADO','ELIMINADO','RECHAZADO'].includes(estadoOrigen)
          ? estadoOrigen : 'SIN CONFIRMAR EN ORIGEN');
      const editable = state.is && !a.soloConsulta;
      const nombreCoord = state.coordinadores.find(c => c.id === a.coordinadorId)?.nombre ||
        a.coordinadorId || 'Pendiente de asignación';

      card.innerHTML = `
        <div class="meta" style="display:flex;justify-content:space-between;align-items:center;gap:.5rem;flex-wrap:wrap">
          <div>
            <strong>${escapeHTMLServicio(String(a.asunto || a.detalle || a.concepto || 'Abono'))}</strong>
          </div>
        </div>
        <div class="meta"><strong>${estadoVisible}</strong></div>
        ${vistaTodos ? `<div class="meta">${efectuado ? 'RECIBIÓ' : 'DESTINATARIO'}: ${escapeHTMLServicio(nombreCoord)}</div>` : ''}
        <div class="meta">
          FECHA: ${dmy(a.fecha||'')}
        </div>
        <div class="meta">
          MONEDA/VALOR: ${escapeHTMLServicio(String(a.moneda || 'CLP').toUpperCase())} ${fmtCL(a.valor||0)}
        </div>
        <div class="meta">
          MEDIO: ${escapeHTMLServicio(String(a.medio || '—'))}
        </div>
        ${a.comentarios
          ? `<div class="meta" style="white-space:pre-wrap">${escapeHTMLServicio(String(a.comentarios || ''))}</div>`
          : ''
        }
        ${editable ? `
          <div class="rowflex" style="margin-top:.4rem;gap:.4rem;flex-wrap:wrap">
            <button class="btn sec btnEdit">EDITAR</button>
            <button class="btn warn btnDel">ELIMINAR</button>
          </div>` : ''
        }
      `;

      if (editable){
        card.querySelector('.btnEdit').onclick = () =>
          openAbonoEditor(g, a, () => renderFinanzas(g, pane));

        const eliminar = card.querySelector('.btnDel');
        eliminar.onclick = async () => {
          if (!confirm('¿Eliminar abono?')) return;
          eliminar.disabled = true;
          try {
            await deleteAbono(g.id, a.id);
          } catch (error) {
            console.error('[FIN] No se pudo eliminar el abono', error);
            alert('No se pudo eliminar el abono.');
            eliminar.disabled = false;
            return;
          }
          await renderFinanzas(g, pane);
        };
      }

      (efectuado ? contEfectuados : contPendientes).appendChild(card);
    });
  };

  if (state.is){
    boxAb.querySelector('#btnHistorialAbonos').onclick = () => abrirHistorialAbonos(g.id);
    boxAb.querySelector('#btnNewAbono').onclick = () =>
      openAbonoEditor(g, null, () => renderFinanzas(g, pane));
  }
  renderAbonosList(abonos);
  if (vistaTodos || !gastosRegistrados) {
    if (!gastosRegistrados) {
      const aviso = document.createElement('p');
      aviso.textContent = 'No se pudieron cargar los gastos del viaje.';
      wrap.appendChild(aviso);
    }
    return 0;
  }


  // GASTOS
  const paneGastos = document.createElement('div');
  // pasamos pane como 3er parámetro para poder refrescar totales al cambiar estado
  const ghits = await renderGastos(g, paneGastos, pane);
  wrap.appendChild(paneGastos);


  // CIERRE FINANCIERO
  const montoDevolucionCLP = Math.round(Math.max(0, Number(saldos.CLP || 0)));
  const montoDevolucionUSD = Math.round(Math.max(0, Number(saldos.USD || 0)) * 100) / 100;
  const cierre=document.createElement('div'); cierre.className='act';
  cierre.innerHTML=`
    <h4>CIERRE FINANCIERO</h4>
    <section aria-labelledby="tituloPasosCierreFinanciero">
      <h5 id="tituloPasosCierreFinanciero">Pasos para cerrar Finanzas</h5>
      <ol>
        ${abonosSinGastos
          ? '<li><strong>Abono recibido: ' + escapeHTMLServicio(abonosSinGastos) + '.</strong> Este viaje no tiene gastos registrados.</li>'
          : '<li><strong>Registra tus gastos.</strong> Revisa el saldo que muestra el portal.</li>'}
        <li data-paso-devolucion="CLP" hidden>
          <strong>Transfiere CLP <span data-monto-devolucion></span> y sube el comprobante.</strong>
        </li>
        <li data-paso-devolucion="USD" hidden>
          <strong>Sube una foto de los billetes por devolver.</strong>
          Saldo: USD <span data-monto-devolucion></span>. Informa el monto al subir la foto.
        </li>
        <li><strong>Emite tu boleta de honorarios en el SII y súbela al portal.</strong></li>
        <li><strong>Pulsa «Solicitar revisión».</strong> Esto cierra Finanzas y avisa por correo a Auditoría.
          Si la revisión cambia algún gasto, la diferencia se ajustará en tu pago.</li>
      </ol>
    </section>
  
    <!-- Hints de requisitos dinámicos -->
    <div id="finHints" class="meta muted" style="margin-bottom:.35rem"></div>
  
    <div class="card">
      <div class="meta"><strong>DATOS DE TRANSFERENCIA</strong></div>
      <div class="meta">CUENTA CORRIENTE N° 03398-07 · BANCO DE CHILE</div>
      <div class="meta">TURISMO RAITRAI LIMITADA · RUT 78.384.230-0</div>
      <div class="meta">aleoperaciones@raitrai.cl</div>
    </div>
  
    <!-- Devolución CLP por transferencia (se oculta si no sobra CLP) -->
    <div id="wrapTransf" style="margin:.5rem 0;gap:.5rem;align-items:center">
      <label class="meta" style="display:flex;gap:.4rem;align-items:center">
        <input id="chTransf" type="checkbox" disabled/>
        <span>TRANSFERENCIA RESPALDADA (CLP)</span>
      </label>
      <input id="upComp" type="file" accept="image/*,application/pdf"
             aria-label="Seleccionar comprobante de transferencia"/>
      <button id="btnUpComp" class="btn sec" type="button">
        SUBIR COMPROBANTE
      </button>
    </div>
  
    <!-- Devolución USD en efectivo (se oculta si no sobra USD) -->
    <div id="wrapCashUsd" class="rowflex" style="margin:.5rem 0; flex-wrap:wrap; gap:.5rem; align-items:center">
      <label class="meta" style="display:flex;gap:.4rem;align-items:center">
        <input id="chCashUsd" type="checkbox" disabled/> FOTO DE BILLETES CARGADA (USD)
      </label>
      <input id="upCash" type="file" accept="image/*" aria-label="Seleccionar foto de los billetes en dólares"/>
      <button id="btnUpCash" class="btn sec">SUBIR FOTO DE LOS BILLETES</button>
    </div>

  
    <!-- Boleta SIEMPRE obligatoria -->
    <div class="rowflex" style="margin:.5rem 0; flex-wrap:wrap; gap:.5rem; align-items:center">
      <p class="meta"><strong>${brutoDisponible
        ? 'Bruto para ingresar en el SII: CLP ' + fmtCL(brutoBoleta) + detalleBruto + detalleRegreso
        : 'Monto bruto pendiente de confirmación. Consulta a Operaciones.'}</strong></p>
      <a href="https://www.sii.cl" target="_blank" class="btn sec rtBotonSii">IR A SII.CL</a>
      <input id="upBoleta" type="file" accept="image/*,application/pdf"/>
      <button id="btnUpBoleta" class="btn sec">SUBIR BOLETA</button>
    </div>

    ${state.is ? `
    <!-- Snapshot de control de finanzas (solo STAFF) -->
    <div class="card" id="snapFinBox" style="margin-top:.75rem; border:1px dashed #999; padding:.5rem .75rem;">
      <div class="meta"><strong>FOTO DE CONTROL (SNAPSHOT) — STAFF</strong></div>
      <div id="snapFinInfo" class="meta muted" style="margin-top:.25rem;font-size:.85rem"></div>
      <label class="meta" style="display:flex;gap:.4rem;align-items:center;margin-top:.35rem">
        <input id="chSnapFin" type="checkbox"/>
        <span>Marcar para guardar una FOTO del grupo, itinerario y finanzas (requiere PIN).</span>
      </label>
      <div class="rowflex" style="margin-top:.35rem; gap:.5rem; align-items:center;">
        <button id="btnActaFin" type="button" class="btn mini">VER ACTA DE CIERRE</button>
        <span id="snapFinHint" class="meta muted" style="font-size:.8rem;"></span>
      </div>
    </div>
    ` : ''}

    <div class="rowflex" style="margin-top:.6rem">
      <button id="btnCloseFin" class="btn ok" disabled>SOLICITAR REVISIÓN</button>
    </div>
  `;
  wrap.appendChild(cierre);

  // === Estado previo guardado (summary) ===
  const sumPrev = await ensureFinanzasSummary(g.id) || {};
  function comprobanteClpValido(resumen) {
    const transferencia = resumen?.transfer;
    return !!transferencia?.comprobanteUrl && Number(transferencia.monto) === montoDevolucionCLP;
  }
  const chTransf = cierre.querySelector('#chTransf');
  const chCash   = cierre.querySelector('#chCashUsd');
  const chSnap   = cierre.querySelector('#chSnapFin');
  const snapInfo = cierre.querySelector('#snapFinInfo');
  const snapHint = cierre.querySelector('#snapFinHint');

  // Texto inicial del snapshot (si existe info previa)
  if (snapInfo){
    const cnt  = Number(sumPrev?.snapshots?.count || 0);
    const last = sumPrev?.snapshots?.lastAt || null;
    let fechaTxt = '—';
    if (last){
      try{
        const d = last.toDate ? last.toDate() : new Date(last);
        fechaTxt = d.toLocaleDateString('es-CL');
      }catch(_){}
    }
    snapInfo.textContent = cnt
      ? `FOTOS GUARDADAS: ${cnt} · Última: ${fechaTxt}`
      : 'Aún no hay fotos guardadas. Marca el casillero para tomar la primera.';
  }

  if (snapHint){
    snapHint.textContent = 'El ACTA se genera siempre desde la última FOTO guardada.';
  }

  // Inicializa checks si ya había registros subidos
  if (sumPrev?.transfer?.done && chTransf) chTransf.checked = true;
  if (sumPrev?.cashUsd?.done && chCash)   chCash.checked   = true;
  if (sumPrev?.snapshots?.active && chSnap) chSnap.checked = true;


    // === FOTO DE FINANZAS (STAFF, protegida con PIN) ===
  if (state.is){
    const snapInput  = cierre.querySelector('#finSnapshotKey');
    const snapBtn    = cierre.querySelector('#btnFinSnapshot');
    const snapStatus = cierre.querySelector('#finSnapshotStatus');

    if (snapInput && snapBtn){
      snapBtn.onclick = async ()=>{
        const pin = (snapInput.value || '').trim();

        // Usamos el mismo PIN que para desbloquear abonos
        if (pin !== FIN_SNAPSHOT_PIN){
          alert('Clave incorrecta.');
          return;
        }

        try{
          snapBtn.disabled = true;
          if (snapStatus) snapStatus.textContent = 'Guardando foto…';

          const snapId = await crearSnapshotFinanzas(g, {
            abonos,
            gastosAprob,
            totAb,
            totGa,      // 👈 aquí va totGa, NO "totGas"
            saldos,
            sumPrev,
            motivo: 'snapshot_manual'
          });

          if (snapStatus){
            snapStatus.textContent = `Foto guardada (${snapId.slice(0,6)}…)`;
          }
          showFlash('FOTO DE FINANZAS GUARDADA', 'ok');
        }catch(e){
          console.error('Error creando snapshot de finanzas', e);
          if (snapStatus) snapStatus.textContent = 'No se pudo guardar la foto.';
          alert('No se pudo guardar la FOTO de finanzas. Revisa consola.');
        }finally{
          snapBtn.disabled = false;
        }
      };
    }
  }

  // helper numérico tolerante (≈0 a 2 decimales)
  const isZero = v => Math.abs(Number(v||0)) < 0.005;

  
  // === Requisitos dinámicos ===
  function checkReady(){
    const sinPendientes = gastosDisponibles && !faltaConversion;
    const needTransfCLP = sinPendientes && montoDevolucionCLP > 0;
    const needCashUSD = sinPendientes && montoDevolucionUSD > 0;
    const devolucionCerrada = sumPrev.closed ? sumPrev.devolucionEsperada : null;
    const devoluciones = [
      ['CLP', devolucionCerrada?.CLP ?? (needTransfCLP ? montoDevolucionCLP : 0)],
      ['USD', devolucionCerrada?.USD ?? (needCashUSD ? montoDevolucionUSD : 0)]
    ];
    for (const [moneda, monto] of devoluciones) {
      const paso = cierre.querySelector(`[data-paso-devolucion="${moneda}"]`);
      paso.hidden = !(Number(monto) > 0);
      paso.querySelector('[data-monto-devolucion]').textContent = fmtCL(monto);
    }
    const brlZero       = Math.abs(saldos.BRL||0) < 0.005;
    const arsZero       = Math.abs(saldos.ARS||0) < 0.005;
  
    // Mostrar/ocultar bloques según necesidad real
    const wrapTransf = cierre.querySelector('#wrapTransf');
    const wrapCash   = cierre.querySelector('#wrapCashUsd');
    if (wrapTransf) wrapTransf.style.display = needTransfCLP ? '' : 'none';
    if (wrapCash)   wrapCash.style.display   = needCashUSD   ? '' : 'none';
  
    // Datos de transferencia: solo si hace falta CLP
    const datosTransf = cierre.querySelector('.card');
    if (datosTransf) datosTransf.style.display = needTransfCLP ? '' : 'none';
  
    // Flags previos (persistidos)
    const sumPrevOkBoleta  = !!(sumPrev?.boleta?.uploaded || sumPrev?.revisionDocs?.boleta?.respaldo);
  
    // Checks UI actuales
  
  
    // Condiciones para habilitar
    const brlOk = brlZero, arsOk = arsZero;                // BRL y ARS deben ser 0 exacto
    const boletaOk = sumPrevOkBoleta;                      // boleta subida
    const listo = sinPendientes && brlOk && arsOk && boletaOk &&
      (!needTransfCLP || comprobanteClpValido(sumPrev)) &&
      (!needCashUSD || !!sumPrev.cashUsd?.comprobanteUrl);
  
    const btn = cierre.querySelector('#btnCloseFin');
    if (btn) {
      const cerrado = sumPrev?.closed === true;

      btn.disabled = cerrado || !listo;
      btn.textContent = cerrado ? 'REVISIÓN SOLICITADA' : 'SOLICITAR REVISIÓN';
    }
  
    // Mensajes guía
    const hints = [];
    if (honorariosContrato.regresoPorVerificar) {
      hints.push('• Operaciones debe verificar el horario del vuelo de regreso.');
    }
    const anioEmision = Number(todayISO().slice(0, 4));
    const tasaRetencion = ({2025:14.5, 2026:15.25, 2027:16})[anioEmision] ?? (anioEmision >= 2028 ? 17 : null);
    if (Number.isSafeInteger(brutoBoleta) && brutoBoleta > 0 && tasaRetencion != null) {
      const retencion = Math.round(brutoBoleta * tasaRetencion / 100);
      hints.push(`• RETENCIÓN ESTIMADA (${String(tasaRetencion).replace('.', ',')}%): CLP ${fmtCL(retencion)}.`);
      hints.push(`• LÍQUIDO ESTIMADO DE HONORARIOS: CLP ${fmtCL(brutoBoleta - retencion)}.`);
    }
    if (!boletaOk) hints.push('• FALTA SUBIR BOLETA DEL SII.');
    if (honorariosContrato.abonosSinAsignar) hints.push('• HAY ABONOS POR IDENTIFICAR. EL SALDO ES PARCIAL.');
    if (!gastosDisponibles && !vistaTodos) {
      hints.push('• NO SE PUDIERON CARGAR LOS GASTOS. VUELVE A ABRIR FINANZAS.');
    }
    if (faltaConversion) hints.push('• Pide a Operaciones regularizar en CLP los gastos antiguos antes de cerrar.');
    if (!brlOk) hints.push('• Hay movimientos históricos pendientes de regularizar en BRL.');
    if (!arsOk) hints.push('• ARS DEBE QUEDAR EN 0.');
    if (sinPendientes) {
      for (const [moneda, monto, registro] of [
        ['CLP', montoDevolucionCLP, sumPrev.transfer],
        ['USD', montoDevolucionUSD, sumPrev.cashUsd]
      ]) {
        if (monto > 0) hints.push(`• SALDO A DEVOLVER: ${moneda} ${fmtCL(monto)}.`);
        if (moneda === 'CLP' && registro?.comprobanteUrl && monto > Number(registro.monto || 0)) {
          const diferencia = monto - Number(registro.monto || 0);
          hints.push(`• FALTA RESPALDAR CLP ${fmtCL(diferencia)}. SI YA TRANSFERISTE PARTE DEL SALDO, REÚNE TODOS LOS COMPROBANTES EN UN PDF.`);
        }
        if (moneda === 'CLP' ? comprobanteClpValido(sumPrev) : registro?.comprobanteUrl) {
          hints.push(`• ${moneda}: RESPALDO CARGADO · PENDIENTE DE VERIFICACIÓN POR AUDITORÍA.`);
        } else if (monto > 0) {
          hints.push(moneda === 'CLP'
            ? '• TRANSFIERE EL MONTO INDICADO Y SUBE EL COMPROBANTE POR ESE MONTO PARA ENVIAR EL CIERRE.'
            : '• SUBE UNA FOTO DE LOS BILLETES Y REGISTRA EL MONTO ANTES DE SOLICITAR REVISIÓN.');
        }
      }
    }

    const h = cierre.querySelector('#finHints');
    h.innerHTML = hints.length ? `<div class="muted">${hints.join('<br>')}</div>` : '<div class="muted">TODO LISTO PARA CERRAR.</div>';
  }

  checkReady();

  // === BLOQUEO DE CONTROLES DE CIERRE SI YA ESTÁ CERRADO (SOLO COORDINADOR) ===
  const isReadOnlyFin = !!sumPrev?.closed && !state.is;
  if (isReadOnlyFin){
    // Deshabilita todos los controles del bloque de cierre
    ['#chTransf','#upComp','#btnUpComp',
     '#chCashUsd','#upCash','#btnUpCash',
     '#upBoleta','#btnUpBoleta','#btnCloseFin',
     '#chSnapFin','#btnActaFin'
    ].forEach(sel => {
      const el = cierre.querySelector(sel);
      if (el){
        el.disabled = true;
        el.classList.add('disabled');
      }
    });

    const h = cierre.querySelector('#finHints');
    if (h){
      const estadoAviso = sumPrev.avisoAuditoria?.estado;
      h.textContent = estadoAviso === 'enviado'
        ? 'Finanzas cerradas. Se envió el aviso a Auditoría.'
        : estadoAviso
          ? 'Finanzas cerradas. El aviso a Auditoría está en proceso.'
          : 'Finanzas cerradas. Rendición enviada.';
    }
  }

  // === Snapshot de finanzas (solo STAFF, con PIN) ===
  if (state.is && chSnap){
    chSnap.addEventListener('change', async (ev)=>{
      const checked = !!ev.target.checked;

      const pin = prompt('PIN STAFF para marcar/desmarcar la FOTO de finanzas:');
      // Usamos la misma clave que para abonos bloqueados
      if (pin !== FIN_SNAPSHOT_PIN){
        alert('PIN incorrecto.');
        ev.target.checked = !checked;
        return;
      }

      if (checked){
        // Al marcar: se crea una nueva FOTO (snapshot)
        try{
          const snapId = await crearSnapshotFinanzas(g, {
            abonos,
            gastosAprob,
            totAb,
            totGa,   // 👈 OJO: aquí va totGa, NO "totGas"
            saldos,
            sumPrev,
            motivo: 'snapshot_manual'
          });

          const prevCount = Number(sumPrev?.snapshots?.count || 0);
          // Actualiza resumen en memoria
          sumPrev.snapshots = {
            ...(sumPrev.snapshots || {}),
            active: true,
            lastId: snapId,
            lastAt: todayISO(),
            count: prevCount + 1
          };

          if (snapInfo){
            snapInfo.textContent = `FOTOS GUARDADAS: ${prevCount + 1} · Última: ${dmy(todayISO())}`;
          }

          await updateFinanzasSummary(g.id, {
            snapshots: {
              active: true,
              lastId: snapId,
              lastAt: serverTimestamp(),
              count: prevCount + 1
            }
          });

          showFlash('FOTO DE FINANZAS GUARDADA (SNAPSHOT)', 'ok');
        }catch(e){
          console.error('Error creando snapshot de finanzas', e);
          alert('No se pudo guardar la FOTO de finanzas. Revisa consola.');
          ev.target.checked = false;
        }
      }else{
        // Al desmarcar: solo se baja el flag "activa", no se borran las fotos anteriores
        try{
          await updateFinanzasSummary(g.id, {
            snapshots: {
              ...(sumPrev.snapshots || {}),
              active: false
            }
          });

          if (sumPrev.snapshots) sumPrev.snapshots.active = false;

          if (snapInfo){
            const cnt = Number(sumPrev.snapshots?.count || 0);
            snapInfo.textContent = cnt
              ? `FOTOS GUARDADAS: ${cnt} · (sin FOTO activa marcada)`
              : 'Aún no hay fotos guardadas.';
          }

          showFlash('FOTO DE FINANZAS DESMARCADA (historial se mantiene)', 'warn');
        }catch(e){
          console.error('Error desmarcando snapshot de finanzas', e);
          alert('No se pudo desmarcar la FOTO de finanzas. Revisa consola.');
          ev.target.checked = true;
        }
      }
    });
  }

  // === Botón ACTA DE CIERRE: imprime usando la última FOTO ===
  if (state.is){
    const btnActa  = cierre.querySelector('#btnActaFin');
    const snapHint = cierre.querySelector('#snapFinHint');
    if (btnActa){
      btnActa.onclick = async ()=>{
        try{
          btnActa.disabled = true;
          if (snapHint) snapHint.textContent = 'Cargando última FOTO de finanzas…';

          const snaps = await listarSnapshotsFinanzas(g.id, 1);
          if (!snaps.length){
            alert('Aún no hay FOTOS de finanzas para este grupo.');
            if (snapHint) snapHint.textContent = 'SIN FOTOS DE FINANZAS.';
            return;
          }

          const snap = snaps[0];
          await preparePrintActaFinanzas(g, snap);
          window.print();

          if (snapHint){
            let fechaTxt = '';
            try{
              const d = snap.createdAt?.toDate ? snap.createdAt.toDate() : snap.createdAt;
              if (d) fechaTxt = new Date(d).toLocaleDateString('es-CL');
            }catch{}
            snapHint.textContent = fechaTxt
              ? `ACTA generada desde FOTO del ${fechaTxt}.`
              : 'ACTA generada desde última FOTO.';
          }
        }catch(e){
          console.error('Error generando ACTA de finanzas', e);
          alert('No se pudo generar el ACTA de finanzas. Revisa consola.');
          if (snapHint) snapHint.textContent = 'Error al generar ACTA.';
        }finally{
          btnActa.disabled = false;
        }
      };
    }
  }
  
  // === Handlers de subida (comprobante transferencia CLP) ===
  const upCompBtn = cierre.querySelector('#btnUpComp');
  if (upCompBtn) upCompBtn.onclick = async ()=>{
    const file = cierre.querySelector('#upComp').files[0]||null;
    if (!file){ alert('Selecciona el comprobante.'); return; }
    if (file.size > 15*1024*1024){ alert('Archivo supera 15MB.'); return; }
    const monto = montoDevolucionCLP;
    if (!gastosDisponibles || !Number.isSafeInteger(monto) || monto <= 0) {
      alert('El saldo a devolver debe estar calculado y ser mayor que cero.');
      return;
    }
    if (!confirm(`¿El respaldo acredita el total devuelto de CLP ${fmtCL(monto)}? Si hiciste varias transferencias, reúne los comprobantes en un PDF.`)) return;
    const safe = file.name.replace(/[^a-z0-9.\-_]/gi,'_');
    const path = `finanzas/${g.id}/comprobantes/${Date.now()}_${safe}`;
    const r = sRef(storage, path);
    await uploadBytes(r, file, { contentType: file.type || 'application/octet-stream' });
    const url = await getDownloadURL(r);
    await updateFinanzasSummary(g.id, { transfer:{ done:true, fecha: todayISO(), medio:'TRANSFERENCIA', comprobanteUrl:url, monto } });
    sumPrev.transfer = { done:true, fecha: todayISO(), medio:'TRANSFERENCIA', comprobanteUrl:url, monto };
    if (chTransf) chTransf.checked = true;
    checkReady();
    showFlash('COMPROBANTE SUBIDO', 'ok');
  };
  
  // === Handlers de subida (constancia efectivo USD) ===
  const upCashBtn = cierre.querySelector('#btnUpCash');
  if (upCashBtn) upCashBtn.onclick = async ()=>{
    const file = cierre.querySelector('#upCash').files[0]||null;
    if (!file || !file.type.startsWith('image/')){ alert('Selecciona una foto de los billetes.'); return; }
    if (file.size > 15*1024*1024){ alert('Archivo supera 15MB.'); return; }
    const montoInformado = prompt('Monto efectivamente devuelto (USD). Usa coma o punto decimal, sin separador de miles.',
      String(sumPrev.cashUsd?.monto ?? Math.max(0,Number(saldos.USD || 0))));
    if (montoInformado === null) return;
    const importe = montoInformado.trim().replace(',', '.');
    const monto = Number(importe);
    if (!/^\d+(?:\.\d{1,2})?$/.test(importe) || !Number.isFinite(monto) || monto <= 0) {
      alert('Ingresa un monto USD válido.'); return;
    }
    const safe = file.name.replace(/[^a-z0-9.\-_]/gi,'_');
    const path = `finanzas/${g.id}/efectivo_usd/${Date.now()}_${safe}`;
    const r = sRef(storage, path);
    await uploadBytes(r, file, { contentType: file.type || 'application/octet-stream' });
    const url = await getDownloadURL(r);
    await updateFinanzasSummary(g.id, { cashUsd:{ done:true, fecha: todayISO(), medio:'EFECTIVO_USD', comprobanteUrl:url, monto } });
    sumPrev.cashUsd = { done:true, fecha: todayISO(), medio:'EFECTIVO_USD', comprobanteUrl:url, monto };
    if (chCash) chCash.checked = true;
    checkReady();
    showFlash('FOTO DE BILLETES SUBIDA. PENDIENTE DE VERIFICACIÓN.', 'ok');
  };
  
  // === Subida de boleta (siempre obligatoria) ===
  const upBolBtn = cierre.querySelector('#btnUpBoleta');
  if (upBolBtn) upBolBtn.onclick = async ()=>{
    const file = cierre.querySelector('#upBoleta').files[0]||null;
    if (!file){ alert('Selecciona la boleta.'); return; }
    if (file.size > 15*1024*1024){ alert('Archivo supera 15MB.'); return; }
    const safe = file.name.replace(/[^a-z0-9.\-_]/gi,'_');
    const path = `finanzas/${g.id}/boletas/${Date.now()}_${safe}`;
    const r = sRef(storage, path);
    await uploadBytes(r, file, { contentType: file.type || 'application/octet-stream' });
    const url = await getDownloadURL(r);
    await updateFinanzasSummary(g.id, { boleta:{ uploaded:true, fecha: todayISO(), url } });
    sumPrev.boleta = { uploaded:true, fecha: todayISO(), url };
    checkReady();
    showFlash('BOLETA SUBIDA', 'ok');
  };
  
  // === Cerrar finanzas (bloquea edición para coordinador) ===
  const closeBtn = cierre.querySelector('#btnCloseFin');
  let enviandoRevision = false;
  if (closeBtn) closeBtn.onclick = async () => {
    if (enviandoRevision || sumPrev.closed || closeBtn.disabled) return;
    enviandoRevision = true;
    closeBtn.disabled = true;
    try {
      const [actuales, contratoActual] = await Promise.all([
        loadGastosParaFinanzas(g.id, true),
        llamarApiPerfil('myHonorariosContratoGet', {
          coordinadorId: cid, grupoId: g.id, incluirAbonos: true
        })
      ]);
      const abonosActuales = totalesAbonosRecibidos(
        await loadAbonos(g.id, contratoActual.abonosRendicion || [], true)
      );
      if (actuales.some(requiereConversionGasto)) throw new Error('Falta el equivalente en CLP de uno o más gastos.');
      const aprobados = actuales.filter(gasto => estadoGastoParaFinanzas(gasto) === 'APROBADO');
      const gastos = aprobados.map(gasto => ({
        id: gasto.id,
        moneda: String(gasto.moneda || '').toUpperCase(),
        valor: Number(gasto.montoAprobado ?? gasto.valor ?? 0)
      }));
      const totales = totalesPorMoneda(gastos);

      if (Object.keys(totGa).some(moneda =>
        totGa[moneda] !== totales[moneda] || totAb[moneda] !== abonosActuales[moneda]
      )) {
        alert('Los gastos o abonos cambiaron. Revisa el saldo actualizado antes de solicitar revisión.');
        await renderFinanzas(g, pane);
        return;
      }
      if (!isZero(saldos.BRL) || !isZero(saldos.ARS)) {
        throw new Error('BRL y ARS deben quedar en 0 para solicitar revisión.');
      }
      await closeFinanzas(g, cid, {
        devolucionEsperada: { CLP: montoDevolucionCLP, USD: montoDevolucionUSD },
        gastos,
        totalesGastos: totales,
        abonos: totAb
      });
      sumPrev.closed = true;
      showFlash('REVISIÓN SOLICITADA', 'ok');
      await renderFinanzas(g, pane);
    } catch (error) {
      console.error('[FINANZAS] Error al solicitar revisión', error);
      alert(sumPrev.closed
        ? 'La revisión quedó solicitada. Vuelve a abrir Finanzas para actualizar la vista.'
        : error.message || 'No se pudo solicitar revisión. Intenta nuevamente.');
    } finally {
      enviandoRevision = false;
      checkReady();
    }
  };

  // === BLOQUEO TOTAL DE EDICIÓN EN EL MODAL (ABONOS + GASTOS) SI YA ESTÁ CERRADO (SOLO COORDINADOR) ===
  if (isReadOnlyFin){
    // Deshabilita todos los inputs/select/textarea/button del modal de finanzas
    // (permite que los enlaces "VER" sigan funcionando)
    pane.querySelectorAll('input, select, textarea, button').forEach(el => {
      if (el.matches('[data-rt-fondos-personales]')) return;
      el.disabled = true;
      el.classList.add('disabled');
    });
  
    // Rehabilita enlaces (por si algún estilo global usa pointer-events)
    pane.querySelectorAll('a').forEach(a => a.style.pointerEvents = 'auto');
  }

  await updateFinanzasSummary(g.id, {
    totals:{
      abonos: totAb,
      gastos: totGa,
      saldos: saldos
    }
  });

  const hitsAb = qNorm ? abonos.filter(a => norm([a.asunto,a.comentarios,a.medio,String(a.valor||0)].join(' ')).includes(qNorm)).length : 0;
  return hitsAb + (ghits||0);
}

// -------- Modal editor de ABONO (STAFF) ----------
async function openAbonoEditor(g, abono, onSaved){
  if (!state.is) return;
  const isEdit = !!abono;
  const preseleccion = abono?.coordinadorId || coordinadorCierreActual();
  const elegibles = new Set(coordDocIdsOf(g));
  if (preseleccion) elegibles.add(preseleccion);
  const asignados = [...elegibles].map(id => ({
    id, nombre: state.coordinadores.find(c => c.id === id)?.nombre || id
  })).sort((a,b) => a.nombre.localeCompare(b.nombre, 'es'));
  if (!asignados.length) {
    alert('Este grupo todavía no tiene un coordinador asignado.');
    return;
  }
  const back  = document.getElementById('modalBack');
  const title = document.getElementById('modalTitle');
  const body  = document.getElementById('modalBody');

  title.textContent = (isEdit ? 'EDITAR ABONO' : 'NUEVO ABONO');

  const seed = abono || {
    asunto:'', comentarios:'', moneda:'CLP', valor:'',
    fecha: todayISO(), medio:'CTA CTE',
    autoCalc:false,
    provWhitelistHit:null,
    refActs:[]
  };

  body.innerHTML = `
    <label class="meta">COORDINADOR QUE RECIBIÓ EL ABONO
      <select id="abCoord" required ${isEdit && seed.coordinadorId ? 'disabled' : ''}>
        <option value="">Selecciona un coordinador</option>
        ${asignados.map(item => `<option value="${escapeHTMLServicio(item.id)}"${item.id === preseleccion ? ' selected' : ''}>${escapeHTMLServicio(item.nombre)}</option>`).join('')}
      </select>
    </label>
    <div class="rowflex" style="gap:.5rem;flex-wrap:wrap">
      <input id="abAsunto" type="text" placeholder="ASUNTO" value="${escapeHTMLServicio(seed.asunto || seed.detalle || seed.concepto || '')}"/>
      <select id="abMon">
        <option value="CLP"${seed.moneda==='CLP'?' selected':''}>CLP</option>
        <option value="USD"${seed.moneda==='USD'?' selected':''}>USD</option>
        <option value="BRL"${seed.moneda==='BRL'?' selected':''}>BRL</option>
        <option value="ARS"${seed.moneda==='ARS'?' selected':''}>ARS</option>
      </select>
      <input id="abVal" type="number" min="0" inputmode="numeric" placeholder="VALOR" value="${seed.valor||''}"/>
      <input id="abFec" type="date" value="${toISO(seed.fecha||todayISO())}"/>
      <input id="abMed" type="text" placeholder="MEDIO (CTA CTE / EFECTIVO / ...)" value="${escapeHTMLServicio(seed.medio || '')}"/>
    </div>
    <div class="rowflex" style="margin-top:.5rem">
      <textarea id="abCom" placeholder="COMENTARIOS" style="width:100%">${escapeHTMLServicio(seed.comentarios || '')}</textarea>
    </div>
    <div class="rowflex" style="margin-top:.6rem">
      <button id="abSave" class="btn ok">${isEdit?'GUARDAR':'CREAR'}</button>
    </div>
  `;

  body.querySelector('#abSave').onclick = async ()=>{
    const data = {
      id: seed.id,
      coordinadorId: body.querySelector('#abCoord').value,
      asunto: (body.querySelector('#abAsunto').value||'').trim(),
      comentarios: (body.querySelector('#abCom').value||'').trim(),
      moneda: (body.querySelector('#abMon').value||'CLP').toUpperCase(),
      valor: Number(body.querySelector('#abVal').value||0),
      fecha: toISO(body.querySelector('#abFec').value||todayISO()),
      medio: (body.querySelector('#abMed').value||'').trim() || 'CTA CTE',
      autoCalc: !!seed.autoCalc,
      provWhitelistHit: seed.provWhitelistHit || null,
      refActs: Array.isArray(seed.refActs)? seed.refActs : []
    };
    if (!data.asunto || !data.valor){
      alert('ASUNTO y VALOR son obligatorios.');
      return;
    }
    if (!elegibles.has(data.coordinadorId)) {
      alert('Selecciona el coordinador que recibió el abono.');
      return;
    }
    const guardar = body.querySelector('#abSave');
    guardar.disabled = true;
    try {
      const id = await saveAbono(g.id, data);
      document.getElementById('modalBack').style.display='none';
      await onSaved?.({ ...data, id });
    } catch (error) {
      console.error('[FIN] No se pudo guardar el abono', error);
      alert('No se pudo completar el guardado del abono.');
    } finally {
      guardar.disabled = false;
    }
  };

  document.getElementById('modalClose').onclick = ()=>{
    document.getElementById('modalBack').style.display='none';
  };
  back.style.display='flex';
}


async function getTasas(){
  if(state.cache.tasas) return state.cache.tasas;
  try{ const d=await getDoc(doc(db,'config','tasas')); if(d.exists()){ state.cache.tasas=d.data()||{}; return state.cache.tasas; } }catch(_){}
  state.cache.tasas={ USD:950, BRL:170, ARS:1.2 }; return state.cache.tasas;
}

// === CSS compacto para "GASTOS DEL GRUPO" (−20%) ===
function ensureGastosCompactCSS(){
  if (document.getElementById('css-gastos-compact')) return;
  const s = document.createElement('style');
  s.id = 'css-gastos-compact';
  s.textContent = `
    .table.gastos th, .table.gastos td{ padding: 6px 10px; }
    .table.gastos select{ padding: 4px 8px; font-size: .95rem; }
    .totline.gastos{ padding: 6px 10px; font-size: .95rem; }
    table.table.gastos td { white-space: normal; overflow-wrap: anywhere; }
    table.table.gastos td[data-label="ASUNTO"] { line-height: 1.35; }
    table.table.gastos select { max-width: 100%; }
    .gastos-acciones { display: inline-flex; flex-wrap: wrap; align-items: center; gap: .35rem .55rem; }
    @media (min-width: 681px) {
      table.table.gastos thead, table.table.gastos tbody { min-width: 610px; }
      table.table.gastos th:first-child, table.table.gastos td:first-child { width: 29%; }
      table.table.gastos th:nth-last-child(4), table.table.gastos td:nth-last-child(4) { width: 9%; }
      table.table.gastos th:nth-last-child(2), table.table.gastos td:nth-last-child(2) { width: 18%; }
      table.table.gastos th:last-child, table.table.gastos td:last-child { width: 17%; }
    }

  `;
  document.head.appendChild(s);
}


function abrirEditorGasto(g, coordId, gasto, paneRef) {
  const usuario = auth.currentUser;
  const correo = String(usuario?.email || '').toLowerCase();
  if (!state.is || !STAFF_EMAILS.has(correo)) return;

  const dialogo = document.createElement('dialog');
  dialogo.setAttribute('aria-label', 'Editar gasto');
  dialogo.style.width = 'min(420px, calc(100% - 2rem))';
  dialogo.innerHTML = `
    <form>
      <h3>Editar gasto</h3>
      <p><label>Asunto<br><textarea name="asunto" rows="2" required></textarea></label></p>
      <p><label>Moneda<br>
        <select name="moneda" required>
          <option value="CLP">CLP</option>
          <option value="USD">USD</option>
        </select>
      </label></p>
      <p data-conversion hidden>Ingresa el equivalente en CLP del gasto original.</p>
      <p><label>Valor<br><input name="valor" type="number" step="any" required></label></p>
      <p role="alert" hidden></p>
      <button type="button" class="btn" data-cancelar>Cancelar</button>
      <button type="submit" class="btn ok">Guardar cambios</button>
    </form>`;

  const form = dialogo.querySelector('form');
  const error = form.querySelector('[role="alert"]');
  const cancelar = form.querySelector('[data-cancelar]');
  const guardar = form.querySelector('[type="submit"]');
  form.elements.asunto.value = gasto.asunto ?? '';
  const monedaOriginal = String(gasto.moneda ?? '').toUpperCase();
  const convertir = !['CLP','USD'].includes(monedaOriginal);
  form.elements.moneda.value = convertir ? 'CLP' : monedaOriginal;
  form.elements.moneda.disabled = convertir;
  form.elements.valor.value = convertir ? '' : gasto.valor ?? '';
  form.querySelector('[data-conversion]').hidden = !convertir;

  cancelar.onclick = () => dialogo.close();
  dialogo.addEventListener('cancel', event => {
    if (guardar.disabled) event.preventDefault();
  });
  dialogo.addEventListener('close', () => dialogo.remove(), { once: true });

  form.onsubmit = async event => {
    event.preventDefault();
    error.hidden = true;
    const datos = {
      asunto: form.elements.asunto.value.trim(),
      moneda: form.elements.moneda.value,
      valor: form.elements.valor.valueAsNumber
    };

    if (!datos.asunto || !datos.moneda || !Number.isFinite(datos.valor) || !datos.valor) {
      error.textContent = 'Completa el asunto, la moneda y un valor distinto de cero.';
      error.hidden = false;
      return;
    }

    guardar.disabled = cancelar.disabled = true;
    let actualizado;
    try {
      if (auth.currentUser?.uid !== usuario.uid || !state.is) {
        throw new Error('La sesión cambió. Vuelve a abrir el gasto.');
      }

      const ref = doc(db, 'coordinadores', coordId, 'gastos', gasto.id);
      actualizado = await runTransaction(db, async tx => {
        const actual = (await tx.get(ref)).data();
        if (!actual || actual.grupoId !== g.id) {
          throw new Error('Este gasto ya no está disponible en el grupo.');
        }

        const cambios = {};
        for (const [campo, valor] of Object.entries(datos)) {
          if (valor === gasto[campo] || valor === actual[campo]) continue;
          if (actual[campo] !== gasto[campo]) {
            throw new Error('El gasto cambió mientras lo editabas. Cierra y vuelve a abrirlo.');
          }
          cambios[campo] = valor;
        }

        const campos = Object.keys(cambios);
        if (!campos.length) return false;
        if (convertir) {
          if (!Number.isSafeInteger(datos.valor) || datos.valor <= 0) throw new Error('Ingresa un equivalente positivo en CLP.');
          if (actual.moneda !== gasto.moneda || actual.valor !== gasto.valor) throw new Error('El gasto cambió. Vuelve a abrirlo.');
          cambios.monedaOriginal = monedaOriginal;
          cambios.montoOriginal = Number(actual.valor);
          if (actual.montoAprobado != null) cambios.montoAprobado = datos.valor;
        }

        tx.update(ref, {
          ...cambios,
          editadoAt: serverTimestamp(),
          editadoBy: correo,
          editadoCampos: campos
        });
        return true;
      });
    } catch (e) {
      console.error(e);
      error.textContent = e.code === 'permission-denied'
        ? 'Tu cuenta no tiene permiso para guardar estos cambios.'
        : e.message || 'No se pudo guardar el gasto.';
      error.hidden = false;
      guardar.disabled = cancelar.disabled = false;
      return;
    }

    dialogo.close();
    if (!actualizado) return;
    showFlash('GASTO ACTUALIZADO', 'ok');

    if (paneRef?.isConnected) {
      try {
        await renderFinanzas(g, paneRef);
      } catch (e) {
        console.error(e);
        showFlash('GASTO GUARDADO. VUELVE A ABRIR FINANZAS PARA ACTUALIZAR LOS SALDOS.', 'err');
      }
    }
  };

  document.body.appendChild(dialogo);
  dialogo.showModal();
}

function agregarAccionArchivoGasto(contenedor, g, coordId, gasto, paneRef, archivar) {
  const boton = document.createElement('button');
  boton.type = 'button';
  boton.className = 'btn';
  boton.textContent = archivar ? 'Archivar' : 'Restaurar';
  boton.onclick = async () => {
    const usuario = auth.currentUser;
    const correo = String(usuario?.email || '').toLowerCase();
    if (!state.is || !STAFF_EMAILS.has(correo)) return;
    if (archivar && !confirm('¿Archivar este gasto y excluirlo de los cálculos y de la revisión del portal?')) return;

    boton.disabled = true;
    try {
      const ref = doc(db, 'coordinadores', coordId, 'gastos', gasto.id);
      await runTransaction(db, async tx => {
        const actual = (await tx.get(ref)).data();
        if (!actual || actual.grupoId !== g.id) throw new Error('El gasto no está disponible en este grupo.');
        if ((actual.archivado === true) === archivar) return;
        tx.update(ref, archivar
          ? { archivado: true, archivadoAt: serverTimestamp(), archivadoBy: correo }
          : { archivado: false, restauradoAt: serverTimestamp(), restauradoBy: correo });
      });
    } catch (e) {
      console.error(e);
      showFlash('NO SE PUDO ACTUALIZAR EL GASTO', 'err');
      boton.disabled = false;
      return;
    }

    showFlash(archivar ? 'GASTO ARCHIVADO' : 'GASTO RESTAURADO', 'ok');
    if (paneRef?.isConnected) {
      try {
        await renderFinanzas(g, paneRef);
      } catch (e) {
        console.error(e);
        showFlash('CAMBIO GUARDADO. VUELVE A ABRIR FINANZAS PARA ACTUALIZAR.', 'err');
      }
    }
  };
  contenedor.appendChild(boton);
}

async function loadGastosList(g, box, coordId, paneRef){
  // leer gastos de ese coordinador (orden creación desc)
  const qs = await getDocs(
    query(collection(db,'coordinadores',coordId,'gastos'), orderBy('createdAt','desc'))
  );

  // normalizamos lista + estado por defecto
  let list = [];
  qs.forEach(d=>{
    const x = d.data() || {};
    if (x.grupoId === g.id){
      list.push({
        ...x,
        id: d.id,
        estado: estadoGastoParaFinanzas(x)
      });
    }
  });

  // filtro por buscador global
  const q = norm(state.groupQ || '');
  let hits = 0;
  if (q){
    list = list.filter(x =>
      norm([x.asunto, x.byEmail, x.moneda, String(x.valor||0)].join(' '))
        .includes(q)
    );
    hits = list.length;
  }

  const archivados = state.is ? list.filter(gasto => gasto.archivado === true) : [];
  list = list.filter(gasto => gasto.archivado !== true);

  // totales por moneda (solo para la línea TOTAL de la tabla)
  const tot = { CLP:0, USD:0, BRL:0, ARS:0 };
  for (const x of list){
    if (estadoGastoParaFinanzas(x) === 'RECHAZADO') continue;
    const m = String(x.moneda||'').toUpperCase();
    if (m && m in tot) tot[m] += Number(x.valor||0);
  }

  // header condicional: ocultar AUTOR a no-staff, pero SIEMPRE mostrar ESTADO
  box.innerHTML = '<h4>GASTOS DEL GRUPO</h4>';
  const showAutor = !!state.is;

  const table = document.createElement('table');
  table.className = 'table gastos';
  // compactado (si definiste ensureGastosCompactCSS)
  if (typeof ensureGastosCompactCSS === 'function') ensureGastosCompactCSS();

  table.innerHTML = `
    <thead>
      <tr>
        <th>ASUNTO</th>
        ${showAutor ? '<th>AUTOR</th>' : ''}
        <th>MONEDA</th>
        <th>VALOR</th>
        <th>ESTADO</th>
        <th>COMPROBANTE</th>
      </tr>
    </thead>
    <tbody></tbody>
  `;
  const tb = table.querySelector('tbody');

  // ---- FILAS ----
  list.forEach(x=>{
    const tr = document.createElement('tr');

    const tdAsu = document.createElement('td');
    tdAsu.setAttribute('data-label','ASUNTO');
    tdAsu.textContent = String(x.asunto||'').toUpperCase();

    let tdAut = null;
    if (showAutor){
      tdAut = document.createElement('td');
      tdAut.setAttribute('data-label','AUTOR');
      tdAut.textContent = String(x.byEmail||'').toUpperCase();
    }

    const tdMon = document.createElement('td');
    tdMon.setAttribute('data-label','MONEDA');
    tdMon.textContent = String(x.moneda||'').toUpperCase();

    const tdVal = document.createElement('td');
    tdVal.setAttribute('data-label','VALOR');
    tdVal.textContent = Number(x.valor||0).toLocaleString('es-CL');

    const tdEst = document.createElement('td');
    tdEst.setAttribute('data-label','ESTADO');

    if (state.is){
      const sel = document.createElement('select');
      sel.innerHTML = `
        <option value="APROBADO">APROBADO</option>
        <option value="RECHAZADO">RECHAZADO</option>
      `;
      sel.value = x.estado || 'PENDIENTE';
      sel.onchange = async ()=>{
        const nuevo = sel.value;
        try{
          await updateDoc(
            doc(db,'coordinadores', coordId, 'gastos', x.id),
            { estado: nuevo, estadoAt: serverTimestamp(), estadoBy: (state.user?.email||'').toLowerCase() }
          );
          x.estado = nuevo;
          showFlash && showFlash('ESTADO ACTUALIZADO','ok');
          // refrescar RESUMEN/SALDOS
          if (paneRef) await renderFinanzas(g, paneRef);
        }catch(e){
          console.error(e);
          showFlash && showFlash('NO SE PUDO ACTUALIZAR EL ESTADO','err');
          sel.value = x.estado || 'PENDIENTE';
        }
      };
      tdEst.appendChild(sel);
    }else{
      tdEst.textContent = String(x.estado || 'PENDIENTE').toUpperCase();
    }

    const tdComp = document.createElement('td');
    tdComp.setAttribute('data-label','COMPROBANTE');
    const acciones = document.createElement('span');
    acciones.className = 'gastos-acciones';

    if (x.imgUrl) {
      const ver = document.createElement('a');
      ver.href = x.imgUrl;
      ver.target = '_blank';
      ver.rel = 'noopener noreferrer';
      ver.textContent = 'VER';
      acciones.appendChild(ver);
    } else {
      acciones.append('—');
    }

    if (state.is) {
      const editar = document.createElement('button');
      editar.type = 'button';
      editar.className = 'btn';
      editar.textContent = 'EDITAR';
      editar.onclick = () => abrirEditorGasto(g, coordId, x, paneRef);
      acciones.appendChild(editar);
      agregarAccionArchivoGasto(acciones, g, coordId, x, paneRef, true);
    }

    tdComp.appendChild(acciones);

    tr.appendChild(tdAsu);
    if (showAutor) tr.appendChild(tdAut);
    tr.appendChild(tdMon);
    tr.appendChild(tdVal);
    tr.appendChild(tdEst);
    tr.appendChild(tdComp);
    tb.appendChild(tr);
  });

  box.appendChild(table);
  if (archivados.length) {
    const detalle = document.createElement('details');
    const titulo = document.createElement('summary');
    titulo.textContent = `Ver archivados (${archivados.length})`;
    detalle.appendChild(titulo);
    for (const gasto of archivados) {
      const fila = document.createElement('p');
      fila.className = 'gastos-acciones';
      fila.append(`${gasto.asunto || 'Gasto'} · ${gasto.moneda || ''} ${fmtCL(gasto.valor)} · ${gasto.estado}`);
      if (gasto.imgUrl) {
        const ver = document.createElement('a');
        ver.href = gasto.imgUrl;
        ver.target = '_blank';
        ver.rel = 'noopener noreferrer';
        ver.textContent = 'Ver comprobante';
        fila.appendChild(ver);
      }
      agregarAccionArchivoGasto(fila, g, coordId, gasto, paneRef, false);
      detalle.appendChild(fila);
    }
    box.appendChild(detalle);
  }

  const totDiv = document.createElement('div');
  totDiv.className = 'totline gastos';
  totDiv.textContent =
    `TOTAL — CLP: ${fmtCL(tot.CLP||0)} · USD: ${fmtCL(tot.USD||0)} · BRL: ${fmtCL(tot.BRL||0)} · ARS: ${fmtCL(tot.ARS||0)}`;
  box.appendChild(totDiv);

  return hits;
}

/* ====== IMPRIMIR VOUCHERS (STAFF) ====== */
function openPrintVouchersModal(){
  const back=document.getElementById('modalBack'); const body=document.getElementById('modalBody'); const title=document.getElementById('modalTitle');
  title.textContent='IMPRIMIR VOUCHERS (STAFF)';
  const coordOpts=[`<option value="__ALL__">TODOS</option>`].concat(state.coordinadores.map(c=>`<option value="${c.id}">${(c.nombre||'').toUpperCase()}</option>`)).join('');
  body.innerHTML=`
    <div class="rowflex"><label>COORDINADOR</label><select id="pvCoord">${coordOpts}</select></div>
    <div class="rowflex"><input type="text" id="pvDestino" placeholder="DESTINO (OPCIONAL)"/><input type="text" id="pvRango" placeholder="RANGO DD-MM-AAAA..DD-MM-AAAA (OPCIONAL)"/></div>
    <div class="rowflex"><button id="pvGo" class="btn ok">GENERAR</button></div>`;
  document.getElementById('pvGo').onclick=async ()=>{
    const coordSel=document.getElementById('pvCoord').value;
    const dest=(document.getElementById('pvDestino').value||'').trim();
    const rango=(document.getElementById('pvRango').value||'').trim();
    let list=state.grupos.slice();
    if(coordSel!=='__ALL__'){
      const emailElegido=(state.coordinadores.find(c=>c.id===coordSel)?.email || '').toLowerCase();
      list=list.filter(g=> emailsOf(g).includes(emailElegido));
    }
    if(dest) list=list.filter(g=> norm(g.destino||'').includes(norm(dest)));
    if(/^\d{2}-\d{2}-\d{4}\.\.\d{2}-\d{2}-\d{4}$/.test(rango)){ const [a,b]=rango.split('..'); const A=ymdFromDMY(a), B=ymdFromDMY(b);
      list=list.filter(g=> !( (g.fechaFin && g.fechaFin < A) || (g.fechaInicio && g.fechaInicio > B) )); }
    const html=await buildPrintableVouchers(list);
    const w=window.open('','_blank','width=900,height=700'); w.document.write(html); w.document.close(); w.focus(); w.print();
  };
  document.getElementById('modalClose').onclick=()=>{ document.getElementById('modalBack').style.display='none'; };
  back.style.display='flex';
}
async function buildPrintableVouchers(list){
  let rows='';
  for(const g of list){
    const fechas=rangoFechas(g.fechaInicio,g.fechaFin);
    for(const f of fechas){
      for(const a of (g.itinerario[f]||[])){
        const servicio=await findServicio(g.destino, a.actividad);
        const tRaw=(servicio?.voucher||'No Aplica').toString();
        const t = /electron/i.test(tRaw)?'ELECTRONICO':(/fisic/i.test(tRaw)?'FISICO':'NOAPLICA');
        if(t==='NOAPLICA') continue;
        rows += renderVoucherHTMLSync(g,f,a,null,true);
      }
    }
  }
  return `<!doctype html><html><head><meta charset="utf-8"><title>VOUCHERS</title>
<style>body{font-family:system-ui,Segoe UI,Roboto,Arial;color:#111;padding:20px}
.card{border:1px solid #999;border-radius:8px;padding:12px;margin:10px 0}
h3{margin:.2rem 0 .4rem}.meta{color:#333;font-size:14px}hr{border:0;border-top:1px dashed #999;margin:.4rem 0}</style>
</head><body><h2>VOUCHERS</h2>${rows || '<div>SIN ACTIVIDADES.</div>'}</body></html>`;
}

// RESTABLECER (STAFF): reset instantáneo en UI y purgas en background
async function staffResetInicio(grupo){
  if (!state.is){ alert('Solo el STAFF puede restablecer.'); return; }
  const ok = confirm('Esto eliminará Bitácora y Gastos del grupo. ¿Continuar?');
  if(!ok) return;

  try{
    // 1) Persistir flags mínimos (limpia inicio/fin y deja estado PENDIENTE)
    const ref = doc(db,'grupos',grupo.id);
    await updateDoc(ref, {
      paxViajando: deleteField(),
      'viaje.inicio': deleteField(),
      'viaje.fin': deleteField(),
      'viaje.estado': 'PENDIENTE',
      // legacy
      viajeInicioAt: deleteField(),
      viajeFinAt: deleteField(),
      viajeInicioBy: deleteField(),
      viajeFinBy: deleteField(),
      trip: deleteField()
    });

    // Log inmutable del restablecimiento (quedará en HISTORIAL DEL VIAJE)
   // Log inmutable (si falla, NO bloquea el flujo)
   try {
     await appendViajeLog(
       grupo.id,
       'RESTABLECER_INICIO',
       'SE RESTABLECIERON INICIO/FIN Y PAX VIAJANDO (LIMPIEZA)'
     );
   } catch (e) {
     console.warn('appendViajeLog falló (no bloquea):', e?.code || e);
   }

    // 2) Actualizar objeto en memoria (para que started = false ya mismo)
    delete grupo.paxViajando;
    if (grupo.viaje){
      delete grupo.viaje.inicio;
      delete grupo.viaje.fin;
      grupo.viaje.estado = 'PENDIENTE';
    } else {
      grupo.viaje = { estado:'PENDIENTE' };
    }
    delete grupo.viajeInicioAt; delete grupo.viajeFinAt;
    delete grupo.viajeInicioBy; delete grupo.viajeFinBy;
    delete grupo.trip;

    // 3) Reemplazar en los arrays de estado (por seguridad)
    const replaceIn = (arr)=>{
      if (!Array.isArray(arr)) return;
      const i = arr.findIndex(x => x && x.id === grupo.id);
      if (i >= 0) arr[i] = grupo;
    };
    replaceIn(state.grupos);
    replaceIn(state.ordenados);

    // 4) Re-render INMEDIATO → aparece el botón verde
    await renderOneGroup(grupo);
    window.scrollTo({ top: 0, behavior: 'smooth' });
    if (typeof showFlash === 'function') showFlash('INICIO RESTABLECIDO', 'ok');
    setTimeout(()=> document.getElementById('btnInicioViaje')?.focus?.(), 80);

    // 5) Purgas SIN bloquear la UI
    purgeBitacoraForGroup(grupo).catch(e=>console.warn('purgeBitacora', e));
    purgeGastosForGroup(grupo.id).catch(e=>console.warn('purgeGastos', e));

  }catch(e){
    console.error(e);
    alert('No se pudo restablecer el inicio del viaje.');
  }
}

// Elimina todas las notas de bitácora del rango del viaje, para cada actividad del itinerario
async function purgeBitacoraForGroup(grupo){
  try{
    const fechas = rangoFechas(grupo.fechaInicio, grupo.fechaFin);
    const map = grupo.itinerario || {};
    for (const fecha of fechas){
      const acts = Array.isArray(map[fecha]) ? map[fecha] : [];
      for (const act of acts){
        const actKey = slug(act.actividad || 'actividad');
        try{
          const coll = collection(db,'grupos',grupo.id,'bitacora',actKey,fecha);
          const qs = await getDocs(coll);
          const dels = [];
          qs.forEach(d => dels.push(deleteDoc(d.ref)));
          if (dels.length) await Promise.all(dels);
        }catch(err){ console.warn('purgeBitacora error', fecha, actKey, err); }
      }
    }
  }catch(e){ console.error('purgeBitacoraForGroup', e); }
}

// Elimina todos los gastos que apunten a este grupo en todos los coordinadores
async function purgeGastosForGroup(grupoId){
  try{
    const coords = state.coordinadores || [];
    for (const c of coords){
      try{
        const qs = await getDocs(collection(db,'coordinadores',c.id,'gastos'));
        const dels = [];
        qs.forEach(d => { const x = d.data() || {}; if (x.grupoId === grupoId) dels.push(deleteDoc(d.ref)); });
        if (dels.length) await Promise.all(dels);
      }catch(err){ console.warn('purgeGastos coord', c.id, err); }
    }
  }catch(e){ console.error('purgeGastosForGroup', e); }
}

function agregarBotonFondosPersonales(pane) {
  // Caja pertenece a la sesión autenticada, no al grupo que está en pantalla.
  // No abrir la caja de un tercero desde el selector de vista de STAFF.
  if (!pane || state.is || !auth.currentUser || pane.querySelector('[data-rt-fondos-personales]')) return;
  const boton = document.createElement('button');
  boton.type = 'button';
  boton.className = 'btn sec';
  boton.dataset.rtFondosPersonales = '1';
  boton.textContent = 'Fondos recibidos y pagos delegados';
  boton.addEventListener('click', () => {
    const dialogo = document.createElement('dialog');
    dialogo.style.cssText = 'width:min(100% - 2rem, 42rem);max-height:90dvh;overflow:auto';
    const cerrar = document.createElement('button');
    cerrar.type = 'button';
    cerrar.className = 'btn sec';
    cerrar.textContent = 'Cerrar';
    cerrar.addEventListener('click', () => dialogo.close());
    const titulo = document.createElement('h3');
    titulo.textContent = 'Fondos recibidos y pagos delegados';
    const aviso = document.createElement('p');
    aviso.className = 'muted';
    aviso.textContent = 'Esta caja es personal y está separada de la rendición del viaje.';
    const contenido = document.createElement('section');
    dialogo.append(cerrar, titulo, aviso, contenido);
    dialogo.addEventListener('close', () => dialogo.remove(), { once:true });
    document.body.append(dialogo);
    dialogo.showModal();
    void mostrarCaja({
      api: llamarApiPerfil, panel:contenido, soloPersonal:true,
      vigente: () => dialogo.open && dialogo.isConnected
    });
  });
  pane.prepend(boton);
}
