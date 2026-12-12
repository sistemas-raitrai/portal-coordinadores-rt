import { db } from './firebase-init-portal.js';
import { doc, onSnapshot, runTransaction, serverTimestamp } from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-firestore.js';

const TURNOS = { manana:'Mañana', tarde:'Tarde', noche:'Noche' };
const IDS = Object.keys(TURNOS);
const CONFIG = doc(db,'busesTurnos','bariloche_config');
const ref = (fecha,turno) => doc(db,'busesTurnos','bariloche_'+fecha+'_'+turno);
const str = x => String(x ?? '').trim();
const norm = x => str(x).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toUpperCase();
const html = x => str(x).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const min = x => /^([01]\d|2[0-3]):[0-5]\d$/.test(x||'') ? Number(x.slice(0,2))*60+Number(x.slice(3)) : NaN;
const hh = m => Number.isFinite(m)&&m>=0&&m<1440 ? String(Math.floor(m/60)).padStart(2,'0')+':'+String(m%60).padStart(2,'0') : '';
const ahora = () => new Intl.DateTimeFormat('en-GB',{timeZone:'America/Argentina/Buenos_Aires',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).format(new Date());
function hoy() {
  const p=Object.fromEntries(new Intl.DateTimeFormat('en-CA',{timeZone:'America/Argentina/Buenos_Aires',year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(new Date()).map(x=>[x.type,x.value]));
  return p.year+'-'+p.month+'-'+p.day;
}
function turnoHora(h) { const t=min(h);return t>=360&&t<720?'manana':t>=720&&t<1140?'tarde':'noche'; }
function plan(snap) {
  const x=snap.data()||{};
  return {...x,buses:Array.isArray(x.buses)?x.buses:[],movimientos:Array.isArray(x.movimientos)?x.movimientos:[],revision:Number(x.revision||0)};
}
function historial(m,accion,usuario) {
  return [...(m.historial||[]),{accion,uid:usuario.uid,autor:usuario.email||usuario.uid,fecha:new Date().toISOString()}];
}
function inicio(m) { return min(m.approachStart||m.pickup); }
function fin(m) {
  if (m.estado==='liberado' && m.releaseActual) return min(m.releaseActual);
  if (m.estado==='espera' || m.espera) return 1440;
  return m.release ? min(m.release) : 1440;
}
function conflicto(a,b) { return inicio(a)<fin(b)&&inicio(b)<fin(a); }
function numeroBus(b) { return norm(b.number); }
function todosMovimientos(planes) {
  return IDS.flatMap(turno=>planes[turno].movimientos.map(m=>({...m,turno,busNumbers:(m.busIds||[]).map(id=>planes[turno].buses.find(b=>b.id===id)?.number).filter(Boolean)})));
}
function telefono(valor) { return str(valor).replace(/[^0-9]/g,''); }
function enlaceGrupo(valor) {
  if (!valor) return '';
  const url=new URL(valor);
  if(url.protocol!=='https:'||url.hostname!=='chat.whatsapp.com'||!/^\/[A-Za-z0-9]+\/?$/.test(url.pathname)||url.username||url.password) throw new Error('Usa un enlace válido de chat.whatsapp.com.');
  return url.href;
}
function mensaje(m,b) {
  const nombres = str(m.coord).split('/').map(nombre => {
    const primero = nombre.trim().split(/\s+/)[0] || '';
    return primero.charAt(0).toLocaleUpperCase('es') + primero.slice(1).toLocaleLowerCase('es');
  }).filter(Boolean).join(' / ');
  const grupo = str(m.groupName).replace(/\s*\(\d{4}\)\s*$/, '').replace(/\s+/g, ' ');
  const numero = telefono(b.phone);
  const conductor = numero ? '@' + numero : str(b.driver);
  const disponible = m.espera && m.estado !== 'liberado'
    ? 'En espera'
    : m.releaseActual || m.release || 'Por confirmar';

  return [
    '🚌 *N.º BUS ' + b.number + '*' + (conductor ? ' ' + conductor : ''),
    '',
    '🕒 Hora de recogida: ' + (m.pickup || 'Por confirmar'),
    '👤 Coordinador: ' + (nombres || 'Por confirmar'),
    'Grupo: ' + grupo,
    '📍 *Destino: ' + str(m.activity) + '*',
    '✅ Hora esperada disponible: ' + disponible,
    m.busIds?.length > 1 ? 'Traslado compartido entre ' + m.busIds.length + ' buses.' : '',
    m.notes ? 'Indicaciones: ' + str(m.notes) : ''
  ].filter((linea, index) => index === 1 || Boolean(linea)).join('\n');
}

export async function mostrarBusesBariloche({api,destino,panel,vigente,usuario,hotelGrupo}) {
  if (!vigente()) return ()=>{};
  const root=document.createElement('div');
  root.className='cg-buses';
  root.innerHTML=`
<style>
.cg-buses{display:grid;gap:12px;min-width:0}.cg-buses *{box-sizing:border-box}
.cg-buses .bb-card,.cg-buses details{background:#fff;border:1px solid #dce0ea;border-radius:12px;padding:12px;min-width:0}
.cg-buses .bb-row{display:flex;gap:8px;align-items:center;flex-wrap:wrap;justify-content:space-between}
.cg-buses h3,.cg-buses h4,.cg-buses p{margin:0 0 7px}.cg-buses small{color:#626a7d}
.cg-buses .bb-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}
.cg-buses label{display:grid;gap:4px;font-size:.8rem;font-weight:650;min-width:0}
.cg-buses input,.cg-buses select,.cg-buses textarea{width:100%;min-width:0;padding:9px;border-radius:8px;border:1px solid #cbd1df;background:#fff;color:#25264a}
.cg-buses button{padding:9px 12px;border-radius:9px;cursor:pointer}
.cg-buses .bb-main{background:#25264a;color:#fff;border:0}
.cg-buses .bb-wide{grid-column:1/-1}.cg-buses summary{cursor:pointer;font-weight:700;color:#25264a}
.cg-buses .bb-tag{font-size:.76rem;border-radius:20px;padding:5px 9px;font-weight:700;background:#e6eefb;color:#405283}
.cg-buses .bb-free{background:#e6f5ea;color:#216d45}.cg-buses .bb-busy{background:#fff0d2;color:#8a5b0b}
.cg-buses .bb-alert{color:#a32323;font-size:.85rem;white-space:pre-wrap}.cg-buses .bb-muted{color:#60687a;font-size:.85rem}
.cg-buses dialog{width:min(94vw,520px);max-height:90vh;overflow:auto;border:0;border-radius:14px;padding:16px;color:#25264a}
.cg-buses dialog::backdrop{background:#25264a88}.cg-buses .bb-list{display:grid;gap:10px}.cg-buses .bb-order{white-space:pre-wrap;font-size:.85rem;background:#f5f6fb;padding:10px;border-radius:9px}
.cg-buses .bb-service{border-top:1px solid #e3e5ed;margin-top:9px;padding-top:9px}.cg-buses button:disabled{opacity:.5}
</style>
<div class="bb-card bb-grid">
<label class="bb-wide">Fecha<input type="date" data-id="fecha"></label>
<div class="bb-row bb-wide" data-id="turnos"><button data-turno="manana">Mañana</button><button data-turno="tarde">Tarde</button><button data-turno="noche">Noche</button></div>
<div class="bb-wide bb-muted" data-id="estado" role="status"></div>
</div>
<details data-id="config"><summary>Configurar buses y WhatsApp</summary>
<form data-id="busForm" class="bb-grid" style="margin-top:12px">
<label>N.º bus<input data-id="numero" required maxlength="30"></label><label>Conductor<input data-id="conductor" required maxlength="100"></label>
<label>Capacidad<input data-id="capacidad" type="number" min="1" max="300" required></label><label>WhatsApp (cód. país)<input data-id="telefono" type="tel" placeholder="549..."></label>
<label class="bb-wide">Enlace grupo WhatsApp<input data-id="enlace" type="url" placeholder="https://chat.whatsapp.com/..."></label>
<button class="bb-main bb-wide">Guardar bus</button><button type="button" data-id="cancelBus" hidden class="bb-wide">Cancelar edición</button>
</form><div data-id="busList" class="bb-list" style="margin-top:12px"></div></details>
<div data-id="cards" class="bb-list"></div>
<dialog data-id="dialog"><form data-id="assign" class="bb-grid">
<div class="bb-wide bb-row"><h3 data-id="title"></h3><button type="button" data-id="close">Cerrar</button></div>
<details class="bb-wide"><summary>Agregar otro bus (opcional)</summary><div data-id="extraBuses" class="bb-list"></div></details>
<label class="bb-wide">Coordinador / grupo<select data-id="grupo" required></select></label>
<label class="bb-wide">Actividad<select data-id="actividad"></select></label>
<label class="bb-wide">Destino personalizado (opcional)<input data-id="manual"></label>
<label>Inicio actividad<input data-id="inicio" type="time" required></label>
<label>Origen / recogida<input data-id="origen" required list="bb-lugares"></label><datalist id="bb-lugares" data-id="lugares"></datalist>
<label>Minutos para ir a buscar<input data-id="acercamiento" type="number" min="0" max="240" value="20" required></label>
<label>Minutos de traslado<input data-id="duracion" type="number" min="1" max="240" value="25" required></label>
<label>Margen antes de actividad<input data-id="margen" type="number" min="0" max="60" value="5" required></label>
<label>Minutos hasta quedar libre<input data-id="liberacion" type="number" min="0" max="240" value="10" required></label>
<label class="bb-wide" style="display:flex;align-items:center"><input type="checkbox" data-id="espera" style="width:auto"> Esperar al grupo hasta liberación manual</label>
<label class="bb-wide">Indicaciones<textarea data-id="indicaciones" rows="2"></textarea></label>
<div class="bb-wide bb-order" data-id="calculo"></div><div class="bb-wide bb-alert" data-id="error"></div>
<button class="bb-main bb-wide" data-id="confirm">Asignar y preparar WhatsApp</button>
</form></dialog>
<dialog data-id="orden"><div class="bb-row"><h3>Orden de traslado</h3><button type="button" data-id="closeOrder">Cerrar</button></div><pre class="bb-order" data-id="texto"></pre><div class="bb-row"><button type="button" data-id="copiar">Copiar texto</button><button type="button" data-id="abrirWA" class="bb-main">Abrir WhatsApp</button></div><p class="bb-muted" data-id="waStatus"></p></dialog>`;
  panel.replaceChildren(root);
  const $=id=>root.querySelector('[data-id="'+id+'"]');
  let fecha=hoy(),turno=turnoHora(ahora()),planes={},config=[],grupos=[],stops=[],configStop,clock,load=0,busy=false,ready=false,editBus='',selectedBus=null,editMove=null,order=null,loadedTurns=new Set(),configLoaded=false,groupsLoaded=false;
  const alive=()=>vigente()&&root.isConnected;
  const status=x=>{if(alive())$('estado').textContent=x;};
  const setBusy=x=>{busy=x;root.querySelectorAll('form button').forEach(b=>b.disabled=x);};
  const roster=()=> {
    const map=new Map(config.map(b=>[numeroBus(b),b]));
    for(const t of IDS.filter(t=>t!==turno)) for(const b of planes[t]?.buses||[]) if(!map.has(numeroBus(b)))map.set(numeroBus(b),b);
    for(const b of planes[turno]?.buses||[])map.set(numeroBus(b),{...map.get(numeroBus(b)),...b});
    return [...map.values()].sort((a,b)=>String(a.number).localeCompare(String(b.number),'es',{numeric:true}));
  };
  const serviceList=()=>IDS.every(t=>planes[t])?todosMovimientos(planes):[];
  const matching=(b,m)=>m.busNumbers.some(n=>norm(n)===numeroBus(b));
  function busSituacion(b) {
    const ms=serviceList().filter(m=>matching(b,m)).sort((a,b)=>inicio(a)-inicio(b));
    const now=fecha===hoy()?min(ahora()):fecha<hoy()?1440:0;
    const active=ms.find(m=>inicio(m)<=now&&now<fin(m));
    const last=ms.filter(m=>fin(m)<=now).at(-1);
    const next=ms.find(m=>inicio(m)>now);
    const place=active?(active.estado==='llegado'||active.estado==='espera'?active.activity:'En servicio · '+active.activity):last?.activity?(last.estado==='liberado'||last.arrivalActual?'Última ubicación: ':'Ubicación estimada: ')+last.activity:'Ubicación sin confirmar';
    return {ms,active,last,next,place,now};
  }
  function render() {
    if(!alive())return;
    ready=configLoaded&&groupsLoaded&&loadedTurns.size===3;
    $('turnos').querySelectorAll('button').forEach(b=>{b.classList.toggle('bb-main',b.dataset.turno===turno);b.disabled=busy;});
    $('busList').innerHTML=roster().map(b=>'<div class="bb-row"><span><b>Bus '+html(b.number)+'</b> · '+html(b.driver)+' · '+html(b.capacity)+' pax</span><button type="button" data-bus-edit="'+html(b.number)+'">Editar</button><button type="button" data-bus-remove="'+html(b.number)+'">Quitar</button></div>').join('')||'<p class="bb-muted">Registra el primer bus.</p>';
    $('cards').innerHTML=roster().map(b=>{
      const s=busSituacion(b);
      const current=s.active;
      const text=current?'Ocupado'+(fin(current)<1440?' hasta aprox. '+hh(fin(current)):' · en espera'):s.next?'Libre · próximo '+(s.next.approachStart||s.next.pickup):'Disponible';
      const clash=s.ms.some((m,i)=>s.ms.slice(i+1).some(n=>conflicto(m,n)));
      const services=s.ms.filter(m=>m.turno===turno||m===current);
      return '<article class="bb-card"><div class="bb-row"><h3>🚌 '+html(b.number)+' · '+html(b.driver)+'</h3><span class="bb-tag '+(current?'bb-busy':'bb-free')+'">'+html(text)+'</span></div>'+
        (clash?'<p class="bb-alert">Revisar cruce de horarios.</p>':'')+'<p class="bb-muted">'+html(s.place)+' · '+html(b.capacity)+' asientos</p>'+
        '<button class="bb-main" type="button" data-assign="'+html(b.number)+'" '+(!ready||busy?'disabled':'')+'>Asignar traslado</button>'+
        services.map(m=>'<div class="bb-service"><div class="bb-row"><b>'+html(m.pickup)+' · '+html(m.coord)+'</b><small>'+html(m.estado||'programado')+'</small></div><p>'+html(m.origin)+' → '+html(m.activity)+'</p><small>'+(m.espera?'Espera hasta liberar':'Libre: '+html(m.releaseActual||m.release||'Por confirmar'))+'</small>'+
        '<div class="bb-row"><button type="button" data-act="orden" data-id-m="'+html(m.id)+'" data-t="'+m.turno+'" data-b="'+html(b.number)+'">WhatsApp</button>'+
        '<button type="button" data-act="editar" data-id-m="'+html(m.id)+'" data-t="'+m.turno+'" data-b="'+html(b.number)+'">Editar</button>'+
        (fecha===hoy()&&m.estado!=='liberado'?'<button type="button" data-act="llegado" data-id-m="'+html(m.id)+'" data-t="'+m.turno+'">Llegó</button><button type="button" data-act="liberado" data-id-m="'+html(m.id)+'" data-t="'+m.turno+'">Liberar</button>':'')+
        '</div><details><summary>Historial</summary>'+ (m.historial||[]).map(e=>'<p class="bb-muted">'+html(e.accion)+' · '+html(e.fecha)+' · '+html(e.autor||e.uid)+'</p>').join('')+'</details></div>').join('')+'</article>';
    }).join('')||'<p class="bb-muted">Configura los buses para comenzar.</p>';
  }
  async function cargar() {
    const req=++load;
    stops.forEach(fn=>fn());stops=[];
    planes={};loadedTurns=new Set();groupsLoaded=false;grupos=[];ready=false;
    status('Cargando planificación y agenda…');render();
    for(const t of IDS) stops.push(onSnapshot(ref(fecha,t),snap=>{
      if(!alive()||req!==load)return;
      planes[t]=plan(snap);loadedTurns.add(t);render();
      if(ready)status('Planificación compartida · actualizada');
    },err=>{if(alive()&&req===load){loadedTurns.delete(t);ready=false;render();status('No se pudo leer buses: '+err.message);}}));
    try {
      const r=await api('generalHoy',{destino,fecha,fechaHasta:fecha,incluirDesgloseProgramado:true,incluirPresencia:true});
      if(!alive()||req!==load)return;
      grupos=(r.grupos||[]).filter(g=>g.diasPresente?.includes(fecha)||g.actividades?.some(a=>!a.fecha||a.fecha===fecha)).map(g=>({
        id:g.id,name:g.nombre,coord:g.coordinadores?.join(' / ')||'Sin coordinador',
        pax:Number(g.paxGrupo?.total??g.pax??g.actividades?.find(a=>a.pax!=null)?.pax??0),hotel:hotelGrupo?.(g,fecha)||'',
        acts:(g.actividades||[]).filter(a=>!a.fecha||a.fecha===fecha).map((a,i)=>({id:str(i),name:a.nombre,location:a.lugar||'',hour:a.hora?String(a.hora).padStart(5,'0'):'' ,pax:Number(a.pax??g.paxGrupo?.total??g.pax??0)}))
      }));
      groupsLoaded=true;render();if(ready)status('Planificación compartida · actualizada');
    }catch(err){if(alive()&&req===load)status('No se pudo cargar agenda: '+err.message);}
  }
  // Se leen y escriben los tres turnos en una misma transacción, con comparación por número de bus.
  async function mutate(fn) {
    if(!alive()||!ready||busy)throw new Error('La planificación aún no está disponible.');
    const day=fecha;
    setBusy(true);
    try{
      await runTransaction(db,async tx=>{
        const snaps=await Promise.all([tx.get(CONFIG),...IDS.map(t=>tx.get(ref(day,t)))]);
        const cfg=snaps[0].data()||{}, current=Object.fromEntries(IDS.map((t,i)=>[t,plan(snaps[i+1])]));
        const changed=fn(current,Array.isArray(cfg.buses)?cfg.buses:[]);
        if(!alive()||fecha!==day)throw new Error('La vista cambió.');
        if(changed.config)tx.set(CONFIG,{destino:'BARILOCHE',buses:changed.config,updatedAt:serverTimestamp(),updatedBy:usuario.uid});
        for(const t of changed.turns) {
          const p=current[t];
          tx.set(ref(day,t),{...p,fecha:day,destino:'BARILOCHE',turno:t,revision:p.revision+1,updatedAt:serverTimestamp(),updatedBy:usuario.uid});
        }
      });
    }finally{setBusy(false);render();}
  }
  function resetConfig(){editBus='';$('busForm').reset();$('cancelBus').hidden=true;}
  $('busForm').onsubmit=async e=>{
    e.preventDefault();
    try{
      const number=str($('numero').value),driver=str($('conductor').value),capacity=Number($('capacidad').value),phone=telefono($('telefono').value),groupUrl=enlaceGrupo(str($('enlace').value));
      if(!number||!driver||!Number.isInteger(capacity)||capacity<1)throw new Error('Completa número, conductor y capacidad.');
      if(phone&&(phone.length<8||phone.length>15))throw new Error('Incluye el código de país y el número de WhatsApp.');
      const b={id:crypto.randomUUID(),number,driver,capacity,phone,groupUrl};
      const original=editBus||number;
      if(editBus&&norm(editBus)!==norm(number))throw new Error('El número del bus identifica sus movimientos; conserva el número.');
      await mutate((p,cfg)=>{
        const old=cfg.find(x=>norm(x.number)===norm(original));
        if(old)b.id=old.id;
        const next=cfg.filter(x=>norm(x.number)!==norm(original)).concat(b);
        for(const t of IDS){
          const exists=p[t].buses.find(x=>norm(x.number)===norm(original));
          if(exists)Object.assign(exists,{...b,id:exists.id});
          else p[t].buses.push({...b});
        }
        return {config:next,turns:IDS};
      });
      resetConfig();status('Bus guardado.');
    }catch(err){status(err.message);}
  };
  $('cancelBus').onclick=resetConfig;
  function options(el,values,label='Seleccionar'){el.replaceChildren(new Option(label,''),...values.map(x=>new Option(x.label,x.value)));}
  function actSelected(){return grupos.find(g=>g.id===$('grupo').value)?.acts.find(a=>a.id===$('actividad').value);}
  function updateActivities(){
    const g=grupos.find(x=>x.id===$('grupo').value);
    options($('actividad'),(g?.acts||[]).map(a=>({label:[a.hour,a.name].filter(Boolean).join(' · '),value:a.id})),'Otra actividad / regreso');
    const a=g?.acts.find(x=>x.hour&&min(x.hour)>=min(ahora()))||g?.acts[0];
    if(a)$('actividad').value=a.id;
    $('origen').value=g?.hotel&&g.hotel!=='—'?g.hotel:'';
    updateActivity();
  }
  function updateActivity(){
    const a=actSelected(),g=grupos.find(x=>x.id===$('grupo').value);
    if(a){
      $('inicio').value=a.hour;$('manual').value='';
      const earlier=g.acts.filter(x=>x.id!==a.id&&x.hour&&min(x.hour)<min(a.hour)).sort((x,y)=>min(x.hour)-min(y.hour)).at(-1);
      $('origen').value=earlier?.name||g.hotel||'';
      const previous=selectedBus&&serviceList().filter(m=>matching(selectedBus,m)&&fin(m)<=min(a.hour)).sort((x,y)=>fin(x)-fin(y)).at(-1);
      $('acercamiento').value=previous&&norm(previous.activity)===norm($('origen').value)?0:20;
    }
    calculate();
  }
  function selectedFleet(){
    const extra=Array.from($('extraBuses').querySelectorAll('input:checked')).map(el=>roster().find(b=>norm(b.number)===norm(el.value))).filter(Boolean);
    return [selectedBus,...extra].filter(Boolean);
  }
  function calculate(){
    const act=actSelected(),g=grupos.find(x=>x.id===$('grupo').value);
    const start=min($('inicio').value),travel=Number($('duracion').value),margin=Number($('margen').value),approach=Number($('acercamiento').value),after=Number($('liberacion').value);
    const pickup=start-travel-margin,leave=pickup-approach,arrival=start-margin,release=start+after;
    const waiting=$('espera').checked;
    const pax=act?.pax??g?.pax??0;
    $('calculo').textContent='Salir hacia recogida: '+(hh(leave)||'—')+'\nRecoger: '+(hh(pickup)||'—')+'\nLlegar: '+(hh(arrival)||'—')+'\nDisponible: '+(waiting?'En espera':hh(release)||'—')+'\n'+pax+' pasajeros';
    let error='';
    const capacity=selectedFleet().reduce((n,b)=>n+Number(b.capacity||0),0);
    if(g&&pax>capacity)error='Capacidad insuficiente: '+pax+' pax / '+capacity+' asientos. Selecciona otro bus.';
    else if(g&&pax<=0)error='Cantidad de pasajeros sin informar.';
    else if(!hh(leave)||!hh(pickup)||!hh(arrival)||(!waiting&&!hh(release)))error='Revisa los horarios. El servicio debe quedar dentro de la fecha seleccionada.';
    else if(fecha===hoy()&&!editMove&&leave<min(ahora()))error='La salida hacia la recogida ya pasó. Ajusta los tiempos o actividad.';
    $('error').textContent=error;
    return {g,act,pax,start,pickup,leave,arrival,release,waiting,error};
  }
  function openAssign(b,m=null){
    selectedBus=b;editMove=m;
    $('assign').reset();
    $('title').textContent='Bus '+b.number+' · '+b.driver;
    const existingNumbers=m?(planes[m.turno]?.buses||[]).filter(v=>m.busIds.includes(v.id)).map(numeroBus):[];
    $('extraBuses').innerHTML=roster().filter(v=>numeroBus(v)!==numeroBus(b)).map(v=>'<label style="display:flex;align-items:center;gap:7px"><input type="checkbox" style="width:auto" value="'+html(v.number)+'" '+(existingNumbers.includes(numeroBus(v))?'checked':'')+'>Bus '+html(v.number)+' · '+html(v.driver)+' · '+html(v.capacity)+' pax</label>').join('');
    $('extraBuses').closest('details').open=existingNumbers.length>1;
    options($('grupo'),grupos.map(g=>({value:g.id,label:g.coord+' · '+g.name+' · '+g.pax+' pax'})));
    $('lugares').replaceChildren(...[...new Set(grupos.flatMap(g=>[g.hotel,...g.acts.flatMap(a=>[a.name,a.location])]).filter(Boolean))].map(v=>new Option(v)));
    if(m){$('grupo').value=m.groupId;updateActivities();const a=grupos.find(g=>g.id===m.groupId)?.acts.find(a=>a.name===m.activity&&a.hour===m.activityTime);$('actividad').value=a?.id||'';$('manual').value=a?'':m.activity;$('inicio').value=m.activityTime||'';$('origen').value=m.origin;$('acercamiento').value=m.approachMin??20;$('duracion').value=m.travelMin??25;$('margen').value=m.marginMin??5;$('liberacion').value=m.releaseMin??10;$('espera').checked=!!m.espera;$('indicaciones').value=m.notes||'';}
    else {$('actividad').replaceChildren(new Option('Selecciona al coordinador',''));$('calculo').textContent='';}
    calculate();$('dialog').showModal();
  }
  $('grupo').onchange=updateActivities;$('actividad').onchange=updateActivity;$('assign').addEventListener('input',calculate);
  $('close').onclick=()=>$('dialog').close();
  $('assign').onsubmit=async e=>{
    e.preventDefault();const x=calculate();
    if(x.error)return;
    const g=x.g,b=selectedBus,fleet=selectedFleet(),activity=str($('manual').value)||x.act?.name;
    if(!g||!activity)return $('error').textContent='Selecciona el grupo y el destino.';
    const origin=str($('origen').value);
    if(!origin)return;
    const target=editMove?.turno||turnoHora(hh(x.pickup));
    const id=editMove?.id||crypto.randomUUID();
    const m={id,busIds:[],groupId:g.id,coord:g.coord,groupName:g.name,pax:x.pax,origin,activity,activityId:x.act?.id||'',activityTime:hh(x.start),pickup:hh(x.pickup),approachStart:hh(x.leave),arrival:hh(x.arrival),release:x.waiting?'':hh(x.release),espera:x.waiting,approachMin:Number($('acercamiento').value),travelMin:Number($('duracion').value),marginMin:Number($('margen').value),releaseMin:Number($('liberacion').value),notes:str($('indicaciones').value),next:null,estado:'programado'};
    try{
      await mutate((p,cfg)=>{

        const existing=p[target].movimientos.find(v=>v.id===id);
        if(editMove&&(!existing||JSON.stringify(existing)!==JSON.stringify(Object.fromEntries(Object.entries(editMove).filter(([k])=>k!=='turno')))))throw new Error('El servicio cambió. Cierra y vuelve a abrir.');
        if(existing?.estado==='liberado')throw new Error('Este servicio ya está liberado.');
        const all=todosMovimientos(p);
        let capacity=0;
        m.busIds=[];
        for(const selected of fleet){
          const currentBus=p[target].buses.find(v=>numeroBus(v)===numeroBus(selected))||cfg.find(v=>numeroBus(v)===numeroBus(selected))||IDS.flatMap(t=>p[t].buses).find(v=>numeroBus(v)===numeroBus(selected));
          if(!currentBus)throw new Error('El bus '+selected.number+' ya no está disponible.');
          capacity+=Number(currentBus.capacity||0);
          const others=all.filter(v=>v.id!==id&&matching(selected,v)&&v.estado!=='cancelado');
          const previous=others.filter(v=>fin(v)<=min(m.approachStart)).sort((a,b)=>fin(a)-fin(b)).at(-1);
          if(m.approachMin===0&&previous&&norm(previous.activity)!==norm(origin))throw new Error('Bus '+selected.number+' quedó en '+previous.activity+'. Indica tiempo para llegar a la recogida.');
          if(others.some(v=>conflicto(m,v)))throw new Error('Bus '+selected.number+' ocupado en ese horario. Otro usuario pudo haberlo asignado.');
          if(!p[target].buses.some(v=>numeroBus(v)===numeroBus(selected)))p[target].buses.push({...currentBus});
          m.busIds.push(p[target].buses.find(v=>numeroBus(v)===numeroBus(selected)).id);
        }
        if(capacity<m.pax)throw new Error('La capacidad de los buses cambió y ya no alcanza para el grupo.');
        if(existing&&existing.estado&&existing.estado!=='programado')throw new Error('No se puede cambiar una orden ya iniciada.');
        m.historial=historial(existing||{},existing?'Orden modificada':'Orden asignada',usuario);
        if(existing)p[target].movimientos=p[target].movimientos.map(v=>v.id===id?{...v,...m,next:v.next}:v);
        else p[target].movimientos.push(m);
        return {turns:[target]};
      });
      $('dialog').close();turno=target;showOrder(m,b);status('Asignación guardada y compartida.');
    }catch(err){$('error').textContent=err.message;}
  };
  function showOrder(m,b){
    order={text:mensaje(m,b),phone:b.phone||'',url:b.groupUrl||''};
    $('texto').textContent=order.text;$('waStatus').textContent='Copia el texto y envíalo en WhatsApp.';
    $('abrirWA').disabled=!order.phone&&!order.url;$('orden').showModal();
  }
  $('closeOrder').onclick=()=>$('orden').close();
  $('copiar').onclick=async()=>{try{await navigator.clipboard.writeText(order.text);$('waStatus').textContent='Texto copiado.';}catch{$('waStatus').textContent='Selecciona y copia el texto manualmente.';}};
  $('abrirWA').onclick=()=>{try{const url=order.url?enlaceGrupo(order.url):'https://wa.me/'+telefono(order.phone)+'?text='+encodeURIComponent(order.text);window.open(url,'_blank','noopener,noreferrer');}catch(err){$('waStatus').textContent=err.message;}};
  root.addEventListener('click',async e=>{
    const b=e.target.closest('button');if(!b||busy)return;
    if(b.dataset.turno){turno=b.dataset.turno;render();return;}
    if(b.dataset.busEdit){const bus=roster().find(v=>norm(v.number)===norm(b.dataset.busEdit));if(!bus)return;editBus=bus.number;$('numero').value=bus.number;$('conductor').value=bus.driver;$('capacidad').value=bus.capacity;$('telefono').value=bus.phone||'';$('enlace').value=bus.groupUrl||'';$('cancelBus').hidden=false;return;}
    if(b.dataset.busRemove){
      const bus=roster().find(v=>norm(v.number)===norm(b.dataset.busRemove));
      if(!bus||!confirm('¿Quitar el bus '+bus.number+' de la configuración y de este día?'))return;
      try{await mutate((p,cfg)=>{
        if(todosMovimientos(p).some(m=>matching(bus,m)))throw new Error('El bus tiene movimientos registrados en este día.');
        for(const t of IDS)p[t].buses=p[t].buses.filter(v=>numeroBus(v)!==numeroBus(bus));
        return {config:cfg.filter(v=>numeroBus(v)!==numeroBus(bus)),turns:IDS};
      });status('Bus retirado de los disponibles.');}catch(err){status(err.message);}
      return;
    }
    if(b.dataset.assign){const bus=roster().find(v=>norm(v.number)===norm(b.dataset.assign));if(bus&&ready)openAssign(bus);return;}
    const act=b.dataset.act,t=b.dataset.t;
    if(!act||!t)return;
    const m=planes[t]?.movimientos.find(v=>v.id===b.dataset.idM);
    if(!m)return;
    const bus=roster().find(v=>norm(v.number)===norm(b.dataset.b));
    if(act==='orden'&&bus){showOrder(m,bus);return;}
    if(act==='editar'&&bus){openAssign(bus,{...m,turno:t});return;}
    if(m.busIds?.length>1&&!confirm('Esta acción actualizará todos los buses de esta orden. ¿Continuar?'))return;
    try{
      await mutate(p=>{
        const v=p[t].movimientos.find(x=>x.id===m.id);if(!v)throw new Error('La orden fue eliminada.');
        if(v.estado==='liberado')throw new Error('La orden ya se liberó.');
        
        const time=ahora();
        if(min(time)<inicio(v))throw new Error('La orden aún no comienza.');
        if(act==='llegado'){v.estado=v.espera?'espera':'llegado';v.arrivalActual=time;}
        else if(act==='liberado'){v.estado='liberado';v.releaseActual=time;}
        else throw new Error('Acción desconocida.');
        v.historial=historial(v,act==='llegado'?'Llegada confirmada':'Liberación confirmada',usuario);
        return {turns:[t]};
      });status('Estado actualizado.');
    }catch(err){status(err.message);}
  });
  $('fecha').value=fecha;$('fecha').onchange=()=>{if(busy){$('fecha').value=fecha;return;}fecha=$('fecha').value||hoy();void cargar();};
  try { await api('generalAcceso'); } catch(err) { status('No se pudo verificar el acceso: '+err.message); return ()=>{}; }
  if(!alive())return ()=>{};
  configStop=onSnapshot(CONFIG,s=>{if(!alive())return;config=s.data()?.buses||[];configLoaded=true;render();if(ready)status('Planificación compartida · actualizada');},err=>{configLoaded=false;ready=false;render();status('No se pudo leer configuración: '+err.message);});
  const renew=setInterval(()=>{if(alive())void api('generalAcceso').catch(err=>status('No se pudo renovar el acceso: '+err.message));},30*60*1000);
  clock=setInterval(()=>{if(alive()&&!$('dialog').open&&!$('orden').open)render();},30000);
  void cargar();
  return ()=>{load++;stops.forEach(fn=>fn());configStop?.();clearInterval(clock);clearInterval(renew);};
}
