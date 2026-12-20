import { doc,onSnapshot } from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-firestore.js';
import { filas, CAMPOS } from './itinerario-cambios-core.js?v=2026121501';
export const VERSION_PORTAL = 2026121501;
const URL_API='https://southamerica-west1-sist-op-rt.cloudfunctions.net/controlCoordinadoresApi';
export async function apiPortal(auth, action, data={}) {
  const usuario=auth.currentUser;
  if(!usuario)throw Error('Sesión no disponible.');
  const r=await fetch(URL_API,{method:'POST',cache:'no-store',headers:{'Content-Type':'application/json',Authorization:'Bearer '+await usuario.getIdToken()},body:JSON.stringify({action,data:{...data,version:VERSION_PORTAL}})});
  const j=await r.json().catch(()=>({}));
  if(!r.ok||!j.ok)throw Error(j.error||'No se pudo consultar el control de cambios.');
  return j;
}
const label={actividad:'Actividad',horaInicio:'Inicio',horaFin:'Término',proveedor:'Proveedor',indicaciones:'Indicaciones',nota:'Nota',notas:'Notas',servicioNombre:'Servicio',servicioId:'Servicio',servicioDestino:'Destino del servicio',actividadNombrePersonalizado:'Nombre',direccion:'Dirección',contacto:'Contacto',telefono:'Teléfono',adultos:'Adultos',estudiantes:'Estudiantes',pasajeros:'Pasajeros',destinoActividadManual:'Destino de ejecución',origen:'Origen',destino:'Destino',restricciones:'Restricciones'};
export function descripcionCambio(c){
  if(c.tipo==='NUEVA')return 'Nueva actividad';
  if(c.tipo==='CANCELADA')return 'Actividad cancelada';
  const p=[];
  if(c.antes.fecha!==c.despues.fecha)p.push('Fecha: '+c.antes.fecha+' → '+c.despues.fecha);
  for(const k of CAMPOS)if(c.antes.p[k]!==c.despues.p[k])p.push((label[k]||k)+': '+(c.antes.p[k]||'Sin definir')+' → '+(c.despues.p[k]||'Sin definir'));
  return p.join(' · ')||'Actividad modificada';
}
const el=(tag,text,cls)=>{const n=document.createElement(tag);if(text)n.textContent=text;if(cls)n.className=cls;return n;};
function fmtFecha(s){return s?new Date(s).toLocaleString('es-CL'):'';}
export function instalarControlPortal({db,auth,hayEdicion}) {
  let activo=null, unsubscribe=null, timer=null, debounce=null, running=false, rerun=false, min=0, revisionPaint='', ultimoError='', versionActiva=false;
  const banner=el('div','','rtVersionBanner');banner.hidden=true;document.body.append(banner);
  const overlay=el('div','','rtVersionOverlay');overlay.hidden=true;
  const panel=el('section','','rtVersionPanel');panel.append(el('h3','Actualización obligatoria'),el('p','Hay una nueva versión del Portal de Coordinadores.'));
  const actualizar=el('button','ACTUALIZAR PORTAL','btn ok');actualizar.type='button';actualizar.onclick=()=>{
    if(hayEdicion()){alert('Guarda o cierra el registro antes de actualizar.');return;}
    const u=new URL(location.href);u.searchParams.set('rtv',String(min));location.replace(u.href);
  };
  panel.append(actualizar);overlay.append(panel);document.body.append(overlay);
  const bloqueados=new Set();
  const desbloquear=()=>{for(const n of bloqueados)n.inert=false;bloqueados.clear();};
  const evaluarVersion=()=>{
    if(min<=VERSION_PORTAL){banner.hidden=true;overlay.hidden=true;document.body.classList.remove('rtVersionBloqueada');desbloquear();return;}
    if(hayEdicion()){banner.textContent='Actualización obligatoria pendiente. Guarda o cierra lo que estás editando.';banner.hidden=false;overlay.hidden=true;desbloquear();}
    else{banner.hidden=true;overlay.hidden=false;document.body.classList.add('rtVersionBloqueada');for(const n of document.body.children)if(n!==overlay&&n!==banner&&!n.inert){n.inert=true;bloqueados.add(n);}actualizar.focus();}
  };
  const detenerGrupo=()=>{
    unsubscribe?.();unsubscribe=null;clearTimeout(debounce);activo=null;revisionPaint='';
  };
  function pintar(){
    if(!activo||!activo.pane.isConnected)return;
    const a=activo, list=a.cambios||[], uid=a.uid;
    const pendientes=list.filter(c=>!c.confirmaciones?.[uid]);
    const base='ITINERARIO';
    a.tab.textContent=base+(pendientes.length?' · '+pendientes.length+' CAMBIOS':'');
    const pane=a.pane;
    for(const b of pane.querySelectorAll('[data-fecha]')){
      const n=pendientes.filter(c=>(c.despues||c.antes)?.fecha===b.dataset.fecha).length;
      b.classList.toggle('rtDiaCambio',!!n);
      const viejo=b.querySelector('.rtDiaCambioN');
      if(n){const x=viejo||el('span','','rtDiaCambioN');x.textContent=String(n);if(!viejo)b.append(x);}else viejo?.remove();
    }
    let lista=pane.querySelector('.rtCambiosResumen');
    const sig=JSON.stringify([a.cambios,a.uid,a.staff,a.error,a.total]);
    if(!lista||lista.dataset.firma!==sig){
      if(!lista){lista=el('div','','rtCambiosResumen');pane.prepend(lista);}
      const desplegado=!!lista.querySelector('details.rtHistorialCambios')?.open;
      lista.dataset.firma=sig;lista.replaceChildren();
      if(a.error)lista.append(el('div','Control de cambios: '+a.error,'muted'));
      if(list.length){
        const historial=el('details','','rtHistorialCambios');
        historial.open=desplegado;
        const titulo=pendientes.length
          ? pendientes.length+' cambio(s) pendiente(s) · Ver detalle'
          : 'Historial de cambios ('+list.length+') · Ver detalle';
        historial.append(el('summary',titulo,'rtCambioTitulo'));
        if(a.total>list.length)historial.append(el('div','Se muestran los cambios recientes; el historial completo está en backend.','muted'));
        const confirmados=list.filter(c=>!!c.confirmaciones?.[uid]);
        // Mantener todas las modificaciones disponibles, aun si ya se confirmaron
        // o la actividad dejó de aparecer en la agenda.
        for(const [nombre,items] of [['Pendientes de revisión',pendientes],['Confirmados',confirmados]]){
          if(!items.length)continue;
          historial.append(el('h4',nombre));
          for(const c of items){
            const fila=c.despues||c.antes;
            const x=el('div','','rtCambioAnulado');
            x.append(control(c,a),el('strong',(fila?.p?.actividad||'Actividad')+' · '+(fila?.fecha||'')));
            if(c.tipo==='NUEVA'||c.tipo==='CANCELADA'){
              const horarios=[fila?.p?.horaInicio,fila?.p?.horaFin].filter(Boolean).join(' – ');
              x.append(el('div',(c.tipo==='NUEVA'?'Nueva actividad':'Actividad cancelada')+(horarios?' · '+horarios:''),'muted'));
            }else if(c.antes&&c.despues){
              if(c.antes.fecha!==c.despues.fecha)x.append(detalleCampo('Fecha',c.antes.fecha,c.despues.fecha));
              for(const k of CAMPOS){
                const antes=c.antes.p?.[k], despues=c.despues.p?.[k];
                if(antes!==despues)x.append(detalleCampo(label[k]||k,antes,despues));
              }
            }else x.append(el('div','Actividad modificada','muted'));
            historial.append(x);
          }
        }
        lista.append(historial);
      }else if(a.total>0){
        lista.append(el('div','El historial completo está disponible en backend.','muted'));
      }
      lista.hidden=!lista.childElementCount;
    }
    for(const card of pane.querySelectorAll('.rtTarjetaActividad[data-rt-clave]')){
      const c=list.find(x=>x.despues?.clave===card.dataset.rtClave);
      const viejo=card.querySelector('.rtCambioDetalle');
      const marca=card.querySelector('.rtCambioMarca');
      if(!c){card.classList.remove('rtCambioPendiente','rtCambioConfirmado');viejo?.remove();marca?.remove();continue;}
      const confirmado=!!c.confirmaciones?.[uid];
      card.classList.toggle('rtCambioPendiente',!confirmado);
      card.classList.toggle('rtCambioConfirmado',confirmado);
      const firma=JSON.stringify([c.id,c.confirmaciones,a.staff]);
      // No mostrar horarios históricos en las tarjetas de trabajo.
      // El detalle vive únicamente en el resumen desplegable.
      viejo?.remove();
      if(marca?.dataset.firma===firma)continue;
      marca?.remove();
      const boton=control(c,a);boton.classList.add('rtCambioMarca');boton.dataset.firma=firma;
      const header=card.querySelector('.rtEncabezadoActividad');header?.prepend(boton);
    }
  }
  function detalleCampo(nombre,antes,despues){
    const bloque=el('div','','rtHistorialCampo');
    bloque.style.cssText='margin:.4rem 0 .25rem;overflow-wrap:anywhere';
    bloque.append(el('strong',nombre));
    const anterior=el('div','Antes: '+(antes||'Sin definir'),'muted');
    const actual=el('div','Ahora: '+(despues||'Sin definir'));
    anterior.style.textDecoration='line-through';
    actual.style.fontWeight='600';
    bloque.append(anterior,actual);return bloque;
  }
  function control(c,a){
    const ack=c.confirmaciones?.[a.uid], btn=el('button',ack?'✓':'○','rtCambioCheck');
    btn.type='button';btn.title=ack?'Lectura confirmada '+fmtFecha(ack.fecha):'Confirmar lectura del cambio';
    btn.setAttribute('aria-label',btn.title);btn.classList.toggle('confirmado',!!ack);
    btn.disabled=!!ack||a.staff;
    if(a.staff){btn.textContent=Object.keys(c.confirmaciones||{}).length?'✓':'○';btn.title='Vista de Operaciones: '+Object.values(c.confirmaciones||{}).map(x=>x.nombre+' '+fmtFecha(x.fecha)).join(', ');}
    btn.onclick=async()=>{
      btn.disabled=true;
      try{
        const r=await apiPortal(auth,'portalItinerarioConfirmar',{grupoId:a.gid,cambioId:c.id});
        min=r.versionMinima||0;evaluarVersion();
        if(activo!==a)return;
        c.confirmaciones={...(c.confirmaciones||{}),[a.uid]:r.confirmacion};a.revisionConsulta=undefined;
        pintar();void consultar();
      }catch(e){btn.disabled=false;alert(e.message);a.revisionConsulta=undefined;void consultar();}
    };
    return btn;
  }
  async function consultar(){
    if(running){rerun=true;return;}
    if(!auth.currentUser)return;
    running=true;const a=activo;
    try{
      const r=await apiPortal(auth,a?'portalItinerarioEstado':'portalVersion',a?{grupoId:a.gid,revisionConsulta:a.revisionConsulta}:{});
      min=r.versionMinima||0;evaluarVersion();
      if(a&&activo===a){if(!r.sinCambios){a.cambios=r.cambios||[];a.total=r.total;}a.revisionConsulta=r.revisionConsulta;a.uid=r.uid;a.staff=r.staff;a.error='';pintar();}
    }catch(e){if(a&&activo===a){a.error=e.message;pintar();}console.warn('[control itinerario]',e.message);}
    finally{running=false;if(rerun){rerun=false;void consultar();}}
  }
  function comenzarVersion(){
    if(versionActiva)return;versionActiva=true;void consultar();
    timer=setInterval(()=>{if(document.visibilityState==='visible')void consultar();evaluarVersion();},60000);
    document.addEventListener('visibilitychange',()=>{if(!document.hidden){void consultar();evaluarVersion();}});
    window.addEventListener('online',()=>void consultar());
    document.addEventListener('focusout',()=>setTimeout(evaluarVersion,100),true);
  }
  function vincular({grupo,pane,tab,onDatos}){
    detenerGrupo();
    const a=activo={gid:grupo.id,pane,tab,cambios:[],uid:auth.currentUser?.uid};
    let firma=JSON.stringify(filas(grupo.itinerario).map(x=>x.clave));
    unsubscribe=onSnapshot(doc(db,'grupos',grupo.id),snap=>{
      if(activo!==a||!snap.exists()||snap.metadata.hasPendingWrites||snap.metadata.fromCache)return;
      const datos=snap.data(), nueva=JSON.stringify(filas(datos.itinerario).map(x=>x.clave));
      // Compatibilidad con agendas antiguas en subcolección: no vaciar si no existe campo.
      if(Object.prototype.hasOwnProperty.call(datos,'itinerario')&&nueva!==firma){
        firma=nueva;onDatos(datos);clearTimeout(debounce);debounce=setTimeout(()=>void consultar(),1200);
      }
    },err=>{a.error='Actualización en línea no disponible: '+err.message;pintar();});
    void consultar();
  }
  return {comenzarVersion,vincular,detenerGrupo,pintar,consultar};
}
