// Funciones puras compartidas entre servidor y navegador (sin dependencias).
const CAMPOS = ['actividad','horaInicio','horaFin','proveedor','indicaciones','nota','notas','servicioId','servicioNombre','servicioDestino','actividadNombrePersonalizado','direccion','contacto','telefono','adultos','estudiantes','pasajeros','origen','destino','destinoActividadManual','restricciones'];
const TEXTO = v => String(v ?? '').trim();
function proyeccion(a = {}) {
  const o = {};
  for (const k of CAMPOS) o[k] = TEXTO(a[k]);
  o.actividad = o.actividad || TEXTO(a.nombre || a.titulo);
  o.horaInicio = o.horaInicio || TEXTO(a.hora);
  return o;
}
function fechaISO(v) {
  if (v?.toDate) v = v.toDate().toISOString();
  if (typeof v !== 'string') return '';
  const m = v.match(/^\d{4}-\d{2}-\d{2}/);
  if (m) return m[0];
  const d = v.match(/^(\d{2})-(\d{2})-(\d{4})$/);
  return d ? d[3]+'-'+d[2]+'-'+d[1] : '';
}
function filasDia(fecha, arr) {
  const conteo = new Map();
  return (arr || []).filter(a => a && typeof a === 'object').map(a => {
    const p = proyeccion(a);
    const identidad = TEXTO(a.rtActividadId);
    const base = JSON.stringify([fecha,p]);
    const n = conteo.get(base)||0; conteo.set(base,n+1);
    return {fecha, p, identidad, clave:JSON.stringify([base,n])};
  });
}
function filas(raw) {
  const map = {};
  if (Array.isArray(raw)) {
    for (const a of raw) {const f=fechaISO(a?.fecha); if(f)(map[f] ||= []).push(a);}
  } else for (const [k,v] of Object.entries(raw||{})) {
    const f=fechaISO(k); if(!f) continue;
    const lista=v?.items||v?.actividades||v?.acts||v;
    map[f]=Array.isArray(lista)?lista:Object.values(lista||{}).filter(a=>a&&typeof a==='object'&&(a.actividad||a.horaInicio||a.nombre));
  }
  return Object.keys(map).sort().flatMap(f=>filasDia(f,map[f]));
}
function comparar(antes, despues) {
  const A = new Map(antes.map(a=>[a.clave,a])), B = new Map(despues.map(a=>[a.clave,a]));
  for(const k of A.keys()) if(B.has(k)){A.delete(k);B.delete(k);}
  const cambios=[];
  function unir(a,b){A.delete(a.clave); B.delete(b.clave); cambios.push({tipo:'MODIFICADA',antes:a,despues:b});}
  // Emparejar exclusivamente coincidencias únicas. Las ambiguas se muestran como baja/alta.
  const norm=v=>TEXTO(v).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toUpperCase();
  for(const llave of [
    x=>x.identidad?'ID:'+x.identidad:'',
    x=>x.p.actividad?'D:'+x.fecha+'|'+norm(x.p.actividad):'',
    x=>x.p.actividad?'N:'+norm(x.p.actividad):'',
    x=>x.p.horaInicio?'H:'+x.fecha+'|'+x.p.horaInicio+'|'+x.p.horaFin:''
  ]){
    const aMap=new Map(), bMap=new Map();
    for(const x of A.values()){const k=llave(x);if(k)(aMap.get(k)||aMap.set(k,[]).get(k)).push(x);}
    for(const x of B.values()){const k=llave(x);if(k)(bMap.get(k)||bMap.set(k,[]).get(k)).push(x);}
    for(const [k,aa] of aMap){const bb=bMap.get(k);if(aa.length===1&&bb?.length===1&&!(aa[0].identidad&&bb[0].identidad&&aa[0].identidad!==bb[0].identidad))unir(aa[0],bb[0]);}
  }
  for(const a of A.values()) cambios.push({tipo:'CANCELADA',antes:a,despues:null});
  for(const b of B.values()) cambios.push({tipo:'NUEVA',antes:null,despues:b});
  return cambios;
}
export { CAMPOS, proyeccion, filasDia, filas, comparar };
