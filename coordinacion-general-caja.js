function nodo(etiqueta, texto = '') {
  const elemento = document.createElement(etiqueta);
  elemento.textContent = texto;
  return elemento;
}
function boton(texto, evento) {
  const elemento = nodo('button', texto);
  elemento.type = 'button';
  elemento.addEventListener('click', evento);
  return elemento;
}
function campo(titulo, elemento) {
  const etiqueta = nodo('label', titulo);
  elemento.style.cssText = 'display:block;width:100%;min-height:44px;font:inherit';
  etiqueta.append(elemento);
  return etiqueta;
}
function input(tipo = 'text', valor = '') {
  const elemento = nodo('input');
  elemento.type = tipo;
  elemento.value = valor;
  return elemento;
}
function select(opciones) {
  const elemento = nodo('select');
  for (const [valor, titulo] of opciones) elemento.append(new Option(titulo, valor));
  return elemento;
}
const dinero = (monto, moneda) => new Intl.NumberFormat('es-CL', {style:'currency', currency:moneda}).format(monto);
const normal = valor => String(valor ?? '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g,'');
const MONEDAS = ['CLP','ARS','BRL','USD'];
const FONDOS = [['proveedores','Pago a proveedores'],['coordinacion','Gastos de coordinación'],['entretencion','Entretención']];
const nombreFondo = clave => FONDOS.find(([id]) => id === String(clave).split(':')[0])?.[1] || 'Saldo disponible sin asignar';
const fechaCaja = fecha => {
  const partes = String(fecha ?? '').match(/^(\d{4})-(\d{2})-(\d{2})/);
  return partes ? partes[0] : '';
};
const fechaVisible = fecha => fechaCaja(fecha).split('-').reverse().join('-') || 'Sin fecha';
const importeCaja = (monto, moneda) => moneda && monto != null
  ? dinero(monto, moneda) + (moneda === 'CLP' ? ' CLP' : '')
  : 'Monto sin informar';

function importeConFlecha(monto, moneda, sentido) {
  const prefijo = { ingreso:'↑ +', egreso:'↓ −' }[sentido] || '';
  const importe = nodo('span', prefijo + importeCaja(monto, moneda));
  importe.className = 'cg-caja-importe ' + sentido;
  return importe;
}

function acumularCaja(totales, moneda, monto) {
  if (moneda && monto != null && Number.isFinite(Number(monto))) {
    totales.set(moneda, (totales.get(moneda) || 0) + Number(monto));
  }
}

const etiquetaMovimiento = {
  cambio:'Cambio de moneda', abono:'Abono recibido', gasto:'Gasto', entrega:'Entrega de fondos', pago_delegado:'Pago delegado',
  pago_iniciado:'Pago iniciado', pago_ejecutado:'Pago ejecutado', devolucion:'Devolución'
};

async function archivoBase64(archivo) {
  if (!archivo || archivo.size > 8 * 1024 * 1024) throw new Error('Adjunta un PDF, PNG o JPG de hasta 8 MB.');
  return new Promise((resolve,reject) => {
    const lector = new FileReader();
    lector.onerror = () => reject(new Error('No se pudo leer el comprobante.'));
    lector.onload = () => resolve({nombre:archivo.name,mime:archivo.type,base64:String(lector.result).split(',')[1]});
    lector.readAsDataURL(archivo);
  });
}

function descargar(datos) {
  const bytes = Uint8Array.from(atob(datos.base64), c => c.charCodeAt(0));
  const url = URL.createObjectURL(new Blob([bytes], {type:datos.mime}));
  const enlace = nodo('a');
  enlace.download = datos.nombre;
  enlace.href = url;
  enlace.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// La exportación se construye en el navegador a partir de la consulta autorizada del servidor.
let promesaExcelAuditoria;
function cargarExcelAuditoria(){
  if(window.XLSX)return Promise.resolve(window.XLSX);
  if(!promesaExcelAuditoria)promesaExcelAuditoria=new Promise((resolve,reject)=>{
    const script=nodo('script');script.src='https://cdn.sheetjs.com/xlsx-0.20.3/package/dist/xlsx.full.min.js';
    script.onload=()=>window.XLSX?resolve(window.XLSX):reject(new Error('No se pudo cargar Excel.'));
    script.onerror=()=>reject(new Error('No se pudo cargar la librería Excel. Revisa tu conexión.'));
    document.head.append(script);
  }).catch(e=>{promesaExcelAuditoria=null;throw e});
  return promesaExcelAuditoria;
}

function enlaceComprobanteAuditoria(a,destino,id,clase='proveedor'){
  const url=new URL(window.location.href);url.search='';url.hash='';
  url.searchParams.set('comprobanteCaja',id);
  url.searchParams.set('responsableCaja',a.id);
  url.searchParams.set('destinoCaja',destino||'');
  url.searchParams.set('claseCaja',clase);
  return url.href;
}

function exportarAuditoriaCaja(XLSX,a,destinoActual){
  const libro=XLSX.utils.book_new();
  const valor=v=>v==null?'':typeof v==='boolean'?(v?'Sí':'No'):v;
  const fechaCadena=String(a.generadoEn||'').slice(0,10);
  const orden=(x,y)=>String(x||'').localeCompare(String(y||''),'es',{sensitivity:'base'});
  const numerico=(ws,r,c,m)=>{const addr=XLSX.utils.encode_cell({r,c});if(ws[addr]?.t==='n')ws[addr].z=m==='CLP'?'#,##0;(#,##0);0':'#,##0.00;(#,##0.00);0.00';};
  const links=[];
  const ponerLink=(rows,c,m,clase,autorizado)=>{const i=rows.length-1;if(autorizado&&m)links.push({r:i,c,id:m,clase});};
  const construir=(nombre,rows,widths,enlaces=[],filtro=null)=>{
    const ws=XLSX.utils.aoa_to_sheet(rows.map(r=>r.map(valor)));
    ws['!cols']=widths.map(wch=>({wch}));
    for(const l of enlaces){const addr=XLSX.utils.encode_cell({r:l.r,c:l.c});ws[addr]={t:'s',v:'Ver comprobante',l:{Target:enlaceComprobanteAuditoria(a,destinoActual,l.id,l.clase),Tooltip:'Abrir comprobante en Coordinación General'}};}
    if(filtro&&filtro.fin>=filtro.inicio)ws['!autofilter']={ref:XLSX.utils.encode_range({s:{r:filtro.inicio,c:0},e:{r:filtro.fin,c:widths.length-1}})};
    XLSX.utils.book_append_sheet(libro,ws,nombre);return ws;
  };
  const filtros=[a.filtros.destino==='todos'?'Todos los destinos':a.filtros.destino,a.filtros.desde||'Inicio',a.filtros.hasta||'Sin límite final'].join(' / ');
  const principal=[['PAGOS A PROVEEDORES'],['Responsable de Caja',a.nombre],['Período / destino del detalle',filtros],['Generado',fechaCadena],['El saldo de Caja es global; los pagos listados respetan el filtro. Los abonos se suman en su propia moneda.'],[],['Moneda','Ingresos de Caja','Egresos de Caja','Saldo sistema','Saldo calculado','Diferencia contable','Ajuste propuesto (+/-)','Efectivo real','Diferencia por justificar']];
  const rowSaldo=principal.length;
  for(const r of a.cuadratura)principal.push([r.moneda,r.ingresos,r.egresos,r.sistema,r.calculado,r.diferencia,'','','']);
  principal.push([],['PAGOS EJECUTADOS POR PROVEEDOR'],['El abono central tiene prioridad. Si no está registrado, el monto del abono queda vacío. Un pago delegado no vuelve a descontarse de la caja de quien entregó.'],['Proveedor','Destino','Fecha del pago','Asunto','Grupo asociado','Responsable de caja','Pagado por','Moneda abono','Abono registrado','Moneda desembolso','Desembolso ejecutor','Cruce Caja / Abono','Comprobante','Comprobante bancario','Observaciones / pago faltante']);
  const startPay=principal.length;
  const pagos=a.cruce.slice().sort((x,y)=>orden(x.proveedor,y.proveedor)||orden(x.monedaAbono||x.monedaProveedor,y.monedaAbono||y.monedaProveedor)||orden(x.fecha,y.fecha)||orden(x.movimientoId,y.movimientoId));
  const abonosContados=new Set(),subtotales=[];let clave=null,primero=0,prov='',mon='';
  function subtotal(){if(clave===null)return;const last=principal.length;principal.push(['SUBTOTAL '+prov+' ('+(mon||'sin moneda')+')','','','','','','',mon,'','','','','','','']);subtotales.push({r:principal.length-1,primero:primero+1,ultimo:last});principal.push([]);}
  for(const p of pagos){
    const grupo=(p.proveedor||'Proveedor sin nombre').trim(),moneda=p.monedaAbono||p.monedaProveedor||'';const k=grupo.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toUpperCase()+'\u0000'+moneda;
    if(k!==clave){subtotal();clave=k;primero=principal.length;prov=grupo;mon=moneda;}
    let abono=p.montoAbono,nota=p.estado||'Sin validación';
    if(!p.abonoId||String(p.estadoAbono||'').toUpperCase()==='ARCHIVADO'){abono=null;nota+=' / Abono sin efecto en subtotal';}
    else if(abonosContados.has(p.abonoId)){abono=null;nota+=' / Abono ya contado';}
    else abonosContados.add(p.abonoId);
    principal.push([grupo,p.destino,p.fecha,p.concepto,p.grupo,p.responsable||a.nombre,p.ejecutor,moneda,abono,p.moneda,p.caja,nota,p.comprobante?'Ver comprobante':'Sin comprobante',p.comprobanteBancario?'Ver comprobante':'','']);
    ponerLink(principal,12,p.movimientoId,'proveedor',p.comprobante);ponerLink(principal,13,p.movimientoId,'bancario',p.comprobanteBancario);
  }
  subtotal();
  if(!pagos.length)principal.push(['No hay pagos ejecutados en el filtro.']);
  principal.push(['Anotar aquí pagos que realmente se realizaron y aún no están registrados (no modifica Firestore).'],['Proveedor','Destino','Fecha','Asunto','Grupo','Responsable','Pagado por','Moneda','Monto pagado','Moneda salida','Salida real','Revisar comprobante','', '','Observación']);
  for(let i=0;i<8;i++)principal.push(Array(15).fill(''));
  const principalWs=construir('Pagos proveedores',principal,[38,18,15,49,22,27,27,15,18,18,20,46,22,24,45],links);
  for(let i=0;i<a.cuadratura.length;i++){const r=rowSaldo+i,excel=r+1;principalWs[XLSX.utils.encode_cell({r,c:8})]={t:'str',f:'IF(H'+excel+'="","",D'+excel+'+G'+excel+'-H'+excel+')',v:''};for(let c=1;c<=8;c++)numerico(principalWs,r,c,a.cuadratura[i].moneda);}
  for(const s of subtotales){const addr=XLSX.utils.encode_cell({r:s.r,c:8});const cache=principal.slice(s.primero-1,s.ultimo).reduce((v,r)=>v+(typeof r[8]==='number'?r[8]:0),0);principalWs[addr]={t:'n',v:cache,f:'SUM(I'+s.primero+':I'+s.ultimo+')',z:'#,##0.00'};}
  for(let r=startPay;r<principal.length;r++){numerico(principalWs,r,8,principal[r][7]);numerico(principalWs,r,10,principal[r][9]);}

  // Solo entradas reales de la caja, inclusive la moneda recibida en un cambio.
  const ingresos=[['DINERO RECIBIDO'],['Responsable de Caja',a.nombre],['Período / destino del detalle',filtros],['Complete Monto real con el efectivo efectivamente recibido. La diferencia se calcula solo si se ingresa el monto real.'],[],['Fecha','Destino','Concepto','Tipo','Entregado por','Moneda','Monto registrado','Monto real (verificar)','Diferencia real menos registrado','Comprobante','Observación']];
  const enlacesIngresos=[],iniIng=ingresos.length;
  for(const m of a.detalle.slice().sort((x,y)=>orden(x.fecha,y.fecha)||orden(x.id,y.id))){
    const add=(moneda,monto,tipo)=>{ingresos.push([m.fecha,m.destino,m.concepto,tipo,m.emisor||'',moneda,monto,'','',m.comprobante?'Ver comprobante':'Sin comprobante','']);if(m.comprobante)enlacesIngresos.push({r:ingresos.length-1,c:9,id:m.id,clase:'proveedor'});};
    if(m.ingreso>0)add(m.moneda,m.ingreso,m.tipo);
    if(m.ingresoCambio>0)add(m.entradaMoneda,m.ingresoCambio,'Cambio recibido');
  }
  const finIng=ingresos.length-1;
  ingresos.push([],['Totales de ingresos del filtro por moneda'],['Moneda','Monto registrado','Monto real (si todos verificados)','Diferencia']);
  for(const r of a.cuadratura){const matching=ingresos.slice(iniIng,finIng+1).map((x,i)=>({x,idx:iniIng+i+1})).filter(e=>e.x[5]===r.moneda);ingresos.push([r.moneda,matching.reduce((s,e)=>s+e.x[6],0),'','']);}
  const ingresosWs=construir('Ingresos',ingresos,[15,18,50,21,30,14,20,23,24,24,46],enlacesIngresos,{inicio:iniIng-1,fin:finIng});
  for(let r=iniIng;r<=finIng;r++){const fila=r+1;ingresosWs['I'+fila]={t:'str',v:'',f:'IF(H'+fila+'="","",H'+fila+'-G'+fila+')'};for(const c of [6,7,8])numerico(ingresosWs,r,c,ingresos[r][5]);}
  for(let i=0;i<a.cuadratura.length;i++){const r=ingresos.length-a.cuadratura.length+i,row=r+1,moneda=a.cuadratura[i].moneda;const refs=ingresos.slice(iniIng,finIng+1).filter(v=>v[5]===moneda);if(refs.length){const f='F'+(iniIng+1)+':F'+(finIng+1),h='H'+(iniIng+1)+':H'+(finIng+1);ingresosWs['C'+row]={t:'str',v:'',f:'IF(SUMPRODUCT(('+f+'=A'+row+')*ISNUMBER('+h+'))='+refs.length+',SUMIF('+f+',A'+row+','+h+'),"")'};ingresosWs['D'+row]={t:'str',v:'',f:'IF(C'+row+'="","",C'+row+'-B'+row+')'};}else{ingresosWs['C'+row]={t:'n',v:0};ingresosWs['D'+row]={t:'n',v:0};}}

  const porMov=new Map(a.cruce.map(p=>[p.movimientoId,p]));const detalle=[['DETALLE TOTAL DE MOVIMIENTOS'],['Responsable de Caja',a.nombre],['Período / destino del detalle',filtros],['Incluye pagos iniciados, archivados y otros registros sin efecto en el saldo. Los pagos delegados no se descuentan dos veces.'],[],['Fecha','Destino','Tipo','Proveedor','Concepto','Grupo','Fondo','Emisor','Receptor','Moneda','Monto','Efecto','Ingreso Caja','Egreso Caja','Moneda cambio','Ingreso por cambio','Moneda abono','Abono','Estado cruce','Comprobante','Comprobante bancario','ID movimiento','ID pago','ID abono','Observación']];
  const enlacesDetalle=[],startDetalle=detalle.length;
  for(const m of a.detalle.slice().sort((x,y)=>orden(x.fecha,y.fecha)||orden(x.id,y.id))){const c=porMov.get(m.id);detalle.push([m.fecha,m.destino,m.tipo,m.proveedor||c?.proveedor,m.concepto,m.grupo||c?.grupo,m.fondo,m.emisor,m.receptor,m.moneda,m.monto,m.efecto,m.ingreso,m.egreso,m.entradaMoneda,m.ingresoCambio,c?.monedaAbono,c?.montoAbono,c?.estado||'',m.comprobante?'Ver comprobante':'',m.comprobanteBancario?'Ver comprobante':'',m.id,m.pagoId,m.abonoId,'']);const r=detalle.length-1;if(m.comprobante)enlacesDetalle.push({r,c:19,id:m.id,clase:'proveedor'});if(m.comprobanteBancario)enlacesDetalle.push({r,c:20,id:m.id,clase:'bancario'});}
  const finDetalle=detalle.length-1;
  function bloque(t,campos,datos){detalle.push([], [t], campos.map(x=>x[0]));for(const x of datos)detalle.push(campos.map(c=>valor(x[c[1]])));}
  bloque('PAGOS PENDIENTES (no son pagos ejecutados)',[['Fecha','fecha'],['Destino','destino'],['Concepto','concepto'],['Moneda','moneda'],['Monto','monto'],['Responsable','responsable'],['ID pago','id']],a.pendientes);
  bloque('CAMBIOS DE MONEDA',[['Fecha','fecha'],['Destino','destino'],['Concepto','concepto'],['Moneda salida','moneda'],['Monto salida','monto'],['Moneda recibida','monedaRecibida'],['Monto recibido','montoRecibido'],['Tasa','tasa'],['Posible duplicado','duplicado'],['ID movimiento','id']],a.cambios);
  bloque('ENTREGAS Y DEVOLUCIONES',[['Fecha','fecha'],['Destino','destino'],['Concepto','concepto'],['Tipo','tipo'],['Moneda','moneda'],['Entregado','entregado'],['Pagado','pagado'],['Devuelto','devuelto'],['Pendiente','pendiente'],['Emisor','emisor'],['Receptor','receptor'],['Estado','estado'],['ID movimiento','id']],a.entregas);
  bloque('HISTORIAL DE CORRECCIONES',[['Fecha','fecha'],['Concepto','concepto'],['Moneda','moneda'],['Monto actual','monto'],['Archivado','archivado'],['Acción','accion'],['Antes','antes'],['Después','despues'],['Motivo','motivo'],['ID movimiento','id']],a.historial);
  bloque('ABONOS RELACIONADOS SIN CAJA ACTIVA (global; revisar, no sumar)',[['Fecha','fecha'],['Destino','destino'],['Proveedor','proveedor'],['Moneda','moneda'],['Monto','monto'],['Estado','estado'],['ID abono','id'],['ID movimiento','movimientoId']],a.abonosSinCaja);
  bloque('ALERTAS DEL CRUCE (global)',[['Tipo','tipo'],['Concepto','concepto'],['Referencia','ref'],['Descripción','descripcion']],a.alertas);
  bloque('CUADRATURA POR DESTINO (histórico, neto no equivale a saldo separado)',[['Destino','destino'],['Moneda','moneda'],['Ingresos','ingresos'],['Egresos','egresos'],['Neto','neto']],a.destinos);
  bloque('FONDOS DE CAJA (saldo actual)',[['Fondo','fondo'],['Moneda','moneda'],['Saldo','saldo']],a.fondos);
  detalle.push([],['Alcance',a.alcance]);
  construir('Detalle total',detalle,[15,18,22,36,50,20,21,28,28,13,18,16,18,18,16,19,15,18,45,23,24,42,42,42,42],enlacesDetalle,{inicio:startDetalle-1,fin:finDetalle});
  libro.Workbook={...(libro.Workbook||{}),CalcPr:{fullCalcOnLoad:true}};
  const nombre=String(a.nombre||'Caja').replace(/[^\p{L}\p{N}]+/gu,'-').slice(0,80);
  XLSX.writeFile(libro,'Auditoria-caja-'+nombre+'-'+fechaCadena+'.xlsx',{bookType:'xlsx'});
}

function abrirAuditoriaCaja({api,destino,caja,vigente,vistaCaja,destinosHistoricos}){
  if(!vigente())return;
  const dialogo=nodo('dialog');dialogo.style.cssText='border:1px solid #ddd8e8;border-radius:14px;padding:1.1rem;width:min(94vw,650px);max-height:86vh;overflow:auto;box-sizing:border-box;background:#fff;color:#25264a';
  const cabecera=nodo('div');cabecera.style.cssText='display:flex;justify-content:space-between;align-items:center;gap:.75rem';
  const cerrar=boton('Cerrar',()=>dialogo.close());cabecera.append(nodo('h3','Auditoría de Caja'),cerrar);
  const nota=nodo('p','Consulta automática de Caja, Pagos y Abonos de la persona mostrada. El saldo global se reconstruye con todo su historial, aunque filtres el detalle. No se modifica dinero.');nota.style.fontSize='.9rem';
  const fDestino=select([['todos','Todos los destinos'],...destinosHistoricos.map(d=>[d,d]),['sin-destino','Sin destino asignado']]);
  const desde=input('date'),hasta=input('date');const filtros=nodo('div');filtros.style.cssText='display:grid;gap:.5rem;margin:.6rem 0';filtros.append(campo('Destino del detalle',fDestino),campo('Desde (opcional)',desde),campo('Hasta (opcional)',hasta));
  const estado=nodo('p');estado.setAttribute('role','status');const resultado=nodo('div');const generar=boton('Consultar y descargar Excel',async()=>{
    if(desde.value&&hasta.value&&desde.value>hasta.value){estado.textContent='La fecha inicial debe ser anterior o igual a la final.';return;}
    generar.disabled=true;estado.textContent='Cruzando registros en Firestore…';resultado.replaceChildren();
    try{const [XLSX,a]=await Promise.all([cargarExcelAuditoria(),api('generalCajaAuditoria',{destino,filtroDestino:fDestino.value,desde:desde.value,hasta:hasta.value})]);
      if(!vigente()||!dialogo.open)return;estado.textContent='Auditoría generada.';
      resultado.append(nodo('h4',a.nombre));for(const r of a.cuadratura){const p=nodo('p',r.moneda+': saldo sistema '+importeCaja(r.sistema,r.moneda)+' · diferencia '+importeCaja(r.diferencia,r.moneda));p.style.margin='.35rem 0';resultado.append(p);}
      resultado.append(nodo('p','Alertas globales: '+a.alertas.length+' · Pagos cruzados en el filtro: '+a.cruce.length));
      exportarAuditoriaCaja(XLSX,a,destino);estado.textContent='Excel generado. Los datos de Caja no fueron modificados.';
    }catch(e){if(vigente()&&dialogo.open)estado.textContent=e.message||'No fue posible generar la auditoría.';}finally{generar.disabled=false;}
  });
  generar.style.cssText='width:100%;min-height:44px;background:#25264a;color:#fff;border-radius:8px;border:0;font-weight:600';
  dialogo.append(cabecera,nota,filtros,generar,estado,resultado);vistaCaja.append(dialogo);
  dialogo.addEventListener('close',()=>dialogo.remove(),{once:true});dialogo.showModal();
}


export async function mostrarCaja({ api, destino = '', panel, vigente = () => true, soloPersonal = false, fondosVisibles, filtrosCaja }) {
  panel.textContent = 'Cargando Caja…';
  let catalogo;
  try {
    const caja = await api('generalCaja',{destino});
    if (!vigente()) return;
    const mostrarSaldos = saldos => Object.entries(saldos || {})
      .map(([moneda,monto]) => importeCaja(monto,moneda)).join('\n') || 'Sin dinero registrado.';
    const saldoAnterior = Object.values(caja.saldoAnterior || {}).some(monto => monto > 0);
    const tieneMovimientosSinAsignar = caja.movimientos.some(mov => !mov.fondo ||
      (['entrega','pago_delegado'].includes(mov.tipo) && mov.receptorId === caja.id) ||
      (mov.tipo === 'devolucion' && mov.emisorId === caja.id)) ||
      caja.pagos.some(pago => pago.generalId !== pago.responsableId && pago.responsableId === caja.id);
    const saldos = nodo('div');
    saldos.className = 'cg-caja-saldos';
    const saldoGlobal = nodo('article');
    saldoGlobal.className = 'cg-caja-disponible';
    saldoGlobal.append(nodo('h3','Dinero disponible'), nodo('p',mostrarSaldos(caja.saldos)));
    const filtrarFondos = !soloPersonal && caja.general && Boolean(caja.saldosPorFondo);
    if (filtrarFondos) saldos.append(saldoGlobal);
    const tarjetas = filtrarFondos
      ? [...FONDOS.map(([id,titulo]) => [id, titulo,
          caja.saldosPorFondo[id]]), ...((saldoAnterior || tieneMovimientosSinAsignar) ? [['anterior','Saldo disponible sin asignar',caja.saldoAnterior]] : [])]
      : [['','Dinero disponible',caja.saldos]];
    const claveVista = 'raitrai-caja-fondos-v2:' + (caja.id || '');
    let seleccion = fondosVisibles;
    if (seleccion == null && filtrarFondos) {
      try { seleccion = JSON.parse(localStorage.getItem(claveVista)); } catch {}
    }
    const visibles = new Set(Array.isArray(seleccion) ? seleccion : tarjetas.map(([id]) => id));
    const coincideFondo = fondo => !filtrarFondos || visibles.has(String(fondo || '').split(':')[0] || 'anterior');

    const fondosCaja = nodo('div');
    fondosCaja.className = 'cg-caja-fondos';
    for (const [id,titulo,valores] of tarjetas) {
      const tarjeta = nodo('article');
      const encabezado = nodo('div');
      encabezado.className = 'cg-caja-saldo-cabecera';
      encabezado.append(nodo('h3',titulo));
      if (filtrarFondos) {
        const interruptor = boton('',()=>{
          if (visibles.has(id)) visibles.delete(id);
          else visibles.add(id);
          actualizar();
          try { localStorage.setItem(claveVista,JSON.stringify([...visibles])); } catch {}
          pintarVista();
        });
        interruptor.className = 'cg-caja-interruptor';
        interruptor.setAttribute('role','switch');
        interruptor.setAttribute('aria-label','Mostrar movimientos de ' + titulo);
        function actualizar() {
          const activo = visibles.has(id);
          interruptor.setAttribute('aria-checked',String(activo));
          interruptor.textContent = activo ? 'ON' : 'OFF';
        }
        actualizar();
        encabezado.append(interruptor);
      }
      tarjeta.append(encabezado,nodo('p',mostrarSaldos(valores)));
      if (id === 'anterior' && caja.pagos.some(pago => pago.estado === 'pendiente' &&
          pago.generalId !== pago.responsableId && pago.responsableId === caja.id)) {
        tarjeta.append(nodo('small','Incluye dinero recibido para pagos delegados pendientes.'));
      }
      fondosCaja.append(tarjeta);
    }
    saldos.append(fondosCaja);
    const recibidoCaja = nodo('details');
    recibidoCaja.className = 'cg-caja-recibido';
    const acciones = nodo('div');
    acciones.className = 'cg-caja-acciones';
    const secundarias = nodo('div');
    secundarias.className = 'cg-caja-secundarias';
    const formulario = nodo('div');
    const estado = nodo('p');
    estado.setAttribute('role','status');
    const lista = nodo('div');
    const estilo = nodo('style');
    estilo.textContent = `
      .cg-caja-saldos article {background:#f5f6fb;color:#25264a;border-top:4px solid #506399}
      .cg-caja-secundarias button:hover {background:#f5f6fb}
      .cg-caja-recibir {background:#25264a;border-color:#25264a;color:white}
      .cg-caja-secundarias button {color:#25264a;border-color:#506399}
      .cg-caja-pendientes article {background:#fff9e5;border-left:4px solid #efbc00}
      .cg-caja-pendientes h3 {margin-top:1rem}
      .cg-caja-saldos p {white-space:pre-line}
      .cg-caja-saldo-cabecera {display:flex;align-items:flex-start;justify-content:space-between;gap:8px}
      .cg-caja-interruptor {
        flex:0 0 auto;width:auto;min-width:44px;min-height:44px;padding:0 8px;border-radius:999px;
        color:#25264a;background:#e7e8ef;border:1px solid #b7bfd3;text-align:center;
        font-size:.75rem;font-weight:700
      }
      .cg-caja-interruptor[aria-checked="true"] {color:#fff;background:#506399;border-color:#506399}
      .cg-caja-importe {font-weight:700}
      .cg-caja-importe.ingreso {color:#17643b}
      .cg-caja-importe.egreso {color:#a32232}
      .cg-caja-importe.pendiente {color:#735200}
      .cg-caja-dia,.cg-caja-recibido {margin:12px 0;border:1px solid #ddd8e8;border-radius:14px;background:#f5f6fb}
      .cg-caja-dia summary,.cg-caja-recibido summary {cursor:pointer;padding:12px;overflow-wrap:anywhere}
      .cg-caja-dia summary small,.cg-caja-recibido summary small {display:block;margin-top:4px}
      .cg-caja-dia .cg-caja-mov {margin:6px 10px 10px;background:#fff;border:1px solid #ddd8e8;border-radius:10px}
      .cg-caja-mov article,.cg-caja-recibido article {margin:8px 10px}
      .cg-caja-pendientes article {padding:12px}
      .cg-caja-vista {display:grid;gap:.65rem;min-width:0}
      .cg-caja-vista h3,.cg-caja-vista p {margin:.2rem 0}
      .cg-caja-vista button,.cg-caja-vista input,.cg-caja-vista select {box-sizing:border-box;min-width:0;max-width:100%}
      .cg-caja-vista .cg-caja-saldos {display:grid;grid-template-columns:minmax(0,1fr);gap:.5rem;margin:0}
      .cg-caja-vista .cg-caja-saldos article {margin:0;padding:.65rem .8rem;border-radius:10px;border:1px solid #ddd8e8}
      .cg-caja-vista .cg-caja-disponible {background:#25264a;color:#fff;border:0}
      .cg-caja-disponible h3 {font-size:.85rem;font-weight:600}
      .cg-caja-disponible p {font-size:1.02rem;font-weight:700}
      .cg-caja-fondos {display:grid;gap:.3rem;min-width:0}
      .cg-caja-fondos article {display:grid;grid-template-columns:minmax(0,1fr) auto;gap:.35rem .65rem;align-items:center}
      .cg-caja-fondos article .cg-caja-saldo-cabecera {display:contents}
      .cg-caja-fondos h3 {grid-column:1;font-size:.88rem;line-height:1.25}
      .cg-caja-fondos p {grid-column:1;grid-row:2;font-size:.93rem;font-weight:650;overflow-wrap:anywhere}
      .cg-caja-fondos .cg-caja-interruptor {grid-column:2;grid-row:1 / span 2;min-height:44px}
      .cg-caja-vista .cg-caja-acciones {display:grid;gap:.45rem}
      .cg-caja-vista .cg-caja-secundarias {display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:.45rem}
      .cg-caja-vista .cg-caja-acciones button {width:100%;min-height:44px;font-size:.85rem;line-height:1.25;padding:.55rem .35rem;white-space:normal;text-align:center}
      .cg-caja-mov-cabecera {display:flex;align-items:center;justify-content:space-between;gap:.5rem;flex-wrap:wrap}
      .cg-caja-mov-cabecera h3 {font-size:1.05rem}
      .cg-caja-destino-activo {color:#25264a;background:#e7e8ef;border-radius:999px;padding:.25rem .6rem;font-size:.76rem;overflow-wrap:anywhere}
      .cg-caja-tipos {display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:.45rem}
      .cg-caja-vista .cg-caja-tipo {display:flex;justify-content:space-between;align-items:center;gap:.25rem;min-height:44px;border:1px solid #ddd8e8;border-radius:10px;padding:.45rem .55rem;background:#fff;font-size:.84rem;white-space:normal}
      .cg-caja-tipo.ingreso {color:#17643b}
      .cg-caja-tipo.egreso {color:#a32232}
      .cg-caja-tipo-estado {padding:.25rem .45rem;border-radius:999px;background:#e7e8ef;color:#505664;font-size:.7rem;font-weight:700}
      .cg-caja-tipo.ingreso[aria-checked="true"] .cg-caja-tipo-estado {background:#17643b;color:white}
      .cg-caja-tipo.egreso[aria-checked="true"] .cg-caja-tipo-estado {background:#a32232;color:white}
      .cg-caja-filtros-plegados,.cg-caja-vista .cg-caja-pendientes {border:1px solid #ddd8e8;border-radius:10px;background:#f5f6fb}
      .cg-caja-filtros-plegados summary,.cg-caja-pendientes summary {padding:.65rem .8rem;cursor:pointer;font-size:.88rem;font-weight:600}
      .cg-caja-filtros {display:grid;grid-template-columns:minmax(0,1fr);gap:.55rem;padding:.75rem;min-width:0}
      .cg-caja-filtros label {min-width:0;font-size:.85rem}
      .cg-caja-vista .cg-caja-filtros select,.cg-caja-vista .cg-caja-filtros input {box-sizing:border-box;width:100%;max-width:100%;min-height:44px;font-size:1rem;font-weight:400}
      .cg-caja-vista .cg-caja-dia,.cg-caja-vista .cg-caja-recibido {margin:0 0 .45rem;border-radius:10px}
      .cg-caja-vista .cg-caja-dia summary,.cg-caja-vista .cg-caja-recibido summary {padding:.65rem .8rem;font-size:.88rem}
      .cg-caja-vista .cg-caja-dia summary small {font-size:.8rem;line-height:1.3}
      .cg-caja-recibido-total {display:block;padding:.35rem .75rem}
      .cg-caja-vista [hidden] {display:none!important}
      .cg-caja-vista [role=status]:empty {display:none}
      .cg-caja-vista .cg-caja-pendientes article {margin:.5rem;padding:.75rem}
      .cg-caja-vista form {min-width:0}
      .cg-caja-vista form label {min-width:0;overflow-wrap:anywhere}
      .cg-caja-secundarias .cg-caja-gasto {background:#506399;color:#fff}
      .cg-caja-secundarias .cg-caja-pago {background:#efbc00;color:#25264a}
      .cg-caja-secundarias .cg-caja-entrega {background:#e3eafa;color:#25264a}
      .cg-caja-secundarias .cg-caja-cambio {background:#ffe8b8;color:#25264a}
      .cg-caja-secundarias button:hover {filter:brightness(.95)}
      .cg-caja-secundarias .cg-caja-gasto:hover {background:#506399}
      .cg-caja-secundarias .cg-caja-pago:hover {background:#efbc00}
      .cg-caja-secundarias .cg-caja-entrega:hover {background:#e3eafa}
      .cg-caja-secundarias .cg-caja-cambio:hover {background:#ffe8b8}
    `;
    const pendientes = nodo('details');
    pendientes.className = 'cg-caja-pendientes';
    pendientes.hidden = true;
    pendientes.append(nodo('summary','Pendientes'));
    const filtros = nodo('div');
    filtros.className = 'cg-caja-filtros';
    const filtrosPlegados = nodo('details');
    filtrosPlegados.className = 'cg-caja-filtros-plegados';
    filtrosPlegados.open = Boolean(filtrosCaja?.abierto);
    const tituloFiltros = nodo('summary','Filtros');
    filtrosPlegados.append(tituloFiltros,filtros);
    const cabeceraMovimientos = nodo('div');
    cabeceraMovimientos.className = 'cg-caja-mov-cabecera';
    const destinoActual = nodo('span');
    destinoActual.className = 'cg-caja-destino-activo';
    const tiposMovimiento = nodo('div');
    tiposMovimiento.className = 'cg-caja-tipos';
    let verIngresos = filtrosCaja?.ingresos ?? true;
    let verEgresos = filtrosCaja?.egresos ?? true;
    const crearInterruptor = (titulo, clase, activo, invertir) => {
      const botonTipo = boton('', () => {
        invertir();
        actualizar();
        pintarVista();
      });
      botonTipo.className = 'cg-caja-tipo ' + clase;
      botonTipo.setAttribute('role','switch');
      botonTipo.setAttribute('aria-label','Ver ' + titulo.toLowerCase());
      const etiqueta = nodo('span',titulo);
      const indicador = nodo('span');
      indicador.className = 'cg-caja-tipo-estado';
      botonTipo.append(etiqueta,indicador);
      function actualizar(){
        botonTipo.setAttribute('aria-checked',String(activo()));
        indicador.textContent = activo() ? 'ON' : 'OFF';
      }
      actualizar();
      return { botonTipo, actualizar };
    };
    const ingresos = crearInterruptor('Ingresos','ingreso',() => verIngresos,() => { verIngresos = !verIngresos; });
    const egresos = crearInterruptor('Egresos','egreso',() => verEgresos,() => { verEgresos = !verEgresos; });
    tiposMovimiento.append(ingresos.botonTipo,egresos.botonTipo);
    cabeceraMovimientos.append(nodo('h3','Movimientos'),destinoActual);
    const destinosHistoricos = [...new Set([destino,
      ...caja.movimientos.map(mov => mov.destino),
      ...caja.pagos.map(pago => pago.destino),
      ...caja.borradores.map(borrador => borrador.destino)
    ].filter(Boolean))].sort((a,b) => a.localeCompare(b,'es'));
    const filtroDestino = select([
      ['todos','Todos los destinos'], ...destinosHistoricos.map(d => [d,d]),
      ['sin-destino','Sin destino asignado']
    ]);
    const filtroMoneda = select([['todos','Todas las monedas'], ...MONEDAS.map(m => [m,m])]);
    const filtroDesde = input('date');
    const filtroHasta = input('date');
    filtroDestino.value = filtrosCaja?.destino ?? (destino && !soloPersonal ? destino : 'todos');
    if (!filtroDestino.value) filtroDestino.value = 'todos';
    filtroMoneda.value = filtrosCaja?.moneda ?? 'todos';
    filtroDesde.value = filtrosCaja?.desde ?? '';
    filtroHasta.value = filtrosCaja?.hasta ?? '';
    const guardarFiltros = () => ({
      destino:filtroDestino.value, ingresos:verIngresos, egresos:verEgresos,
      abierto:filtrosPlegados.open, moneda:filtroMoneda.value,
      desde:filtroDesde.value, hasta:filtroHasta.value
    });
    const coincideFiltro = mov => {
      const filtro = guardarFiltros();
      const fecha = fechaCaja(mov.fecha);
      return (filtro.destino === 'todos' || (filtro.destino === 'sin-destino' ? !mov.destino : mov.destino === filtro.destino)) &&
        (filtro.moneda === 'todos' || mov.moneda === filtro.moneda || (mov.tipo === 'cambio' && mov.monedaRecibida === filtro.moneda)) &&
        (!filtro.desde || (fecha && fecha >= filtro.desde)) &&
        (!filtro.hasta || (fecha && fecha <= filtro.hasta));
    };
    filtros.append(campo('Destino',filtroDestino),
      campo('Moneda',filtroMoneda),campo('Desde',filtroDesde),campo('Hasta',filtroHasta),
      boton('Restablecer filtros', () => {
        filtroDestino.value = destino && !soloPersonal ? destino : 'todos';
        filtroMoneda.value = 'todos';
        verIngresos = verEgresos = true;
        ingresos.actualizar();
        egresos.actualizar();
        filtroDesde.value = filtroHasta.value = '';
        pintarVista();
      }));
    for (const el of [filtroDestino,filtroMoneda,filtroDesde,filtroHasta]){
      el.addEventListener('change', pintarVista);
    }
    const vistaCaja = nodo('div');
    vistaCaja.className = 'cg-caja-vista';
    vistaCaja.append(saldos,acciones,formulario,estado,cabeceraMovimientos,tiposMovimiento,
      filtrosPlegados,recibidoCaja,pendientes,lista);
    panel.replaceChildren(estilo,vistaCaja);

    async function pedirCatalogo() {
      catalogo ||= await api('generalCajaCatalogo',{destino});
      return catalogo;
    }

    function guardarFormulario(items, etiqueta, enviar) {
      formulario.replaceChildren(...items);
      const form = nodo('form');
      form.append(...formulario.childNodes);
      const guardar = nodo('button',etiqueta);
      guardar.type = 'submit';
      form.append(guardar);
      formulario.append(form);
      const id = crypto.randomUUID();
      form.addEventListener('submit', async evento => {
        evento.preventDefault();
        guardar.disabled = true;
        estado.textContent = 'Guardando…';
        try {
          await enviar(id);
          if (vigente()) await mostrarCaja({api,destino,panel,vigente,soloPersonal,fondosVisibles:[...visibles],filtrosCaja:guardarFiltros()});
        } catch (error) {
          if (vigente()) estado.textContent = error.message;
          guardar.disabled = false;
        }
      });
    }

    function buscadorPersonas(personas, vacio, titulo = 'Responsable') {
      const filtro = input('search');
      filtro.placeholder = 'Buscar por nombre';
      const persona = select([['',vacio]]);
      function filtrar() {
        const elegido = persona.value;
        persona.replaceChildren(new Option(vacio,''));
        for (const item of personas) if (normal(item.nombre).includes(normal(filtro.value))) {
          persona.append(new Option(item.nombre,item.id));
        }
        if ([...persona.options].some(x => x.value === elegido)) persona.value = elegido;
      }
      filtro.addEventListener('input',filtrar);
      filtrar();
      return {persona, filtros:[campo('Buscar persona',filtro), campo(titulo,persona)]};
    }

    async function abrir(tipo, entrega = null, abonoAdmin = false) {
      estado.textContent = '';
      formulario.replaceChildren(nodo('p','Cargando formulario…'));
      try {
        const requierePersona = abonoAdmin || ['entrega','pago'].includes(tipo) || (tipo === 'gasto' && !caja.general);
        const registrarOrigen = tipo === 'abono';
        const opcionesFondo = tipo === 'gasto' ? FONDOS.filter(([id]) => id === 'coordinacion' || id === 'entretencion')
          : FONDOS;
        const fondo = select([...opcionesFondo,
          ...(saldoAnterior && ['gasto','pago','entrega','cambio'].includes(tipo) ? [['','Saldo disponible sin asignar']] : [])]);
        if (tipo === 'pago') fondo.value = 'proveedores';
        const fondoRecibido = select([...opcionesFondo, ...(tipo === 'cambio' ? [['','Saldo disponible sin asignar']] : [])]);
        const datos = requierePersona || registrarOrigen ? await pedirCatalogo() : null;
        if (!vigente()) return;
        const moneda = select((entrega ? [entrega.moneda] : MONEDAS).map(x=>[x,x]));
        const monto = input('number');
        monto.required = true;
        monto.min = '0.01';
        monto.step = '0.01';
        const concepto = input('text', entrega ? 'Devolución · ' + entrega.concepto : '');
        concepto.required = true;
        concepto.maxLength = 200;
        const grupo = select([['','Sin grupo asociado']]);
        if (tipo === 'pago' && destino) {
          const {grupos} = await api('generalGrupos',{destino});
          for (const item of grupos) grupo.append(new Option(item.nombre,item.id));
        }
        if (!vigente()) return;
        const comprobante = input('file');
        comprobante.accept = 'application/pdf,image/jpeg,image/png';
        comprobante.required = ['abono','gasto','cambio'].includes(tipo);
        const campos = [campo('Concepto',concepto)];
        if (tipo !== 'devolucion') campos.push(campo(tipo === 'cambio' ? 'Fondo de origen' : 'Fondo',fondo));
        const campoMoneda = campo(tipo === 'pago' ? 'Moneda que sale de Caja' : 'Moneda',moneda);
        const campoMonto = campo(tipo === 'pago' ? 'Monto previsto para este pago en ' + moneda.value : 'Monto',monto);
        if (tipo !== 'gasto') campos.push(campoMoneda,campoMonto);
        const monedaRecibida = select(MONEDAS.map(m => [m,m]));
        monedaRecibida.value = 'ARS';
        const montoRecibido = input('number');
        if (tipo === 'cambio') {
          montoRecibido.required = true;
          const tasa = nodo('p');
          const actualizarTasa = () => {
            montoRecibido.min = montoRecibido.step = monedaRecibida.value === 'CLP' ? '1' : '0.01';
            monedaRecibida.setCustomValidity(moneda.value === monedaRecibida.value ? 'Elige dos monedas distintas.' : '');
            const valor = Number(montoRecibido.value) / Number(monto.value);
            tasa.textContent = valor > 0 && Number.isFinite(valor)
              ? 'Tipo de cambio · 1 ' + moneda.value + ' = ' + valor.toLocaleString('es-CL',{maximumFractionDigits:8}) + ' ' + monedaRecibida.value : '';
          };
          for (const elemento of [moneda,monto,monedaRecibida,montoRecibido]) elemento.addEventListener('input',actualizarTasa);
          actualizarTasa();
          campoMoneda.firstChild.textContent = 'Moneda entregada';
          campoMonto.firstChild.textContent = 'Monto entregado';
          campos.push(campo('Fondo de destino',fondoRecibido),campo('Moneda recibida',monedaRecibida),campo('Monto recibido',montoRecibido),tasa);
        }
        const origen = registrarOrigen
          ? buscadorPersonas(datos.personas.filter(p => p.id !== caja.id), 'Rai Trai', 'Entregado por') : null;
        if (origen) campos.push(...origen.filtros);
        const monedaLocal = select(MONEDAS.map(m => [m,m]));
        const montoLocal = input('number');
        const archivoBancario = input('file');
        archivoBancario.accept = comprobante.accept;
        const detalleGasto = nodo('div');
        const salidaGasto = select([['original','Moneda de la compra'],['CLP','Cargo en pesos chilenos']]);
        if (tipo === 'gasto') {
          detalleGasto.append(
            campo('Monto cobrado por el banco en CLP', monto),
            campo('Comprobante bancario del cargo en CLP', archivoBancario)
          );
        }
        function configurarImportes() {
          monto.min = monto.step = moneda.value === 'CLP' ? '1' : '0.01';
          montoLocal.min = montoLocal.step = monedaLocal.value === 'CLP' ? '1' : '0.01';
          if (tipo !== 'gasto') return;
          salidaGasto.disabled = monedaLocal.value === 'CLP';
          if (salidaGasto.disabled) salidaGasto.value = 'original';
          const requiereBanco = salidaGasto.value === 'CLP';
          detalleGasto.hidden = !requiereBanco;
          monto.required = archivoBancario.required = requiereBanco;
          monto.disabled = archivoBancario.disabled = !requiereBanco;
          monto.min = monto.step = '1';
        }
        moneda.addEventListener('change',configurarImportes);
        monedaLocal.addEventListener('change',configurarImportes);
        salidaGasto.addEventListener('change',configurarImportes);
        configurarImportes();
        const fecha = input('date', new Intl.DateTimeFormat('sv-SE', {timeZone:'America/Santiago'}).format(new Date()));
        if (tipo === 'abono') {
          fecha.required = true;
          fecha.max = fecha.value;
          campos.push(campo('Fecha de recepción',fecha));
        }
        if (tipo === 'pago') campos.push(campo('Grupo asociado',grupo));
        if (tipo === 'gasto') {
          montoLocal.required = true;
          campos.push(campo('Moneda de la compra',monedaLocal),campo('Monto original',montoLocal),
            campo('Comprobante de la compra',comprobante),campo('Descontar de Caja en',salidaGasto),detalleGasto);
        } else if (comprobante.required) {
          campos.push(campo(tipo === 'cambio' ? 'Comprobante del cambio' : 'Comprobante de recepción',comprobante));
        }
        let persona;
        if (requierePersona) {
          const personas = datos.personas.filter(p => p.id !== caja.id &&
            (abonoAdmin ? p.general : tipo === 'gasto' ? p.puedeRecibirBorrador : true));
          const selector = buscadorPersonas(personas, tipo === 'pago' ? 'Pago directo' : 'Selecciona una persona');
          persona = selector.persona;
          persona.required = tipo !== 'pago';
          campos.push(...selector.filtros);
        }
        const proveedor = select([['','Selecciona un proveedor'],['otro','Otro proveedor'],
          ...(datos?.proveedores || []).map(x=>[`${x.tipo}:${x.id}`, `${x.nombre} · ${x.servicio}`])]);
        const monedaProveedor = select([['','Selecciona la moneda'],...MONEDAS.map(m => [m,m])]);
        const otro = input();
        const labelOtro = campo('Nombre del proveedor',otro);
        labelOtro.hidden = true;
        if (tipo === 'pago') {
          proveedor.required = true;
          monedaProveedor.required = true;
          proveedor.addEventListener('change',()=> {
            const item = datos.proveedores.find(x=>proveedor.value === x.tipo + ':' + x.id);
            monedaProveedor.value = item?.monedaObligacion || '';
            labelOtro.hidden = proveedor.value !== 'otro';
            otro.required = !labelOtro.hidden;
          });
          campos.splice(1,0,campo('Proveedor / servicio',proveedor),labelOtro,
            campo('Moneda del pago al proveedor',monedaProveedor));
          moneda.addEventListener('change',()=>{
            campoMonto.firstChild.textContent = 'Monto previsto para este pago en ' + moneda.value;
          });
        }
        guardarFormulario(campos,tipo === 'pago' ? 'Guardar pago pendiente' : 'Guardar',async id => {
          const [proveedorTipo, proveedorId] = proveedor.value.split(/:(.*)/s);
          await api('generalCajaGuardar',{
            id,tipo,destino,
            moneda:tipo === 'gasto' ? (archivoBancario.required ? 'CLP' : monedaLocal.value) : moneda.value,
            monto:tipo === 'gasto' && !archivoBancario.required ? montoLocal.value : monto.value,
            concepto:concepto.value,monedaProveedor:monedaProveedor.value,fondoRecibido:fondoRecibido.value,
            monedaRecibida:monedaRecibida.value,montoRecibido:montoRecibido.value,
            fondo:tipo === 'devolucion' ? '' : fondo.value,
            entregadoPorId:origen?.persona.value || '', monedaLocal:monedaLocal.value, montoLocal:montoLocal.value,
            archivoBancario:archivoBancario.required ? await archivoBase64(archivoBancario.files[0]) : null,
            fecha:tipo === 'abono' ? fecha.value : '', personaId:persona?.value || '',grupoId:grupo.value,entregaId:entrega?.id || '',
            proveedorTipo,proveedorId,proveedorNombre:otro.value,
            archivo:comprobante.required ? await archivoBase64(comprobante.files[0]) : null
          });
        });
      } catch (error) {
        if (vigente()) formulario.textContent = error.message;
      }
    }

    if (!soloPersonal && (caja.general || caja.admin)) {
      const recibir = boton(caja.admin ? 'Abonar a otro general' : 'Registrar dinero recibido',
        () => abrir('abono',null,caja.admin));
      recibir.className = 'cg-caja-recibir';
      acciones.append(recibir);
    }
    if (!soloPersonal && caja.general) {
      for (const [tipo,titulo] of [['gasto','Registrar gasto'],['pago','Pagar proveedor'],
        ['entrega','Entregar a coordinador'],['cambio','Cambiar moneda']]) {
        const accion = boton(titulo,()=>abrir(tipo));
        accion.className = 'cg-caja-' + tipo;
        secundarias.append(accion);
      }
    }
    if (!soloPersonal && caja.asistente && !caja.general) {
      secundarias.append(boton('Preparar gasto',()=>abrir('gasto')));
    }
    if (secundarias.childNodes.length) acciones.append(secundarias);
    if (!soloPersonal && caja.id && (caja.general || caja.admin)) {
      const auditoria = boton('Auditoría de Caja · Excel',()=>abrirAuditoriaCaja({api,destino,caja,vigente,vistaCaja,destinosHistoricos}));
      auditoria.style.cssText = 'width:100%;background:#edf2fa;color:#25264a;border:1px solid #aab7d3;border-radius:8px;min-height:44px;font-weight:600';
      acciones.append(auditoria);
    }

    const iniciados = new Map(caja.movimientos
      .filter(mov => mov.tipo === 'pago_iniciado' && mov.pagoId && !mov.archivado)
      .map(mov => [mov.pagoId,mov]));
    const pagosPorId = new Map(caja.pagos.map(pago => [pago.id,pago]));
    const ejecutadosPorPago = new Map(caja.movimientos.filter(mov => mov.tipo === 'pago_ejecutado' &&
      mov.pagoId && !mov.archivado).map(mov => [mov.pagoId,mov]));
    const esDelegado = pago => Boolean(pago && pago.generalId !== pago.responsableId);
    const nombreResponsable = pago => pago.responsableId === caja.id ? 'Tú' :
      pago.responsableNombre || 'Coordinador responsable';
    const nombreEmisor = pago => pago.generalId === caja.id ? 'Tú' :
      pago.generalNombre || 'Coordinador que entregó';
    const fondoPago = pago => esDelegado(pago) && pago.responsableId === caja.id
      ? '' : pago.fondo ?? iniciados.get(pago.id)?.fondo ?? 'proveedores';
    function fondoMovimiento(mov) {
      if (['entrega','pago_delegado'].includes(mov.tipo) && mov.receptorId === caja.id) return '';
      if (mov.tipo === 'devolucion' && mov.emisorId === caja.id) return '';
      const pago = pagosPorId.get(mov.pagoId);
      if (mov.tipo === 'pago_ejecutado' && esDelegado(pago) && mov.emisorId === caja.id) return '';
      return mov.fondo ?? iniciados.get(mov.pagoId)?.fondo;
    }
    const pagosPendientes = caja.pagos.filter(pago => pago.estado === 'pendiente');
    const pagosVinculados = new Set([
      ...pagosPendientes.map(pago => pago.id),
      ...caja.movimientos.filter(mov => mov.tipo === 'pago_ejecutado' && !mov.archivado).map(mov => mov.pagoId)
    ]);
    function pintarVista() {
      const resumenPendientes = nodo('summary','Pendientes');
      pendientes.replaceChildren(resumenPendientes);
      pendientes.hidden = true;
      for (const pago of pagosPendientes.filter(pago =>
        coincideFiltro(pago) && coincideFondo(fondoPago(pago)))) {
        const tarjeta = nodo('article');
        
        const nombreProveedor = String(
          pago.proveedor?.proveedorNombre ||
          pago.proveedor?.hotelNombre ||
          ''
        ).trim();
        
        const encabezado = nodo('h3');
        
        encabezado.style.cssText =
          'display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin:0;';
        
        encabezado.append(
          nodo('strong', nombreProveedor || 'Proveedor sin identificar'),
          ' · ',
          importeConFlecha(
            pago.monto,
            pago.moneda,
            'pendiente'
          )
        );
        
        tarjeta.append(encabezado,nodo('small',pago.destino || 'Sin destino asignado'));
        
        if (pago.concepto) {
          const asunto = nodo('p', pago.concepto);
        
          asunto.style.cssText =
            'font-weight:500;color:#506399;margin:.35rem 0;';
        
          tarjeta.append(asunto);
        }
        
        const estadoPago = nodo('small', esDelegado(pago)
          ? 'Pago delegado · Pendiente de ejecución' : 'Pago pendiente · Pago a proveedores');
        
        estadoPago.style.cssText =
          'color:#735200;font-weight:600;';
        
        tarjeta.append(estadoPago);
        if (esDelegado(pago)) {
          tarjeta.append(nodo('p','Responsable: ' + nombreResponsable(pago)),
            nodo('small','Entregado por: ' + nombreEmisor(pago)));
          if (pago.responsableId !== caja.id) tarjeta.append(nodo('small','La confirmación corresponde a quien recibió el dinero.'));
        }
        const inicio = iniciados.get(pago.id);
        if (fechaCaja(inicio?.fecha)) tarjeta.append(nodo('small','Iniciado el ' + fechaVisible(inicio.fecha)));
        if (pago.responsableId === caja.id) tarjeta.append(boton('Ingresar monto final y subir comprobantes',()=>{
          const monedaProveedor = select([['','Selecciona la moneda'],...MONEDAS.map(m => [m,m])]);
          monedaProveedor.value = pago.monedaPrevistaProveedor || pago.proveedor?.monedaObligacion || pago.moneda;
          monedaProveedor.required = true;
          const montoProveedor = input('number');
          montoProveedor.required = true;
          if (monedaProveedor.value === pago.moneda) montoProveedor.value = String(pago.monto);
          const monto = input('number');
          monto.min = monto.step = pago.moneda === 'CLP' ? '1' : '0.01';
          monto.max = String(pago.monto);
          const comprobante = input('file');
          comprobante.required = true;
          comprobante.accept = 'application/pdf,image/jpeg,image/png';
          const archivoBancario = input('file');
          archivoBancario.accept = comprobante.accept;
          const cargo = campo('Monto cobrado por el banco en CLP',monto);
          const respaldoBanco = campo('Comprobante bancario del cargo en CLP',archivoBancario);
          function configurarProveedor() {
            const distinta = monedaProveedor.value !== pago.moneda;
            const requiereBanco = distinta && pago.moneda === 'CLP';
            cargo.hidden = !distinta;
            cargo.firstChild.textContent = requiereBanco ? 'Monto cobrado por el banco en CLP'
              : 'Monto descontado de Caja en ' + pago.moneda;
            monto.required = distinta;
            monto.disabled = !distinta;
            respaldoBanco.hidden = archivoBancario.disabled = !requiereBanco;
            archivoBancario.required = requiereBanco;
            montoProveedor.min = montoProveedor.step = monedaProveedor.value === 'CLP' ? '1' : '0.01';
            if (distinta) montoProveedor.removeAttribute('max');
            else montoProveedor.max = String(pago.monto);
          }
          monedaProveedor.addEventListener('change',configurarProveedor);
          configurarProveedor();
          const forma = select(['EFECTIVO','TRANSFERENCIA','TARJETA','Envío Global66','OTRO'].map(x=>[x,x]));
          const remanente = nodo('p');
          function actualizarRemanente() {
            const salida = Number(monedaProveedor.value !== pago.moneda ? monto.value : montoProveedor.value);
            const dif = Number(pago.monto) - salida;
            remanente.textContent = esDelegado(pago) && salida > 0 && dif >= 0
              ? 'Remanente de la entrega que queda en tu caja: ' + dinero(dif,pago.moneda) : '';
          }
          for (const el of [monedaProveedor,montoProveedor,monto]) el.addEventListener('input',actualizarRemanente);
          monedaProveedor.addEventListener('change',actualizarRemanente);
          actualizarRemanente();
          guardarFormulario([campo('Moneda del pago al proveedor',monedaProveedor),
            campo('Monto pagado al proveedor',montoProveedor),campo('Comprobante del proveedor',comprobante),
            cargo,respaldoBanco,remanente,campo('Forma de pago',forma)], 'Confirmar pago', async id => {
            await api('generalCajaConfirmarPago',{id,pagoId:pago.id,monto:monto.required ? monto.value : montoProveedor.value,
              monedaProveedor:monedaProveedor.value,montoProveedor:montoProveedor.value,formaPago:forma.value,
              archivo:await archivoBase64(comprobante.files[0]),
              archivoBancario:archivoBancario.required ? await archivoBase64(archivoBancario.files[0]) : null});
          });
          montoProveedor.focus({preventScroll:true});
          formulario.scrollIntoView({block:'nearest',behavior:'smooth'});
        }));
        if (caja.id && [pago.generalId, pago.responsableId].includes(caja.id)) {
          tarjeta.append(boton('Eliminar pago pendiente',()=>{
            const aviso = pago.generalId !== pago.responsableId
              ? ' Los fondos entregados se podrán devolver desde el movimiento original.'
              : '';
            guardarFormulario([
              nodo('p', `¿Eliminar el pago pendiente «${pago.concepto}» por ${importeCaja(pago.monto,pago.moneda)}?` + aviso)
            ], 'Confirmar eliminación', async id => {
              await api('generalCajaEliminarPago',{id,pagoId:pago.id});
            });
            formulario.querySelector('button').focus();
          }));
        }
        pendientes.hidden = false;
        pendientes.append(tarjeta);
      }

      if (!soloPersonal) for (const borrador of caja.borradores.filter(item => coincideFiltro(item) && coincideFondo(item.fondo))) {
        const tarjeta = nodo('article');
        tarjeta.append(nodo('h3','Gasto pendiente de aprobación'),
          nodo('p',borrador.concepto + ' · ' + dinero(borrador.monto,borrador.moneda) + ' · ' + (borrador.destino || 'Sin destino asignado')),
          ...[true,false].map(aprobar => boton(aprobar ? 'Aprobar' : 'Rechazar', async () => {
            try {
              await api('generalCajaResolverBorrador',{id:crypto.randomUUID(),borradorId:borrador.id,aprobar});
              if (vigente()) await mostrarCaja({api,destino,panel,vigente,soloPersonal,fondosVisibles:[...visibles],filtrosCaja:guardarFiltros()});
            } catch(error) { estado.textContent = error.message; }
          })));
        pendientes.hidden = false;
        pendientes.append(tarjeta);
      }

      resumenPendientes.textContent = 'Pendientes · ' + (pendientes.childElementCount - 1);

      const movimientosBase = caja.movimientos
        .filter(coincideFiltro)
        .filter(mov => coincideFondo(fondoMovimiento(mov)) ||
          (mov.tipo === 'cambio' && mov.fondoRecibido != null && coincideFondo(mov.fondoRecibido)))
        .filter(mov => mov.tipo !== 'pago_iniciado' || mov.archivado || !mov.pagoId || !pagosVinculados.has(mov.pagoId))
        .sort((a,b) => fechaCaja(b.fecha).localeCompare(fechaCaja(a.fecha)));

      destinoActual.textContent = filtroDestino.options[filtroDestino.selectedIndex]?.textContent || 'Todos los destinos';
      const movimientos = movimientosBase.filter(mov => {
        if (verIngresos && verEgresos) return true;
        if (mov.archivado || mov.tipo === 'cambio') return false;
        const sentido = sentidoMovimiento(mov);
        // Los pagos ejecutados por un delegado se pueden consultar en Egresos
        // como respaldo, aunque no se descuenten otra vez del dinero del general.
        return (verIngresos && sentido === 'ingreso') ||
          (verEgresos && (sentido === 'egreso' || mov.tipo === 'pago_ejecutado'));
      });
      const recibidoPorFondo = new Map();
      const abonos = movimientos.filter(mov => ['abono','entrega','pago_delegado'].includes(mov.tipo) && !mov.archivado && sentidoMovimiento(mov) === 'ingreso');
      for (const mov of abonos) {
        const fondo = nombreFondo(fondoMovimiento(mov));
        if (!recibidoPorFondo.has(fondo)) recibidoPorFondo.set(fondo,new Map());
        acumularCaja(recibidoPorFondo.get(fondo),mov.moneda,mov.monto);
      }
      recibidoCaja.hidden = !verIngresos || !abonos.length;
      if (recibidoCaja.hidden) recibidoCaja.open = false;
      const resumenRecibido = nodo('summary');
      resumenRecibido.append(nodo('strong','Dinero recibido · ' + abonos.length));
      recibidoCaja.replaceChildren(resumenRecibido);
      for (const [fondo,totales] of recibidoPorFondo) {
        const linea = nodo('small', fondo + ' · ');
        linea.append(...resumenImportes(totales,'ingreso'));
        linea.className = 'cg-caja-recibido-total';
        recibidoCaja.append(linea);
      }
      for (const mov of abonos) {
        const abono = nodo('article', fechaVisible(mov.fecha) + ' · ' + (mov.destino || 'Sin destino asignado') + ' · ' + (mov.concepto || 'Abono recibido') + ' · ');
        abono.append(importeConFlecha(mov.monto,mov.moneda,'ingreso'));
        const pago = pagosPorId.get(mov.pagoId);
        if (mov.entregadoPor?.nombre) abono.append(nodo('p','Entregado por ' + mov.entregadoPor.nombre));
        else if (esDelegado(pago)) abono.append(nodo('p','Entregado por ' + nombreEmisor(pago) + ' · Pago delegado'));
        else if (mov.tipo === 'entrega') abono.append(nodo('p','Traspaso de otro coordinador'));
        if (mov.comprobante) abono.append(botonComprobante(mov,'principal','Ver comprobante'));
        recibidoCaja.append(abono);
      }
      if (!abonos.length) recibidoCaja.append(nodo('article','Sin abonos registrados en esta vista.'));

      const diasAbiertos = new Set([...lista.querySelectorAll('.cg-caja-dia[open]')].map(dia => dia.dataset.fecha));
      lista.replaceChildren();
      const dias = new Map();
      for (const mov of movimientos) {
        const fecha = fechaCaja(mov.fecha);
        if (!dias.has(fecha)) dias.set(fecha,[]);
        dias.get(fecha).push(mov);
      }
      for (const [fecha,movs] of dias) {
        const dia = nodo('details');
        dia.className = 'cg-caja-dia';
        dia.dataset.fecha = fecha;
        dia.open = diasAbiertos.has(fecha);
        const encabezado = nodo('summary');
        encabezado.append(nodo('strong', fechaVisible(fecha) + ' · ' + movs.length +
          (movs.length === 1 ? ' movimiento' : ' movimientos')));
        dia.append(encabezado,...movs.map(tarjetaMovimiento));
        lista.append(dia);
      }
      if (!movimientos.length) lista.append(nodo('p',!verIngresos && !verEgresos
        ? 'Activa Ingresos o Egresos para ver los movimientos.' : 'Sin movimientos para esta vista.'));
    }

    function resumenImportes(totales, sentido) {
      return [...totales].flatMap(([moneda,monto],i) =>
        [...(i ? [' · '] : []),importeConFlecha(monto,moneda,sentido)]);
    }

    function sentidoMovimiento(mov) {
      if (mov.archivado) return '';
      if (mov.tipo === 'pago_iniciado') return 'pendiente';
      // Una entrega de fondos a un delegado ya salió de Caja del general.
      // El pago efectivo del delegado solo descuenta de la caja de quien paga.
      if (mov.receptorId && mov.receptorId === caja.id) return 'ingreso';
      if (mov.emisorId && mov.emisorId === caja.id) return 'egreso';
      if (mov.emisorId || mov.receptorId) return '';
      // Compatibilidad con registros que no tienen ambos identificadores.
      if (mov.tipo === 'abono') return 'ingreso';
      if (['gasto','cambio'].includes(mov.tipo)) return 'egreso';
      return '';
    }

    function botonComprobante(mov,clase,titulo) {
      return boton(titulo,async()=>{
        try { descargar(await api('generalCajaComprobante',{movimientoId:mov.id,clase})); }
        catch(error) { estado.textContent = error.message; }
      });
    }

    function tarjetaMovimiento(mov) {
      const detalle = nodo('details');
      detalle.className = 'cg-caja-mov';
    
      const resumen = nodo('summary');
      const tipo = etiquetaMovimiento[mov.tipo] || mov.tipo;
      const fondo = nombreFondo(fondoMovimiento(mov));
    
      // Identificar pagos a proveedores
      const esPagoProveedor = [
        'pago_ejecutado',
        'pago_iniciado',
        'pago_delegado'
      ].includes(mov.tipo);
    
      const pagoVinculado = esPagoProveedor
        ? caja.pagos.find(pago => pago.id === mov.pagoId)
        : null;
    
      const proveedor = pagoVinculado?.proveedor;
    
      const nombreProveedor = String(
        proveedor?.proveedorNombre ||
        proveedor?.hotelNombre ||
        mov.proveedor?.proveedorNombre ||
        mov.proveedor?.hotelNombre ||
        mov.proveedorNombre ||
        mov.hotelNombre ||
        ''
      ).trim();
    
      // Priorizar el proveedor sobre el concepto del pago
      const titulo = esPagoProveedor
        ? nombreProveedor || 'Proveedor sin identificar'
        : mov.concepto || tipo;
    
      resumen.append(
        nodo('strong', titulo),
        ' · ',
        importeConFlecha(
          mov.monto,
          mov.moneda,
          sentidoMovimiento(mov)
        )
      );
    
      if (mov.tipo === 'cambio') {
        resumen.append(
          ' → ',
          importeConFlecha(
            mov.montoRecibido,
            mov.monedaRecibida,
            mov.archivado ? '' : 'ingreso'
          )
        );
      }
    
      // Mostrar el asunto debajo del proveedor,
      // incluso cuando el movimiento está cerrado.
      if (
        esPagoProveedor &&
        mov.concepto &&
        normal(mov.concepto) !== normal(nombreProveedor)
      ) {
        const asunto = nodo('small', mov.concepto);
    
        asunto.style.cssText =
          'font-size:.85rem;font-weight:500;color:#506399;';
    
        resumen.append(asunto);
      }
    
      resumen.append(
        nodo(
          'small',
          tipo + ' · ' + fondo + ' · ' + (mov.destino || 'Sin destino asignado') +
          (mov.archivado ? ' · Archivado' : '') +
          (
            mov.tipo === 'pago_delegado'
              ? (pagoVinculado?.estado === 'cancelado' ? ' · Pago cancelado'
                : pagoVinculado?.estado === 'pagado' ? ' · Pagado' : ' · Pendiente de ejecución')
              : mov.tipo === 'pago_ejecutado' && esDelegado(pagoVinculado) && mov.emisorId !== caja.id
                ? ' · Respaldo, sin nuevo egreso' : ''
          )
        )
      );
    
      const tarjeta = nodo('article');
    
      detalle.append(resumen, tarjeta);
    
      tarjeta.append(
        nodo('p', fechaVisible(mov.fecha))
      );
    
      if (esDelegado(pagoVinculado)) {
        tarjeta.append(nodo('p','Entregado por: ' + nombreEmisor(pagoVinculado)),
          nodo('p','Responsable: ' + nombreResponsable(pagoVinculado)));
        if (mov.tipo === 'pago_delegado') {
          const ejecutado = ejecutadosPorPago.get(mov.pagoId);
          if (pagoVinculado.estado === 'pagado') {
            const pagado = Number(pagoVinculado.pagado || 0);
            const factor = mov.moneda === 'CLP' ? 1 : 100;
            const devuelto = Number(mov.unidadesDevueltas || 0) / factor;
            const disponibleEntrega = Math.max(0,(Number(mov.unidades) - Number(pagoVinculado.unidadesPagadas || 0) - Number(mov.unidadesDevueltas || 0))/factor);
            tarjeta.append(nodo('p','Desembolso real: ' + dinero(pagado,mov.moneda)));
            if (ejecutado?.monedaProveedor && ejecutado.monedaProveedor !== mov.moneda) {
              tarjeta.append(nodo('p','Pago al proveedor: ' + dinero(ejecutado.montoProveedor,ejecutado.monedaProveedor)));
            }
            if (devuelto > 0) tarjeta.append(nodo('p','Devuelto: ' + dinero(devuelto,mov.moneda)));
            tarjeta.append(nodo('p','Remanente de entrega sin devolver: ' + dinero(disponibleEntrega,mov.moneda)),
              nodo('small','El remanente pudo utilizarse después; consulta el saldo actual del receptor.'));
            if (ejecutado?.comprobante) tarjeta.append(botonComprobante(ejecutado,'principal','Ver comprobante del proveedor'));
          }
        }
      }
      if (mov.grupos?.length) {
        tarjeta.append(
          nodo(
            'p',
            'Grupos · ' +
            mov.grupos.map(g => g.nombre).join(' / ')
          )
        );
      }
    
      const inicio = mov.tipo === 'pago_ejecutado'
        ? iniciados.get(mov.pagoId)
        : null;
    
      if (inicio) {
        tarjeta.append(
          nodo(
            'p',
            'Iniciado el ' + fechaVisible(inicio.fecha) +
            ' · ' + importeCaja(inicio.monto, inicio.moneda)
          )
        );
      }
    
      // Identificación del proveedor en el detalle
      if (esPagoProveedor && nombreProveedor) {
        const lineaProveedor = nodo('p');
    
        lineaProveedor.append(
          nodo('strong', 'Proveedor: '),
          nombreProveedor
        );
    
        tarjeta.append(lineaProveedor);
      }
    
      if (mov.tipo === 'cambio') {
        tarjeta.append(
          nodo(
            'p',
            'Recibido en ' +
            nombreFondo(mov.fondoRecibido ?? mov.fondo) +
            ' · ' +
            dinero(mov.montoRecibido, mov.monedaRecibida)
          )
        );
      }
    
      if (mov.fondo) {
        tarjeta.append(
          nodo('p', nombreFondo(mov.fondo))
        );
      }
    
      if (mov.entregadoPor) {
        tarjeta.append(
          nodo('p', 'Entregado por ' + mov.entregadoPor.nombre)
        );
      }
    
      if (mov.compraLocal) {
        tarjeta.append(
          nodo(
            'p',
            'Compra local · ' +
            dinero(
              mov.compraLocal.monto,
              mov.compraLocal.moneda
            )
          )
        );
      }
    
      if (
        mov.monedaProveedor &&
        mov.monedaProveedor !== mov.moneda
      ) {
        tarjeta.append(
          nodo(
            'p',
            'Pagado al proveedor · ' +
            dinero(mov.montoProveedor, mov.monedaProveedor)
          )
        );
      }
    
      for (const [visible, clase, titulo] of [
        [
          mov.comprobante,
          'principal',
          mov.compraLocal
            ? 'Ver comprobante de compra'
            : mov.tipo === 'pago_ejecutado'
              ? 'Ver comprobante del proveedor'
              : 'Ver comprobante'
        ],
        [
          mov.comprobanteBancario,
          'bancario',
          'Ver comprobante bancario'
        ]
      ]) {
        if (visible) {
          tarjeta.append(
            botonComprobante(mov, clase, titulo)
          );
        }
      }
    
      if (
        mov.tipo === 'pago_ejecutado' &&
        mov.emisorId === caja.id &&
        !mov.archivado &&
        mov.estadoAbonoVinculado !== 'ARCHIVADO'
      ) {
        tarjeta.append(
          boton('Corregir desembolso de Caja', () => {
            const monto = input('number', String(mov.monto));
    
            monto.required = true;
            monto.min = monto.step =
              mov.moneda === 'CLP' ? '1' : '0.01';
    
            const motivo = input();
    
            motivo.required = true;
            motivo.maxLength = 200;
    
            guardarFormulario(
              [
                campo('Desembolso de Caja en ' + mov.moneda, monto),
                campo('Motivo', motivo)
              ],
              'Guardar desembolso',
              async id => {
                await api('generalCajaCorregir', {
                  id,
                  movimientoId: mov.id,
                  version: mov.versionCorreccion || 0,
                  corregirDesembolso: true,
                  monto: monto.value,
                  motivo: motivo.value
                });
              }
            );
    
            formulario.scrollIntoView({
              block: 'nearest',
              behavior: 'smooth'
            });
          })
        );
      }
    
      if (mov.archivado) {
        tarjeta.append(
          nodo(
            'p',
            'Archivado · ' + (mov.motivoCorreccion || '')
          )
        );
      }
    
      if (
        !soloPersonal &&
        caja.general &&
        mov.actor?.id === caja.id &&
        !mov.archivado &&
        ['abono', 'gasto', 'entrega', 'cambio'].includes(mov.tipo) &&
        !mov.pagoId &&
        !mov.abonoId &&
        !mov.unidadesDevueltas &&
        !mov.entregaId
      ) {
        for (const archivar of [false, true]) {
          tarjeta.append(
            boton(archivar ? 'Archivar' : 'Editar', () => {
              const motivo = input();
    
              motivo.required = true;
              motivo.maxLength = 200;
    
              const recibido = input(
                'number',
                String(mov.montoRecibido ?? '')
              );
    
              recibido.min = recibido.step =
                mov.monedaRecibida === 'CLP' ? '1' : '0.01';
    
              recibido.required = mov.tipo === 'cambio';
    
              const concepto = input('text', mov.concepto);
              concepto.required = true;
    
              const monto = input('number', String(mov.monto));
    
              monto.min = monto.step =
                mov.moneda === 'CLP' ? '1' : '0.01';
    
              monto.required = true;
    
              guardarFormulario(
                [
                  nodo(
                    'p',
                    `${archivar ? 'Archivar' : 'Editar'} · ${mov.concepto} · ${dinero(mov.monto, mov.moneda)}`
                  ),
    
                  ...(!archivar
                    ? [
                        campo('Concepto', concepto),
                        campo('Monto en ' + mov.moneda, monto)
                      ]
                    : []),
    
                  ...(!archivar && mov.tipo === 'cambio'
                    ? [
                        campo(
                          'Monto recibido en ' + mov.monedaRecibida,
                          recibido
                        )
                      ]
                    : []),
    
                  campo('Motivo', motivo)
                ],
    
                archivar
                  ? 'Confirmar archivo'
                  : 'Guardar corrección',
    
                async id => {
                  await api('generalCajaCorregir', {
                    id,
                    movimientoId: mov.id,
                    version: mov.versionCorreccion || 0,
                    archivar,
                    motivo: motivo.value,
                    montoRecibido: recibido.value,
                    concepto: concepto.value,
                    monto: monto.value
                  });
                }
              );
    
              formulario.scrollIntoView({
                block: 'nearest',
                behavior: 'smooth'
              });
            })
          );
        }
      }
    
      if (
        !mov.archivado &&
        ['entrega', 'pago_delegado'].includes(mov.tipo)
      ) {
        const pago = caja.pagos.find(
          x => x.id === mov.pagoId
        );
    
        const disponible =
          mov.unidades -
          (mov.unidadesDevueltas || 0) -
          (pago?.unidadesPagadas || 0);
    
        if (
          disponible > 0 &&
          (!pago || ['pagado', 'cancelado'].includes(pago.estado))
        ) {
          tarjeta.append(
            boton(
              'Registrar devolución',
              () => abrir('devolucion', mov)
            )
          );
        }
      }
    
      return detalle;
    }

    pintarVista();
  } catch (error) {
    if (vigente()) panel.textContent = error.message;
  }
}
