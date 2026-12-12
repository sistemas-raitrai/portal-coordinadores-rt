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
const nombreFondo = clave => FONDOS.find(([id]) => id === String(clave).split(':')[0])?.[1] || 'Saldo anterior';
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

export async function mostrarCaja({ api, destino = '', panel, vigente = () => true, soloPersonal = false, fondosVisibles, filtrosCaja }) {
  panel.textContent = 'Cargando Caja…';
  let catalogo;
  try {
    const caja = await api('generalCaja',{destino});
    if (!vigente()) return;
    const mostrarSaldos = saldos => Object.entries(saldos || {})
      .map(([moneda,monto]) => importeCaja(monto,moneda)).join('\n') || 'Sin saldo registrado.';
    const saldoAnterior = Object.values(caja.saldoAnterior || {}).some(monto => monto > 0);
    const saldos = nodo('div');
    saldos.className = 'cg-caja-saldos';
    const saldoGlobal = nodo('article');
    saldoGlobal.append(nodo('h3','Saldo disponible global'), nodo('p',mostrarSaldos(caja.saldos)));
    if (!soloPersonal && caja.general) saldos.append(saldoGlobal);
    const filtrarFondos = !soloPersonal && caja.general && Boolean(caja.saldosPorFondo);
    const tarjetas = filtrarFondos
      ? [...FONDOS.map(([id,titulo]) => [id, titulo,
          caja.saldosPorFondo[id]]), ...(saldoAnterior ? [['anterior','Saldo anterior',caja.saldoAnterior]] : [])]
      : [['','Saldo disponible',caja.saldos]];
    const claveVista = 'raitrai-caja-fondos:' + (caja.id || '');
    let seleccion = fondosVisibles;
    if (seleccion == null && filtrarFondos) {
      try { seleccion = JSON.parse(localStorage.getItem(claveVista)); } catch {}
    }
    const visibles = new Set(Array.isArray(seleccion) ? seleccion : tarjetas.map(([id]) => id));
    const coincideFondo = fondo => !filtrarFondos || visibles.has(String(fondo || '').split(':')[0] || 'anterior');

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
      saldos.append(tarjeta);
    }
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
      .cg-caja-filtros {display:grid;gap:.65rem;grid-template-columns:repeat(auto-fit,minmax(min(100%,140px),1fr));margin:12px 0}
      .cg-caja-filtros label {min-width:0}
      .cg-caja-filtros select,.cg-caja-filtros input {box-sizing:border-box;max-width:100%}
      .cg-caja-resumen-destino {display:grid;gap:.5rem;grid-template-columns:repeat(auto-fit,minmax(min(100%,130px),1fr));margin:12px 0}
      .cg-caja-resumen-destino article {padding:12px;border:1px solid #ddd8e8;border-radius:12px}
      .cg-caja-resumen-destino small {display:block}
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
    const pendientes = nodo('div');
    pendientes.className = 'cg-caja-pendientes';
    pendientes.hidden = true;
    pendientes.append(nodo('h3','Pendientes'));
    const filtros = nodo('div');
    filtros.className = 'cg-caja-filtros';
    const resumenDestino = nodo('div');
    resumenDestino.className = 'cg-caja-resumen-destino';
    const destinosHistoricos = [...new Set([destino,
      ...caja.movimientos.map(mov => mov.destino),
      ...caja.pagos.map(pago => pago.destino),
      ...caja.borradores.map(borrador => borrador.destino)
    ].filter(Boolean))].sort((a,b) => a.localeCompare(b,'es'));
    const filtroDestino = select([
      ['todos','Todos los destinos'], ...destinosHistoricos.map(d => [d,d]),
      ['sin-destino','Sin destino asignado']
    ]);
    const filtroTipo = select([['todos','Todos los movimientos'],['ingreso','Ingresos'],
      ['egreso','Egresos'],['cambio','Cambios de moneda']]);
    const filtroMoneda = select([['todos','Todas las monedas'], ...MONEDAS.map(m => [m,m])]);
    const filtroDesde = input('date');
    const filtroHasta = input('date');
    filtroDestino.value = filtrosCaja?.destino ?? (destino && !soloPersonal ? destino : 'todos');
    if (!filtroDestino.value) filtroDestino.value = 'todos';
    filtroTipo.value = filtrosCaja?.tipo ?? 'todos';
    filtroMoneda.value = filtrosCaja?.moneda ?? 'todos';
    filtroDesde.value = filtrosCaja?.desde ?? '';
    filtroHasta.value = filtrosCaja?.hasta ?? '';
    const guardarFiltros = () => ({
      destino:filtroDestino.value, tipo:filtroTipo.value, moneda:filtroMoneda.value,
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
    filtros.append(campo('Destino de los movimientos',filtroDestino),campo('Ingresos / egresos',filtroTipo),
      campo('Moneda',filtroMoneda),campo('Desde',filtroDesde),campo('Hasta',filtroHasta),
      boton('Restablecer filtros', () => {
        filtroDestino.value = destino && !soloPersonal ? destino : 'todos';
        filtroTipo.value = filtroMoneda.value = 'todos';
        filtroDesde.value = filtroHasta.value = '';
        pintarVista();
      }));
    for (const el of [filtroDestino,filtroTipo,filtroMoneda,filtroDesde,filtroHasta]){
      el.addEventListener('change', pintarVista);
    }
    panel.replaceChildren(estilo,saldos,acciones,formulario,estado,filtros,resumenDestino,recibidoCaja,pendientes,lista);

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
          ...(saldoAnterior && ['gasto','pago','entrega'].includes(tipo) ? [['','Saldo anterior']] : [])]);
        if (tipo === 'pago') fondo.value = 'proveedores';
        const fondoRecibido = select(opcionesFondo);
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

    const iniciados = new Map(caja.movimientos
      .filter(mov => mov.tipo === 'pago_iniciado' && mov.pagoId && !mov.archivado)
      .map(mov => [mov.pagoId,mov]));
    const pagosPendientes = caja.pagos.filter(pago => pago.estado === 'pendiente');
    const pagosVinculados = new Set([
      ...pagosPendientes.map(pago => pago.id),
      ...caja.movimientos.filter(mov => mov.tipo === 'pago_ejecutado' && !mov.archivado).map(mov => mov.pagoId)
    ]);
    function pintarVista() {
      pendientes.replaceChildren(nodo('h3','Pendientes'));
      pendientes.hidden = true;
      for (const pago of pagosPendientes.filter(pago =>
        coincideFiltro(pago) && coincideFondo(pago.fondo ?? iniciados.get(pago.id)?.fondo ?? 'proveedores'))) {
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
        
        const estadoPago = nodo('small', 'Pago pendiente · Pago a proveedores');
        
        estadoPago.style.cssText =
          'color:#735200;font-weight:600;';
        
        tarjeta.append(estadoPago);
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
          guardarFormulario([campo('Moneda del pago al proveedor',monedaProveedor),
            campo('Monto pagado al proveedor',montoProveedor),campo('Comprobante del proveedor',comprobante),
            cargo,respaldoBanco,campo('Forma de pago',forma)], 'Confirmar pago', async id => {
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

      const movimientosBase = caja.movimientos
        .filter(coincideFiltro)
        .filter(mov => coincideFondo(mov.fondo ?? iniciados.get(mov.pagoId)?.fondo) ||
          (mov.tipo === 'cambio' && mov.fondoRecibido != null && coincideFondo(mov.fondoRecibido)))
        .filter(mov => mov.tipo !== 'pago_iniciado' || mov.archivado || !mov.pagoId || !pagosVinculados.has(mov.pagoId))
        .sort((a,b) => fechaCaja(b.fecha).localeCompare(fechaCaja(a.fecha)));

      const ingresosDestino = new Map(), egresosDestino = new Map();
      let cambiosDestino = 0;
      for (const mov of movimientosBase){
        if (mov.archivado) continue;
        if (mov.tipo === 'cambio') { cambiosDestino++; continue; }
        const sentido = sentidoMovimiento(mov);
        if (sentido === 'ingreso') acumularCaja(ingresosDestino,mov.moneda,mov.monto);
        if (sentido === 'egreso') acumularCaja(egresosDestino,mov.moneda,mov.monto);
      }
      resumenDestino.replaceChildren();
      for (const [titulo, total, sentido] of [
        ['Ingresos de la vista', ingresosDestino, 'ingreso'],
        ['Egresos de la vista', egresosDestino, 'egreso']
      ]){
        const tarjeta = nodo('article');
        tarjeta.append(nodo('h3',titulo));
        tarjeta.append(...(total.size ? [...total].map(([moneda,monto]) => {
          const linea = nodo('small'); linea.append(importeConFlecha(monto,moneda,sentido)); return linea;
        }) : [nodo('small','Sin movimientos')]));
        resumenDestino.append(tarjeta);
      }
      const cambios = nodo('article');
      cambios.append(nodo('h3','Cambios de moneda'),nodo('p',String(cambiosDestino)),
        nodo('small','Se muestran aparte de ingresos y egresos.'));
      resumenDestino.append(cambios);

      const movimientos = movimientosBase.filter(mov => {
        if (filtroTipo.value === 'todos') return true;
        if (mov.archivado) return false;
        if (filtroTipo.value === 'cambio') return mov.tipo === 'cambio';
        return mov.tipo !== 'cambio' && sentidoMovimiento(mov) === filtroTipo.value;
      });
      const recibidoPorFondo = new Map();
      const abonos = movimientos.filter(mov => mov.tipo === 'abono' && !mov.archivado && sentidoMovimiento(mov) === 'ingreso');
      for (const mov of abonos) {
        const fondo = nombreFondo(mov.fondo);
        if (!recibidoPorFondo.has(fondo)) recibidoPorFondo.set(fondo,new Map());
        acumularCaja(recibidoPorFondo.get(fondo),mov.moneda,mov.monto);
      }
      const resumenRecibido = nodo('summary');
      resumenRecibido.append(nodo('strong','Dinero recibido'));
      for (const [fondo,totales] of recibidoPorFondo) {
        const linea = nodo('small', fondo + ' · ');
        linea.append(...resumenImportes(totales,'ingreso'));
        resumenRecibido.append(linea);
      }
      recibidoCaja.replaceChildren(resumenRecibido);
      for (const mov of abonos) {
        const abono = nodo('article', fechaVisible(mov.fecha) + ' · ' + (mov.destino || 'Sin destino asignado') + ' · ' + (mov.concepto || 'Abono recibido') + ' · ');
        abono.append(importeConFlecha(mov.monto,mov.moneda,'ingreso'));
        if (mov.entregadoPor?.nombre) abono.append(nodo('p','Entregado por ' + mov.entregadoPor.nombre));
        if (mov.comprobante) abono.append(botonComprobante(mov,'principal','Ver comprobante'));
        recibidoCaja.append(abono);
      }
      if (!abonos.length) recibidoCaja.append(nodo('article','Sin abonos registrados en esta vista.'));

      lista.replaceChildren(nodo('h3','Movimientos'));
      const dias = new Map();
      for (const mov of movimientos) {
        const fecha = fechaCaja(mov.fecha);
        if (!dias.has(fecha)) dias.set(fecha,[]);
        dias.get(fecha).push(mov);
      }
      for (const [fecha,movs] of dias) {
        const dia = nodo('details');
        dia.className = 'cg-caja-dia';
        dia.open = lista.children.length === 1;
        const encabezado = nodo('summary');
        encabezado.append(nodo('strong', fechaVisible(fecha) + ' · ' + movs.length +
          (movs.length === 1 ? ' movimiento' : ' movimientos')));
        const ingresos = new Map();
        const egresos = new Map();
        let cambios = 0;
        for (const mov of movs) {
          const sentido = sentidoMovimiento(mov);
          if (sentido === 'ingreso') acumularCaja(ingresos,mov.moneda,mov.monto);
          if (sentido === 'egreso' && mov.tipo !== 'cambio') acumularCaja(egresos,mov.moneda,mov.monto);
          if (mov.tipo === 'cambio' && !mov.archivado) cambios++;
        }
        for (const [titulo,totales,sentido] of [['Ingresos',ingresos,'ingreso'],['Egresos',egresos,'egreso']]) {
          if (!totales.size) continue;
          const linea = nodo('small',titulo + ' · ');
          linea.append(...resumenImportes(totales,sentido));
          encabezado.append(linea);
        }
        if (cambios) encabezado.append(nodo('small',cambios + (cambios === 1 ? ' cambio de moneda' : ' cambios de moneda')));
        dia.append(encabezado,...movs.map(tarjetaMovimiento));
        lista.append(dia);
      }
      if (!movimientos.length) lista.append(nodo('p','Sin movimientos registrados.'));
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
      const fondo = nombreFondo(
        mov.fondo ?? iniciados.get(mov.pagoId)?.fondo
      );
    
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
        ''
      ).trim();
    
      // Priorizar el proveedor sobre el concepto del pago
      const titulo = esPagoProveedor
        ? nombreProveedor || mov.concepto || tipo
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
        nombreProveedor &&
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
            mov.tipo === 'pago_delegado' &&
            pagoVinculado?.estado === 'cancelado'
              ? ' · Pago eliminado'
              : ''
          )
        )
      );
    
      const tarjeta = nodo('article');
    
      detalle.append(resumen, tarjeta);
    
      tarjeta.append(
        nodo('p', fechaVisible(mov.fecha))
      );
    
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
