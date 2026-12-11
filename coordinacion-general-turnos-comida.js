import { db } from './firebase-init-portal.js';
import { doc, getDocFromServer, runTransaction }
  from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-firestore.js';

const servicios = [
  ['almuerzo', 'Almuerzo', 'ALMUERZO HOTEL', ['12:30', '13:30', '14:30']],
  ['cena', 'Cena', 'CENA HOTEL', ['19:30', '20:30', '21:30']]
];

function minutosHoraTurno(hora){
  if (typeof hora !== 'string' || !/^([01]\d|2[0-3]):[0-5]\d$/.test(hora)) return null;
  const [horas, minutos] = hora.split(':').map(Number);
  return horas * 60 + minutos;
}

function sincronizarComidasDelDia(actividades, comidas){
  const dia = Array.isArray(actividades) ? actividades.slice() : [];
  const pendientes = [];
  let actualizadas = 0;

  for (const { nombre, hora } of comidas){
    const indices = [];
    dia.forEach((actividad, indice) => {
      const titulo = String(actividad?.actividad || actividad?.servicioNombre || '')
        .trim().replace(/\s+/g, ' ').toUpperCase();
      if (titulo === nombre) indices.push(indice);
    });

    if (indices.length !== 1){
      pendientes.push(`${nombre}: ${indices.length ? 'actividad duplicada' : 'actividad no encontrada'}`);
      continue;
    }

    const indice = indices[0];
    const actividad = dia[indice];
    const nuevoInicio = minutosHoraTurno(hora);
    if (nuevoInicio === null){
      pendientes.push(`${nombre}: horario de turno inválido`);
      continue;
    }
    if (actividad.horaInicio === hora) continue;

    const inicio = minutosHoraTurno(actividad.horaInicio);
    const fin = minutosHoraTurno(actividad.horaFin);
    const actualizada = { ...actividad, horaInicio: hora };
    if (inicio !== null && fin !== null){
      const duracion = (fin - inicio + 1440) % 1440;
      const nuevoFin = (nuevoInicio + duracion) % 1440;
      actualizada.horaFin = [
        Math.floor(nuevoFin / 60),
        nuevoFin % 60
      ].map(valor => String(valor).padStart(2, '0')).join(':');
    } else if (actividad.horaFin){
      pendientes.push(`${nombre}: no se pudo calcular la duración anterior`);
      continue;
    }

    dia[indice] = actualizada;
    actualizadas++;
  }

  return { dia, actualizadas, pendientes };
}

function fechaLocal(valor){
  if (typeof valor === 'string') return valor.match(/^\d{4}-\d{2}-\d{2}/)?.[0] || '';
  const fecha = valor?.toDate?.() ?? (valor instanceof Date ? valor : null);
  return fecha && !isNaN(fecha)
    ? new Intl.DateTimeFormat('sv-SE', { timeZone: 'America/Argentina/Salta' }).format(fecha)
    : '';
}

function grupoDelDia(id, datos, resumen, fecha){
  if (!/\bbariloche\b/i.test(datos.destino || datos.destinoBase || '')) return null;
  const inicio = fechaLocal(datos.fechaInicioViaje || datos.fechaInicio || datos.inicioViaje || resumen.fechaInicio);
  const fin = fechaLocal(datos.fechaFinViaje || datos.fechaFin || datos.finViaje || resumen.fechaFin);
  if (!inicio || !fin || fecha < inicio || fecha > fin) return null;

  return {
    id,
    numeroNegocio: String(datos.numeroNegocio || datos.numNegocio || datos.numero || id),
    nombreGrupo: String(datos.nombreGrupo || datos.grupo || datos.nombre || resumen.nombre || id),
    pax: Number(datos.cantidadGrupo ?? datos.pax ?? datos.paxTotal ?? 0) || 0,
    coordinador: String(datos.coordinadorNombre || datos.coordinador || datos.coordNombre || datos.coordinadorPrincipal || '')
  };
}

function crearConfig(guardado){
  const config = { maxPax: guardado?.config?.maxPax || 96, cantidadTurnos: {}, horas: {} };
  for (const [tipo, , , defaults] of servicios){
    const cantidad = guardado?.config?.cantidadTurnos?.[tipo];
    config.cantidadTurnos[tipo] = [1, 2, 3].includes(cantidad) ? cantidad : guardado ? 3 : 2;
    config.horas[tipo] = defaults.map((hora, i) => guardado?.config?.horas?.[tipo]?.[i] || hora);
  }
  return config;
}

function turnos(config, tipo){
  return [1, 2, 3].slice(0, config.cantidadTurnos[tipo]);
}

function textoWhatsApp(documento){
  const { fecha, grupos } = documento;
  const config = crearConfig(documento);
  const lineas = [`TURNOS DE COMIDA · BARILOCHE · ${fecha.split('-').reverse().join('/')}`];
  for (const [tipo, etiqueta] of servicios){
    lineas.push('', `*${etiqueta.toUpperCase()}*`);
    for (const turno of turnos(config, tipo)){
      const lista = Object.values(grupos || {}).filter(grupo => Number(grupo[`${tipo}Turno`]) === turno);
      const total = lista.reduce((suma, grupo) => suma + (Number(grupo.pax) || 0), 0);
      lineas.push(`*${config.horas[tipo][turno - 1]} · Turno ${turno} · ${total} pax*`);
      lineas.push(...(lista.length
        ? lista.map(grupo => `- ${grupo.nombreGrupo} · ${grupo.pax} pax`)
        : ['- Sin grupos asignados']));
    }
  }
  return lineas.join('\n');
}

function compararDocumento(valor){
  return JSON.stringify(valor, (_clave, dato) => {
    if (!dato || typeof dato !== 'object' || Array.isArray(dato)) return dato;
    return Object.fromEntries(Object.keys(dato).sort().map(clave => [clave, dato[clave]]));
  });
}

async function guardarDia({ fecha, base, config, grupos, listaGrupos, vigente }){
  const refTurno = doc(db, 'turnosCasino', fecha);
  const payload = { fecha, config, grupos, updatedAt: new Date().toISOString() };

  return runTransaction(db, async transaccion => {
    if (!vigente()) throw new Error('La vista cambió. Abre el módulo nuevamente.');
    const actual = await transaccion.get(refTurno);
    if (compararDocumento(actual.data() ?? null) !== compararDocumento(base)){
      throw new Error('Este día cambió desde que lo abriste. Pulsa Cargar día para ver la última versión.');
    }
    const fueraDeVista = Object.keys(actual.data()?.grupos || {}).some(id => !Object.hasOwn(grupos, id));
    if (fueraDeVista){
      throw new Error('Hay grupos guardados que no aparecen en esta vista. Revisa el día en Turnos de Comida de Operaciones.');
    }

    const asignados = Object.entries(grupos).filter(([, grupo]) =>
      servicios.some(([tipo]) => turnos(config, tipo).includes(grupo[`${tipo}Turno`])));
    const resumenPorId = new Map(listaGrupos.map(grupo => [grupo.id, grupo]));
    const lecturas = await Promise.all(asignados.map(async ([id]) => {
      const ref = doc(db, 'grupos', id);
      return { ref, snap: await transaccion.get(ref) };
    }));
    if (!vigente()) throw new Error('La vista cambió. Abre el módulo nuevamente.');

    let actualizadas = 0;
    const pendientes = [];
    for (const { ref, snap } of lecturas){
      const grupo = grupos[ref.id];
      if (!snap.exists() || !grupoDelDia(ref.id, snap.data(), resumenPorId.get(ref.id) || {}, fecha)){
        throw new Error(`El grupo ${grupo.nombreGrupo} cambió de destino o fecha. Vuelve a cargar el día.`);
      }
      const comidas = servicios.flatMap(([tipo, , nombre]) => {
        const turno = grupo[`${tipo}Turno`];
        return turnos(config, tipo).includes(turno) ? [{ nombre, hora: config.horas[tipo][turno - 1] }] : [];
      });
      const cambio = sincronizarComidasDelDia(snap.data().itinerario?.[fecha], comidas);
      if (cambio.actualizadas) transaccion.update(ref, { [`itinerario.${fecha}`]: cambio.dia });
      actualizadas += cambio.actualizadas;
      pendientes.push(...cambio.pendientes.map(aviso => `${grupo.nombreGrupo} · ${aviso}`));
    }
    transaccion.set(refTurno, payload);
    return { actualizadas, pendientes, payload };
  });
}

export async function mostrarTurnosComida({ api, destino, panel, vigente }){
  panel.innerHTML = `
    <style>
      .cg-turnos { display:grid; gap:.8rem; min-width:0 }
      .cg-turnos form,.cg-turnos section,.cg-turnos article { display:grid; gap:.6rem; min-width:0 }
      .cg-turnos section,.cg-turnos article { border:1px solid var(--borde,#dce1ec); padding:.8rem; border-radius:.7rem }
      .cg-turnos h3,.cg-turnos p { margin:0 }
      .cg-turnos label { display:grid; gap:.25rem; min-width:0 }
      .cg-turnos input,.cg-turnos select,.cg-turnos button { box-sizing:border-box; min-height:44px; max-width:100%; min-width:0; font-size:1rem }
      .cg-turnos textarea { box-sizing:border-box; width:100%; min-height:9rem; font-size:1rem }
      .cg-turnos .cg-turnos-fila { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(100%,9rem),1fr)); gap:.5rem }
      .cg-turnos [role=status] { white-space:pre-line; overflow-wrap:anywhere }
      .cg-turnos [hidden] { display:none }
    </style>
    <div class="cg-turnos">
      <form data-consultar class="cg-turnos-fila">
        <label>Fecha <input name="fecha" type="date" required></label>
        <button type="submit">Cargar día</button>
      </form>
      <p role="status"></p>
      <form data-editor></form>
      <section data-compartir hidden>
        <button type="button">Copiar para WhatsApp</button>
        <label>Resumen guardado <textarea readonly></textarea></label>
      </section>
    </div>`;
  const consulta = panel.querySelector('[data-consultar]');
  const fechaInput = consulta.elements.fecha;
  const editor = panel.querySelector('[data-editor]');
  const estado = panel.querySelector('[role=status]');
  const compartir = panel.querySelector('[data-compartir]');
  const resumen = compartir.querySelector('textarea');
  const copiar = compartir.querySelector('button');
  let fecha = '';
  let guardado = null;
  let config;
  let grupos = {};
  let ocupado = false;
  let modificado = false;
  let listaGrupos;

  const hoy = new Intl.DateTimeFormat('sv-SE', { timeZone:'America/Argentina/Salta' }).format(new Date());
  fechaInput.value = hoy;

  function actualizarResumen(){
    compartir.hidden = !guardado;
    compartir.querySelector('label').hidden = !guardado;
    resumen.value = guardado ? textoWhatsApp({ ...guardado, fecha }) : '';
  }

  function editar(){
    editor.innerHTML = `
      <label>Capacidad máxima por turno <input name="maxPax" type="number" min="1" step="1" required></label>
      <div class="cg-turnos-fila" data-servicios></div>
      <div data-grupos></div>
      <button type="submit">Guardar turnos</button>`;
    if (!Object.keys(grupos).length){
      editor.textContent = 'No hay grupos de Bariloche disponibles para esta fecha.';
      return;
    }
    const maxPax = editor.elements.maxPax;
    maxPax.value = config.maxPax;
    maxPax.addEventListener('input', () => { modificado = true; });
    const zonas = editor.querySelector('[data-servicios]');
    const tarjetas = editor.querySelector('[data-grupos]');
    tarjetas.style.cssText = 'display:grid;gap:.5rem';
    for (const [tipo, etiqueta] of servicios){
      const bloque = document.createElement('section');
      bloque.innerHTML = `<h3>${etiqueta}</h3><label>Cantidad de turnos
        <select><option value="1">1 turno</option><option value="2">2 turnos</option><option value="3">3 turnos</option></select>
        </label><div data-horarios></div><p data-totales></p>`;
      const selector = bloque.querySelector('select');
      selector.value = config.cantidadTurnos[tipo];
      const horarios = bloque.querySelector('[data-horarios]');
      for (const turno of turnos(config, tipo)){
        const label = document.createElement('label');
        label.textContent = `Horario del turno ${turno}`;
        const hora = document.createElement('input');
        hora.type = 'time';
        hora.required = true;
        hora.value = config.horas[tipo][turno - 1];
        hora.addEventListener('input', () => {
          config.horas[tipo][turno - 1] = hora.value;
          modificado = true;
        });
        label.append(hora);
        horarios.append(label);
      }
      selector.addEventListener('change', () => {
        config.maxPax = maxPax.value;
        const cantidad = Number(selector.value);
        config.cantidadTurnos[tipo] = cantidad;
        const campo = `${tipo}Turno`;
        const desplazados = Object.values(grupos).filter(grupo => grupo[campo] > cantidad);
        desplazados.forEach(grupo => { grupo[campo] = 0; });
        modificado = true;
        estado.textContent = desplazados.length
          ? `Sin turno de ${tipo}: ${desplazados.map(grupo => grupo.nombreGrupo).join(', ')}.` : '';
        editar();
      });
      zonas.append(bloque);
    }

    function actualizarTotales(){
      Array.from(zonas.children).forEach((bloque, indice) => {
        const [tipo] = servicios[indice];
        const capacidad = Number(maxPax.value);
        bloque.querySelector('[data-totales]').textContent = turnos(config, tipo).map(turno => {
          const pax = Object.values(grupos).filter(grupo => grupo[`${tipo}Turno`] === turno)
            .reduce((suma, grupo) => suma + grupo.pax, 0);
          return `T${turno}: ${pax} pax${capacidad > 0 && pax > capacidad ? ' (sobrecupo)' : ''}`;
        }).join(' · ');
      });
    }
    maxPax.addEventListener('input', actualizarTotales);
    for (const grupo of Object.values(grupos)){
      const tarjeta = document.createElement('article');
      const titulo = document.createElement('strong');
      titulo.textContent = `${grupo.nombreGrupo} · ${grupo.pax} pax`;
      const fila = document.createElement('div');
      fila.className = 'cg-turnos-fila';
      for (const [tipo, etiqueta] of servicios){
        const campo = `${tipo}Turno`;
        const label = document.createElement('label');
        label.textContent = etiqueta;
        const selector = document.createElement('select');
        selector.append(new Option('Sin asignar', '0'));
        turnos(config, tipo).forEach(turno => selector.append(new Option(`Turno ${turno}`, String(turno))));
        selector.value = String(grupo[campo]);
        selector.addEventListener('change', () => {
          grupo[campo] = Number(selector.value);
          modificado = true;
          actualizarTotales();
        });
        label.append(selector);
        fila.append(label);
      }
      tarjeta.append(titulo, fila);
      tarjetas.append(tarjeta);
    }
    actualizarTotales();
  }

  function bloquear(valor){
    ocupado = valor;
    panel.querySelectorAll('button,input,select').forEach(campo => { campo.disabled = valor; });
  }

  async function cargar(){
    if (!vigente() || ocupado || !consulta.reportValidity()) return;
    if (modificado && !confirm('Hay cambios sin guardar. ¿Quieres descartarlos y cargar el día?')) return;
    bloquear(true);
    const seleccion = fechaInput.value;
    estado.textContent = 'Cargando turnos…';
    try {
      listaGrupos = (await api('generalGrupos', { destino })).grupos;
      if (!vigente()) return;
      const actual = await getDocFromServer(doc(db, 'turnosCasino', seleccion));
      const candidatos = listaGrupos.filter(grupo => {
        const inicio = fechaLocal(grupo.fechaInicio);
        const fin = fechaLocal(grupo.fechaFin);
        return (!inicio || inicio <= seleccion) && (!fin || fin >= seleccion);
      });
      const encontrados = [];
      // Limita las lecturas simultáneas si el destino tiene muchos grupos.
      for (let inicio = 0; inicio < candidatos.length && vigente(); inicio += 12){
        const lote = await Promise.all(candidatos.slice(inicio, inicio + 12).map(async grupo => {
          const snap = await getDocFromServer(doc(db, 'grupos', grupo.id));
          return snap.exists() ? grupoDelDia(grupo.id, snap.data(), grupo, seleccion) : null;
        }));
        encontrados.push(...lote.filter(Boolean));
      }
      if (!vigente()) return;
      fecha = seleccion;
      guardado = actual.data() ?? null;
      config = crearConfig(guardado);
      grupos = Object.fromEntries(encontrados.sort((a, b) => a.nombreGrupo.localeCompare(b.nombreGrupo, 'es')).map(({ id, ...grupo }) => {
        for (const [tipo] of servicios){
          const valor = Number(guardado?.grupos?.[id]?.[`${tipo}Turno`]);
          grupo[`${tipo}Turno`] = turnos(config, tipo).includes(valor) ? valor : 0;
        }
        return [id, grupo];
      }));
      modificado = false;
      editar();
      actualizarResumen();
      estado.textContent = `${fecha.split('-').reverse().join('/')} · ${guardado ? 'Planificación guardada' : 'Día sin planificación guardada'}`;
    } catch (error) {
      if (!vigente()) return;
      fechaInput.value = fecha || seleccion;
      estado.textContent = error.code === 'permission-denied'
        ? 'Tu sesión no tiene permiso en Firestore para leer los turnos o los grupos.'
        : error.message;
    } finally {
      if (vigente()) bloquear(false);
    }
  }

  consulta.addEventListener('submit', evento => {
    evento.preventDefault();
    void cargar();
  });
  editor.addEventListener('submit', async evento => {
    evento.preventDefault();
    if (ocupado || !vigente() || !fecha) return;
    if (fechaInput.value !== fecha){
      estado.textContent = 'Pulsa Cargar día antes de editar o vuelve a seleccionar la fecha que tienes abierta.';
      return;
    }
    config.maxPax = Number(editor.elements.maxPax.value);
    bloquear(true);
    estado.textContent = 'Guardando turnos…';
    try {
      const resultado = await guardarDia({ fecha, base: guardado, config, grupos, listaGrupos, vigente });
      if (!vigente()) return;
      guardado = structuredClone(resultado.payload);
      modificado = false;
      actualizarResumen();
      estado.textContent = [
        `Turnos guardados. Actividades actualizadas: ${resultado.actualizadas}.`,
        ...resultado.pendientes
      ].join('\n');
    } catch (error){
      if (vigente()) estado.textContent = error.code === 'permission-denied'
        ? 'Los cambios no se guardaron. Tu sesión necesita permiso para editar los turnos y los itinerarios.'
        : error.message;
    } finally {
      if (vigente()) bloquear(false);
    }
  });
  copiar.addEventListener('click', async () => {
    if (!guardado || ocupado || !vigente()) return;
    if (fechaInput.value !== fecha){
      estado.textContent = 'Pulsa Cargar día para copiar el resumen de la fecha seleccionada.';
      return;
    }
    try {
      await navigator.clipboard.writeText(resumen.value);
      if (vigente()) estado.textContent = modificado
        ? 'Copiado el resumen guardado. Guarda los cambios pendientes para incluirlos.'
        : 'Resumen guardado copiado para WhatsApp.';
    } catch {
      if (!vigente()) return;
      resumen.focus();
      resumen.select();
      estado.textContent = 'Usa la opción Copiar del celular sobre el texto seleccionado.';
    }
  });
  await cargar();
}
