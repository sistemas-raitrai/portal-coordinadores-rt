export function abrirDetalleDietas(resumen, nombreGrupo) {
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

export async function abrirManifiestoGeneral({ cargar, clave, vigente }) {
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
    const [{ pasajeros: registros, viaje: g, coordinadores }] = await Promise.all([
      cargar(),
      logo.decode().catch(() => {})
    ]);
    if (!Array.isArray(registros) || !g) throw new Error('El manifiesto no está disponible.');
    if (ventana.closed) return;
    if (!vigente()) { ventana.close(); return; }

    const nombreGrupo = g.nombre || 'Grupo';
    const fecha = valor => {
      const texto = String(valor || '');
      const iso = texto.match(/^\d{4}-\d{2}-\d{2}/)?.[0];
      if (iso) return iso.split('-').reverse().join('/');
      return /^\d{2}[/-]\d{2}[/-]\d{4}$/.test(texto) ? texto.replaceAll('-', '/') : '';
    };

    const pasajerosBase = registros.map((registro, indice) => {
      const sexo = registro.sexo || '';
      const categoria = String(sexo).trim().toLowerCase();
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

    const claveAjustes = clave;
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
    const cerrarSiCambia = window.setInterval(() => {
      if (!ventana.closed && vigente()) return;
      window.clearInterval(cerrarSiCambia);
      if (!ventana.closed) ventana.close();
    }, 600);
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
        const nombreArchivo = nombreGrupo.replace(/[^\p{L}\p{N}]+/gu, '-').replace(/^-|-$/g, '');
        enlace.download = `Manifiesto-${nombreArchivo || 'pasajeros'}.pdf`;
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
