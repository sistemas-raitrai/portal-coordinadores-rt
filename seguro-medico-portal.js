function elemento(etiqueta, texto) {
  const nodo = document.createElement(etiqueta);
  if (texto !== undefined) nodo.textContent = texto;
  return nodo;
}

function boton(texto) {
  const nodo = elemento('button', texto);
  nodo.type = 'button';
  return nodo;
}

function textoBusqueda(texto) {
  return texto.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
}

function agregarCodigo(contenedor, titulo, codigo, estado) {
  const fila = elemento('p');
  fila.append(elemento('strong', titulo), ' · ', elemento('span', codigo || 'Pendiente'));
  if (codigo) {
    const copiar = boton('Copiar');
    copiar.setAttribute('aria-label', 'Copiar ' + titulo.toLowerCase());
    copiar.onclick = async () => {
      try {
        await navigator.clipboard.writeText(codigo);
        estado.textContent = 'Código copiado.';
      } catch {
        estado.textContent = 'Selecciona el código para copiarlo.';
      }
    };
    fila.append(' ', copiar);
  }
  contenedor.append(fila);
}

function mostrarPoliza(contenedor, seguro, abrirPdf, estado, varias) {
  const seccion = elemento('section');
  const compania = seguro.compania || 'Compañía pendiente';
  seccion.append(elemento('h3', varias ? compania + ' · Negocio ' + seguro.numeroNegocio : compania));

  if (seguro.modalidad === 'universal') {
    agregarCodigo(seccion, 'Código grupal', seguro.codigoGrupal, estado);
  }
  agregarCodigo(seccion, 'Código del coordinador', seguro.codigoCoordinador, estado);

  if (seguro.modalidad === 'assist_card') {
    const etiqueta = elemento('label', 'Buscar pasajero ');
    const buscar = elemento('input');
    buscar.type = 'search';
    etiqueta.append(buscar);
    const resultados = elemento('div');
    const actualizar = () => {
      const filtro = textoBusqueda(buscar.value.trim());
      const pasajeros = seguro.pasajeros.filter(({ nombre }) => textoBusqueda(nombre).includes(filtro));
      resultados.replaceChildren();
      for (const { nombre, codigo } of pasajeros) agregarCodigo(resultados, nombre, codigo, estado);
      if (!pasajeros.length) resultados.append(elemento('p', 'Sin pasajeros para mostrar.'));
    };
    buscar.addEventListener('input', actualizar);
    actualizar();
    seccion.append(etiqueta, resultados);
  }

  seccion.append(elemento('h4', 'Documentos del seguro'));
  if (!seguro.documentos.length) seccion.append(elemento('p', 'Sin PDF adjuntos.'));
  const documentos = elemento('ul');
  for (const documento of seguro.documentos) {
    const fila = elemento('li');
    const ver = boton('Ver PDF');
    ver.setAttribute('aria-label', 'Ver PDF ' + documento.nombre);
    ver.onclick = () => abrirPdf(seguro.id, documento, fila, ver);
    fila.append(documento.nombre, ' ', ver);
    documentos.append(fila);
  }
  if (documentos.childElementCount) seccion.append(documentos);
  contenedor.append(seccion);
}

export function crearBotonSeguroMedico({ vigente, consultar }) {
  const abrir = boton('Seguro médico');
  abrir.onclick = async () => {
    if (!vigente()) return;

    const dialogo = elemento('dialog');
    dialogo.setAttribute('aria-label', 'Seguro médico');
    Object.assign(dialogo.style, {
      width: 'min(42rem, calc(100% - 2rem))',
      maxHeight: '85vh',
      overflow: 'auto',
      borderRadius: '12px'
    });
    const cerrar = boton('Cerrar');
    cerrar.onclick = () => dialogo.close();
    const estado = elemento('p', 'Cargando seguro médico…');
    estado.setAttribute('role', 'status');
    const contenido = elemento('div');
    const urls = new Set();
    const activo = () => {
      if (dialogo.open && !vigente()) dialogo.close();
      return dialogo.open;
    };
    dialogo.addEventListener('close', () => {
      for (const url of urls) URL.revokeObjectURL(url);
      dialogo.remove();
    }, { once: true });

    const abrirPdf = async (poliza, documento, fila, ver) => {
      if (!activo()) return;
      ver.disabled = true;
      estado.textContent = 'Preparando PDF…';
      try {
        const pdf = await consultar({ poliza, archivo: documento.archivo }, { pdf: true });
        if (!activo()) return;
        const url = URL.createObjectURL(pdf);
        urls.add(url);
        const enlace = elemento('a', 'Abrir PDF');
        enlace.href = url;
        enlace.target = '_blank';
        enlace.rel = 'noopener noreferrer';
        fila.replaceChild(enlace, ver);
        enlace.focus();
        estado.textContent = 'PDF listo para abrir.';
      } catch (error) {
        if (activo()) estado.textContent = error.message || 'No se pudo cargar el PDF.';
      } finally {
        ver.disabled = false;
      }
    };

    dialogo.append(elemento('h2', 'Seguro médico'), cerrar, estado, contenido);
    document.body.append(dialogo);
    dialogo.showModal();

    try {
      const { seguros } = await consultar({});
      if (!activo()) return;
      estado.textContent = seguros.length ? '' : 'Este viaje aún no tiene seguro médico disponible.';
      for (const seguro of seguros) mostrarPoliza(contenido, seguro, abrirPdf, estado, seguros.length > 1);
    } catch (error) {
      if (activo()) estado.textContent = error.message || 'No se pudo consultar el seguro médico.';
    }
  };
  return abrir;
}
