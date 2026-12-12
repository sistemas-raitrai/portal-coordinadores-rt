// Vista compartida de resultados para Coordinación General y, cuando se habilite,
// Portal Coordinadores. Solo consume datos ya autorizados por el backend.
export function mostrarResultadosEncuesta(panel, datos) {
  function agregar(contenedor, etiqueta, texto = '') {
    const nodo = document.createElement(etiqueta);
    nodo.textContent = texto;
    contenedor.append(nodo);
    return nodo;
  }

  panel.replaceChildren();
  if (!datos?.existe) {
    agregar(panel, 'p', 'Este viaje aún no tiene encuesta.');
    return;
  }

  const raiz = agregar(panel, 'section');
  raiz.className = 'rt-resultados-encuesta';
  const estilo = agregar(raiz, 'style');
  estilo.textContent = `
    .rt-resultados-encuesta{display:grid;gap:.8rem;min-width:0;max-width:100%;overflow-wrap:anywhere}
    .rt-resultados-encuesta h3,.rt-resultados-encuesta h4,.rt-resultados-encuesta h5,.rt-resultados-encuesta p{margin:0}
    .rt-resultados-encuesta .rt-re-filtro{display:grid;gap:.35rem;max-width:420px;font-weight:600}
    .rt-resultados-encuesta .rt-re-filtro select{width:100%;min-width:0}
    .rt-resultados-encuesta .rt-re-salida,.rt-resultados-encuesta .rt-re-categoria{display:grid;gap:.65rem}
    .rt-resultados-encuesta .rt-re-total{font-size:.95rem;font-weight:600}
    .rt-resultados-encuesta .rt-re-categoria{padding-top:.65rem;border-top:1px solid var(--borde,#d8dce6)}
    .rt-resultados-encuesta .rt-re-tarjeta{padding:.85rem;border:1px solid var(--borde,#d8dce6);border-radius:.75rem;display:grid;gap:.5rem;min-width:0}
    .rt-resultados-encuesta .rt-re-nota{display:flex;align-items:center;justify-content:space-between;gap:.5rem;flex-wrap:wrap}
    .rt-resultados-encuesta .rt-re-estrellas{display:flex;gap:.12em;font-size:1.45rem;line-height:1}
    .rt-resultados-encuesta .rt-re-estrella{position:relative;color:#a6a6b2;display:inline-block}
    .rt-resultados-encuesta .rt-re-relleno{position:absolute;inset:0 auto 0 0;overflow:hidden;color:#a96700;white-space:nowrap}
    .rt-resultados-encuesta .rt-re-indicadores{display:grid;grid-template-columns:repeat(auto-fit,minmax(90px,1fr));gap:.5rem}
    .rt-resultados-encuesta .rt-re-indicador{border:1px solid var(--borde,#d8dce6);border-radius:.5rem;padding:.55rem;display:grid;gap:.2rem;min-width:0}
    .rt-resultados-encuesta .rt-re-indicador strong{font-size:1.2rem}
    .rt-resultados-encuesta .rt-re-distribucion{display:grid;gap:.3rem;padding:.55rem 0 0}
    .rt-resultados-encuesta .rt-re-distribucion-fila{display:grid;grid-template-columns:2.5rem minmax(0,1fr) 2.5rem;gap:.5rem;align-items:center;font-size:.85rem}
    .rt-resultados-encuesta .rt-re-barra{height:.5rem;background:#e2e5ee;border-radius:1rem;overflow:hidden}
    .rt-resultados-encuesta .rt-re-barra span{display:block;height:100%;background:#a96700;border-radius:1rem}
    .rt-resultados-encuesta details{margin-top:.15rem}
    .rt-resultados-encuesta summary{cursor:pointer;font-weight:600}
    .rt-resultados-encuesta ul{margin:.5rem 0 0;padding-inline-start:1.3rem}
    .rt-resultados-encuesta li+li{margin-top:.35rem}
    .rt-resultados-encuesta .rt-re-secundario{font-size:.85rem;opacity:.78}
  `;

  agregar(raiz, 'h3', datos.compartida ? 'Resultados de encuesta conjunta' : 'Resultados de encuesta');
  const label = agregar(raiz, 'label', 'Ver resultados de');
  label.className = 'rt-re-filtro';
  const filtro = agregar(label, 'select');
  for (const [valor, nombre] of [
    ['general', 'General'], ['estudiantes', 'Estudiantes'], ['noEstudiantes', 'Adultos y profesores']
  ]) filtro.add(new Option(nombre, valor));

  const salida = agregar(raiz, 'div');
  salida.className = 'rt-re-salida';
  salida.setAttribute('aria-live', 'polite');

  const categorias = [
    ['general', 'Experiencia general'], ['hoteles', 'Hoteles'], ['actividades', 'Actividades'],
    ['transportes', 'Transportes'], ['coordinadores', 'Coordinadores'], ['otros', 'Otras evaluaciones']
  ];
  const categoriaPorTipo = {
    general: 'general', hotel: 'hoteles', actividad: 'actividades',
    transporte: 'transportes', coordinador: 'coordinadores'
  };
  const cantidadValida = v => {
    const n = Number(v);
    return Number.isFinite(n) && n > 0 ? n : 0;
  };
  const fmt = n => Number(n).toLocaleString('es-CL', { maximumFractionDigits: 2 });

  function categoriaPregunta(pregunta) {
    return categorias.some(([id]) => id === pregunta.categoria)
      ? pregunta.categoria
      : categoriaPorTipo[pregunta.tipo || String(pregunta.id || '').split(':')[0]] || 'otros';
  }

  function tituloPregunta(pregunta) {
    const nombre = String(pregunta.nombre || pregunta.id || 'Evaluación');
    const tipo = pregunta.tipo || String(pregunta.id || '').split(':')[0];
    // Compatibilidad temporal si todavía se consulta un backend anterior.
    if (tipo === 'hotel' && !/^(COMIDAS EN|EXPERIENCIA GENERAL EN)/i.test(nombre)) {
      return /aliment|comida/i.test(pregunta.subtipo || pregunta.id || '')
        ? 'COMIDAS EN ' + nombre : 'EXPERIENCIA GENERAL EN ' + nombre;
    }
    if (tipo === 'coordinador' && !/^(COORDINACIÓN DE|COORDINADOR SIN)/i.test(nombre)) {
      return 'COORDINACIÓN DE ' + nombre;
    }
    return nombre;
  }

  function puntuar(bloque, valores) {
    const conteos = [1, 2, 3, 4, 5].map(n => cantidadValida(valores?.[n]));
    const cantidad = conteos.reduce((suma, n) => suma + n, 0);
    if (!cantidad) {
      const sin = agregar(bloque, 'p', 'Sin evaluaciones en esta vista.');
      sin.className = 'rt-re-secundario';
      return;
    }
    const media = conteos.reduce((suma, n, i) => suma + n * (i + 1), 0) / cantidad;
    const nota = agregar(bloque, 'div');
    nota.className = 'rt-re-nota';
    const estrellas = agregar(nota, 'div');
    estrellas.className = 'rt-re-estrellas';
    estrellas.setAttribute('aria-hidden', 'true');
    for (let i = 0; i < 5; i++) {
      const estrella = agregar(estrellas, 'span', '★');
      estrella.className = 'rt-re-estrella';
      const relleno = agregar(estrella, 'span', '★');
      relleno.className = 'rt-re-relleno';
      relleno.style.width = 100 * Math.max(0, Math.min(1, media - i)) + '%';
    }
    agregar(nota, 'strong', fmt(media) + ' de 5');
    const num = agregar(bloque, 'p', cantidad + (cantidad === 1 ? ' evaluación' : ' evaluaciones'));
    num.className = 'rt-re-secundario';
    const distribucion = agregar(bloque, 'details');
    agregar(distribucion, 'summary', 'Ver distribución');
    const filas = agregar(distribucion, 'div');
    filas.className = 'rt-re-distribucion';
    for (let i = 4; i >= 0; i--) {
      const fila = agregar(filas, 'div');
      fila.className = 'rt-re-distribucion-fila';
      agregar(fila, 'span', (i + 1) + '/5');
      const barra = agregar(fila, 'div');
      barra.className = 'rt-re-barra';
      barra.setAttribute('aria-hidden', 'true');
      agregar(barra, 'span').style.width = 100 * conteos[i] / cantidad + '%';
      agregar(fila, 'span', String(conteos[i]));
    }
  }

  function listaComentarios(contenedor, items, titulo) {
    if (!Array.isArray(items) || !items.length) return;
    const bloque = agregar(contenedor, 'details');
    agregar(bloque, 'summary', titulo + ' (' + items.length + ')');
    const lista = agregar(bloque, 'ul');
    for (const comentario of items) agregar(lista, 'li', String(comentario ?? ''));
  }

  function pintarAsistencia(segmento) {
    const general = datos.asistenciaMedica;
    if (!general) return;
    const tieneDatos = general.disponible === true || general.incluida === true ||
      cantidadValida(general.utilizaron) || cantidadValida(general.evaluaron) ||
      (Array.isArray(general.comentarios) && general.comentarios.length);
    if (!tieneDatos) return;
    const valores = segmento === 'general' ? general : general.segmentos?.[segmento];
    const seccion = agregar(salida, 'section');
    seccion.className = 'rt-re-categoria';
    agregar(seccion, 'h4', 'Asistencia médica');
    const bloque = agregar(seccion, 'article');
    bloque.className = 'rt-re-tarjeta';
    if (!valores) {
      agregar(bloque, 'p', 'El desglose de asistencia médica aún no está disponible.');
      return;
    }
    const indicadores = agregar(bloque, 'div');
    indicadores.className = 'rt-re-indicadores';
    for (const [titulo, valor] of [
      ['Utilizaron', cantidadValida(valores.utilizaron)],
      ['Evaluaron', cantidadValida(valores.evaluaron)]
    ]) {
      const tarjeta = agregar(indicadores, 'div');
      tarjeta.className = 'rt-re-indicador';
      agregar(tarjeta, 'strong', String(valor));
      agregar(tarjeta, 'span', titulo);
    }
    puntuar(bloque, valores.puntuaciones);
    listaComentarios(bloque, valores.comentarios, 'Comentarios de asistencia médica');
  }

  function pintar() {
    salida.replaceChildren();
    const segmento = filtro.value;
    const general = segmento === 'general';
    const total = general ? datos.total : datos.totalPorSegmento?.[segmento];
    if (total == null) {
      agregar(salida, 'p', 'El desglose por tipo de pasajero aún no está disponible.');
      return;
    }
    const resumen = agregar(salida, 'p', total + (Number(total) === 1 ? ' respuesta recibida' : ' respuestas recibidas'));
    resumen.className = 'rt-re-total';
    if (!Number(total)) {
      agregar(salida, 'p', 'Todavía no hay respuestas en esta vista.');
      pintarAsistencia(segmento);
      return;
    }

    const preguntas = Array.isArray(datos.preguntas) ? datos.preguntas : [];
    for (const [categoria, titulo] of categorias) {
      const items = preguntas.filter(p => categoriaPregunta(p) === categoria);
      if (!items.length) continue;
      const seccion = agregar(salida, 'section');
      seccion.className = 'rt-re-categoria';
      agregar(seccion, 'h4', titulo);
      for (const pregunta of items) {
        const bloque = agregar(seccion, 'article');
        bloque.className = 'rt-re-tarjeta';
        agregar(bloque, 'h5', tituloPregunta(pregunta));
        const valores = general ? pregunta.puntuaciones : pregunta.segmentos?.[segmento]?.puntuaciones;
        puntuar(bloque, valores);
      }
    }

    pintarAsistencia(segmento);

    const comentarios = general ? datos.comentarios : datos.comentariosPorSegmento?.[segmento];
    const temas = [
      ['positivos', 'Aspectos positivos'], ['mejoras', 'Sugerencias de mejora'], ['generales', 'Comentarios generales']
    ];
    if (temas.some(([k]) => Array.isArray(comentarios?.[k]) && comentarios[k].length)) {
      const seccion = agregar(salida, 'section');
      seccion.className = 'rt-re-categoria';
      agregar(seccion, 'h4', 'Comentarios');
      for (const [clave, titulo] of temas) listaComentarios(seccion, comentarios[clave], titulo);
    }
  }

  filtro.addEventListener('change', pintar);
  pintar();
}
