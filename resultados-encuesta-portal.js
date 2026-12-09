export function mostrarResultadosEncuesta(panel, datos) {
  function agregar(contenedor, etiqueta, texto = '') {
    const nodo = document.createElement(etiqueta);
    nodo.textContent = texto;
    contenedor.append(nodo);
    return nodo;
  }

  panel.replaceChildren();
  if (!datos.existe) {
    agregar(panel,'p','Este viaje aún no tiene encuesta.');
    return;
  }
  agregar(panel,'h3',datos.compartida ? 'Resultados de encuesta conjunta' : 'Resultados de encuesta');
  const label = agregar(panel,'label','Ver resultados de');
  const filtro = agregar(label,'select');
  for (const [valor,nombre] of [
    ['general','General'], ['estudiantes','Estudiantes'], ['noEstudiantes','Adultos y profesores']
  ]) filtro.add(new Option(nombre,valor));

  const salida = agregar(panel,'div');
  salida.setAttribute('aria-live','polite');

  function pintar() {
    salida.replaceChildren();
    const segmento = filtro.value;
    const general = segmento === 'general';
    const total = general ? datos.total : datos.totalPorSegmento?.[segmento];
    if (total == null) {
      agregar(salida,'p','El desglose por tipo de pasajero aún no está disponible.');
      return;
    }
    agregar(salida,'p',total + (total === 1 ? ' respuesta recibida' : ' respuestas recibidas'));
    if (!total) return;
    for (const pregunta of datos.preguntas) {
      const bloque = agregar(salida,'article');
      agregar(bloque,'h4',pregunta.nombre);
      const valores = general ? pregunta.puntuaciones : pregunta.segmentos?.[segmento]?.puntuaciones;
      const conteos = [1,2,3,4,5].map(n=>Number(valores?.[n] || 0));
      const cantidad = conteos.reduce((suma,n)=>suma+n,0);
      if (!cantidad) {
        agregar(bloque,'p','Sin evaluaciones en esta vista.');
        continue;
      }

      const media = conteos.reduce((suma,n,i)=>suma+n*(i+1),0)/cantidad;
      const estrellas = agregar(bloque,'p');
      estrellas.setAttribute('aria-hidden','true');
      estrellas.style.cssText = 'display:flex;gap:.15em;font-size:1.65rem;line-height:1;margin-block:.5rem';
      for (let i = 0; i < 5; i++) {
        const estrella = agregar(estrellas,'span','★');
        estrella.style.cssText = 'position:relative;color:#a6a6b2';
        const relleno = agregar(estrella,'span','★');
        const ancho = 100 * Math.max(0,Math.min(1,media-i));
        relleno.style.cssText = 'position:absolute;inset:0 auto 0 0;overflow:hidden;color:#a96700;width:' + ancho + '%';
      }
      agregar(bloque,'p',media.toLocaleString('es-CL',{maximumFractionDigits:2}) +
        ' de 5 · ' + cantidad + (cantidad === 1 ? ' evaluación' : ' evaluaciones'));
      const distribucion = agregar(bloque,'details');
      agregar(distribucion,'summary','Ver distribución');
      agregar(distribucion,'p',conteos.map((n,i)=>(i+1) + '/5: ' + n).join(' · '));
    }

    const comentarios = general ? datos.comentarios : datos.comentariosPorSegmento?.[segmento];
    for (const [clave,titulo] of [['positivos','Aspectos positivos'],['mejoras','Sugerencias de mejora'],['generales','Comentarios generales']]) {
      const items = comentarios?.[clave] || [];
      if (!items.length) continue;
      const bloque = agregar(salida,'details');
      agregar(bloque,'summary',titulo + ' (' + items.length + ')');
      const lista = agregar(bloque,'ul');
      for (const comentario of items) agregar(lista,'li',comentario);
    }
  }

  filtro.addEventListener('change',pintar);
  pintar();
}
