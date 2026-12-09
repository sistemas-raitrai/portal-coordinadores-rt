export function mostrarResultadosEncuesta(panel, datos) {
  function agregar(contenedor, etiqueta, texto) {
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
  agregar(panel,'p',datos.total + ' respuestas recibidas');
  for (const pregunta of datos.preguntas) {
    const bloque = agregar(panel,'article','');
    agregar(bloque,'h4',pregunta.nombre);
    const puntuaciones = [1,2,3,4,5].map(n=>Number(pregunta.puntuaciones[n] || 0));
    const total = puntuaciones.reduce((suma,n)=>suma+n,0);
    if (total) {
      const media = puntuaciones.reduce((suma,n,i)=>suma+n*(i+1),0)/total;
      agregar(bloque,'p',media.toLocaleString('es-CL',{maximumFractionDigits:2}) + ' de 5 · ' + total + ' evaluaciones');
    }
    agregar(bloque,'p',puntuaciones.map((n,i)=>(i+1) + '/5: ' + n).join(' · '));
  }
  for (const [clave,titulo] of [['positivos','Aspectos positivos'],['mejoras','Sugerencias de mejora'],['generales','Comentarios generales']]) {
    const comentarios = datos.comentarios?.[clave] || [];
    if (!comentarios.length) continue;
    const bloque = agregar(panel,'details','');
    agregar(bloque,'summary',titulo + ' (' + comentarios.length + ')');
    const lista = agregar(bloque,'ul','');
    for (const comentario of comentarios) agregar(lista,'li',comentario);
  }
}
