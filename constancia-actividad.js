import { auth } from './firebase-init-portal.js';
import { onAuthStateChanged, signInWithEmailAndPassword } from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-auth.js';

const base = 'https://southamerica-west1-sist-op-rt.cloudfunctions.net/';
const $ = id => document.getElementById(id);
const maxBytes = 6 * 1024 * 1024;
let grupos = [];
let fotos = [];
let revision;
let ocupado = false;
let intentoEnvio = false;
let versionSesion = 0;
let versionGrupo = 0;

function estado(mensaje, error = false) {
  $('estado').textContent = mensaje;
  $('estado').dataset.error = String(error);
}

async function api(funcion, cuerpo) {
  const cuenta = auth.currentUser;
  if (!cuenta) throw new Error('Inicia sesión.');
  const token = await cuenta.getIdToken();
  if (auth.currentUser?.uid !== cuenta.uid) throw new Error('Tu sesión cambió.');
  const respuesta = await fetch(base + funcion, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + token },
    body: JSON.stringify(cuerpo)
  });
  const resultado = await respuesta.json().catch(() => ({}));
  if (!respuesta.ok || !resultado.ok) throw new Error(resultado.error || 'No se pudo completar la solicitud.');
  return resultado;
}

const apiConstancia = (accion, datos = {}) => api('constanciaActividadFotos', { accion, datos });
const apiGeneral = (action, data = {}) => api('controlCoordinadoresApi', { action, data, requestId: crypto.randomUUID() });

function opciones(select, inicial, items) {
  select.replaceChildren(new Option(inicial, ''));
  for (const item of items) select.append(new Option(item.nombre, item.id));
}

async function cargarGrupos() {
  const [propios, general] = await Promise.allSettled([apiConstancia('grupos'), apiGeneral('generalAcceso')]);
  const resultado = new Map();
  if (propios.status === 'fulfilled') {
    for (const grupo of propios.value.grupos || []) resultado.set(grupo.id, { ...grupo, origen: 'propio' });
  }
  if (general.status === 'fulfilled') {
    const destinos = (general.value.destinos || []).filter(item => item.modulos?.includes('renuncia'));
    const respuestas = await Promise.allSettled(destinos.map(destino => apiGeneral('generalGrupos', { destino: destino.id })));
    respuestas.forEach((respuesta, i) => {
      if (respuesta.status !== 'fulfilled') return;
      for (const grupo of respuesta.value.grupos || []) {
        resultado.set(grupo.id, { ...grupo, destino: destinos[i].id, origen: 'general' });
      }
    });
    if (respuestas.some(item => item.status === 'rejected') && !resultado.size) {
      throw new Error('No se pudieron consultar los grupos de Coordinación General.');
    }
  }
  if (!resultado.size && propios.status === 'rejected') throw propios.reason;
  return [...resultado.values()].sort((a, b) => a.nombre.localeCompare(b.nombre, 'es'));
}

function controles() {
  $('campos').disabled = ocupado || Boolean(revision);
  $('revision').hidden = !revision;
  $('editar').disabled = ocupado || intentoEnvio;
  $('enviar').disabled = ocupado;
  $('enviar').textContent = intentoEnvio ? 'Reintentar envío' : 'Enviar constancia';
}

function actualizarCampos() {
  const individual = $('alcance').value === 'individual';
  const manual = $('actividad').value === 'manual';
  $('campo-estudiante').hidden = !individual;
  $('estudiante').disabled = !individual;
  $('estudiante').required = individual;
  $('manual').hidden = !manual;
  for (const id of ['actividad-manual', 'fecha']) {
    $(id).disabled = !manual;
    $(id).required = manual;
  }
}

function contextoGrupo() {
  const grupo = grupos[Number($('grupo').value)];
  if (!$('grupo').value || !grupo) throw new Error('Selecciona un grupo.');
  return { grupoId: grupo.id, origen: grupo.origen, destino: grupo.destino };
}

$('login').addEventListener('submit', async event => {
  event.preventDefault();
  const boton = $('login').querySelector('button');
  boton.disabled = true;
  estado('Iniciando sesión…');
  try {
    await signInWithEmailAndPassword(auth, $('correo').value.trim(), $('clave').value);
  } catch {
    estado('Revisa tu correo, contraseña y conexión.', true);
  } finally {
    $('clave').value = '';
    boton.disabled = false;
  }
});

onAuthStateChanged(auth, async cuenta => {
  const version = ++versionSesion;
  versionGrupo++;
  $('login').hidden = Boolean(cuenta);
  $('constancia').hidden = true;
  grupos = [];
  revision = undefined;
  intentoEnvio = false;
  for (const foto of fotos) URL.revokeObjectURL(foto.url);
  fotos = [];
  mostrarFotos();
  controles();
  if (!cuenta) {
    estado('Ingresa con tu cuenta Rai Trai.');
    return;
  }
  estado('Cargando grupos…');
  try {
    const lista = await cargarGrupos();
    if (version !== versionSesion) return;
    grupos = lista;
    opciones($('grupo'), 'Selecciona un grupo', grupos.map((grupo, i) => ({
      id: String(i), nombre: [grupo.nombre, grupo.fechaInicio || grupo.ano].filter(Boolean).join(' · ')
    })));
    opciones($('actividad'), 'Selecciona una actividad', []);
    opciones($('estudiante'), 'Selecciona un estudiante', []);
    actualizarCampos();
    $('constancia').hidden = !grupos.length;
    estado(grupos.length ? 'Selecciona el grupo y agrega las fotos de la constancia.' : 'Tu cuenta no tiene grupos habilitados.');
  } catch (e) {
    if (version === versionSesion) estado(e.message, true);
  }
});

$('grupo').addEventListener('change', async () => {
  const version = ++versionGrupo;
  opciones($('actividad'), 'Selecciona una actividad', []);
  opciones($('estudiante'), 'Selecciona un estudiante', []);
  $('actividad-manual').value = '';
  $('fecha').value = '';
  actualizarCampos();
  if (!$('grupo').value) return;
  estado('Consultando el itinerario y la nómina…');
  try {
    const result = await apiConstancia('opciones', contextoGrupo());
    if (version !== versionGrupo) return;
    opciones($('actividad'), 'Selecciona una actividad', [
      ...result.actividades.map(item => ({ ...item, nombre: item.fecha + ' · ' + item.nombre })),
      { id: 'manual', nombre: 'Otra actividad' }
    ]);
    if (!result.actividades.length) $('actividad').value = 'manual';
    opciones($('estudiante'), 'Selecciona un estudiante', result.estudiantes);
    actualizarCampos();
    estado('Agrega las fotos del documento físico.');
  } catch (e) {
    if (version === versionGrupo) estado(e.message, true);
  }
});

$('alcance').addEventListener('change', actualizarCampos);
$('actividad').addEventListener('change', actualizarCampos);
$('abrir-camara').addEventListener('click', () => $('camara').click());
$('abrir-galeria').addEventListener('click', () => $('galeria').click());

function mostrarFotos() {
  $('fotos').replaceChildren();
  fotos.forEach((foto, indice) => {
    const figura = document.createElement('figure');
    const imagen = new Image();
    imagen.src = foto.url;
    imagen.alt = 'Página ' + (indice + 1);
    const quitar = document.createElement('button');
    quitar.type = 'button';
    quitar.className = 'secundario';
    quitar.textContent = 'Quitar foto ' + (indice + 1);
    quitar.addEventListener('click', () => {
      URL.revokeObjectURL(foto.url);
      fotos = fotos.filter(item => item !== foto);
      mostrarFotos();
    });
    figura.append(imagen, quitar);
    $('fotos').append(figura);
  });
}

async function prepararFoto(archivo) {
  const origen = URL.createObjectURL(archivo);
  try {
    const imagen = new Image();
    imagen.src = origen;
    await imagen.decode();
    const escala = Math.min(1, 2000 / Math.max(imagen.naturalWidth, imagen.naturalHeight));
    const lienzo = document.createElement('canvas');
    lienzo.width = Math.max(1, Math.round(imagen.naturalWidth * escala));
    lienzo.height = Math.max(1, Math.round(imagen.naturalHeight * escala));
    const contexto = lienzo.getContext('2d', { alpha: false });
    contexto.fillStyle = '#fff';
    contexto.fillRect(0, 0, lienzo.width, lienzo.height);
    contexto.drawImage(imagen, 0, 0, lienzo.width, lienzo.height);
    const blob = await new Promise(resolve => lienzo.toBlob(resolve, 'image/jpeg', .83));
    if (!blob) throw new Error('Conversión fallida');
    return blob;
  } catch {
    throw new Error('No se pudo abrir una de las imágenes. Prueba con una foto JPG o PNG.');
  } finally {
    URL.revokeObjectURL(origen);
  }
}

for (const id of ['camara', 'galeria']) {
  $(id).addEventListener('change', async event => {
    const archivos = [...event.target.files];
    event.target.value = '';
    const version = versionSesion;
    if (ocupado || revision || !archivos.length) return;
    if (fotos.length + archivos.length > 10) return estado('Puedes adjuntar hasta 10 fotos.', true);
    ocupado = true;
    controles();
    estado('Preparando imágenes…');
    try {
      const nuevos = [];
      for (const archivo of archivos) nuevos.push(await prepararFoto(archivo));
      if (version !== versionSesion) return;
      const total = [...fotos.map(foto => foto.blob), ...nuevos].reduce((suma, blob) => suma + blob.size, 0);
      if (total > maxBytes) throw new Error('Las fotos superan 6 MB en total. Quita alguna y vuelve a intentar.');
      fotos.push(...nuevos.map(blob => ({ blob, url: URL.createObjectURL(blob) })));
      mostrarFotos();
      estado(fotos.length + ' foto(s). Revisa que el texto y las firmas se lean.');
    } catch (e) {
      if (version === versionSesion) estado(e.message, true);
    } finally {
      ocupado = false;
      controles();
    }
  });
}

$('constancia').addEventListener('submit', async event => {
  event.preventDefault();
  if (ocupado || revision) return;
  if (!fotos.length) return estado('Agrega al menos una foto de la constancia.', true);
  const version = versionSesion;
  ocupado = true;
  controles();
  estado('Verificando destinatarios…');
  try {
    const manual = $('actividad').value === 'manual';
    const datos = {
      ...contextoGrupo(), alcance: $('alcance').value, estudianteId: $('estudiante').value,
      salud: $('salud').checked, actividadId: manual ? '' : $('actividad').value,
      actividad: $('actividad-manual').value.trim(), fecha: $('fecha').value
    };
    const info = await apiConstancia('revision', datos);
    if (version !== versionSesion) return;
    revision = { ...datos, revision: info.revision, folio: crypto.randomUUID() };
    $('resumen').textContent = [
      info.grupo + ' · ' + info.actividad + ' · ' + info.fecha,
      info.apoderado ? 'Responsable: ' + (info.apoderado.nombre || 'Nombre no registrado') + ' · ' + info.apoderado.correo : '',
      'Con fotos: ' + [...new Set([...info.adjuntos, info.respaldo])].join(', '),
      info.aviso.length ? 'Solo aviso: ' + info.aviso.join(', ') : '',
      'Fotos adjuntas: ' + fotos.length
    ].filter(Boolean).join('\n');
    estado('Confirma los datos y destinatarios.');
  } catch (e) {
    if (version === versionSesion) estado(e.message, true);
  } finally {
    ocupado = false;
    controles();
    if (revision) $('enviar').focus();
  }
});

$('editar').addEventListener('click', () => {
  if (ocupado || intentoEnvio) return;
  revision = undefined;
  controles();
  $('grupo').focus();
});

function imagenBase64(blob) {
  return new Promise((resolve, reject) => {
    const lector = new FileReader();
    lector.onload = () => resolve({ base64: String(lector.result).split(',')[1] });
    lector.onerror = () => reject(new Error('No se pudo preparar una foto.'));
    lector.readAsDataURL(blob);
  });
}

$('enviar').addEventListener('click', async () => {
  if (ocupado || !revision) return;
  const version = versionSesion;
  const solicitud = revision;
  ocupado = true;
  controles();
  estado('Enviando la constancia… Folio: ' + solicitud.folio);
  try {
    const imagenes = await Promise.all(fotos.map(foto => imagenBase64(foto.blob)));
    if (version !== versionSesion) return;
    intentoEnvio = true;
    const result = await apiConstancia('enviar', { ...solicitud, imagenes });
    if (version !== versionSesion) return;
    estado('SendGrid aceptó el envío. Folio: ' + result.folio);
    for (const foto of fotos) URL.revokeObjectURL(foto.url);
    fotos = [];
    mostrarFotos();
    revision = undefined;
    intentoEnvio = false;
  } catch (e) {
    if (version === versionSesion) estado(e.message + ' Folio: ' + solicitud.folio, true);
  } finally {
    ocupado = false;
    controles();
  }
});
