import { auth, db } from './firebase-init-portal.js';
import { onIdTokenChanged, signInWithEmailAndPassword } from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-auth.js';
import { collection, doc, setDoc, getDocFromServer, serverTimestamp } from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-firestore.js';

const $ = id => document.getElementById(id);
const redes = {
  instagram: { hosts: ['instagram.com', 'www.instagram.com'], prefijo: 'https://www.instagram.com/', etiqueta: 'Usuario o enlace de Instagram' },
  tiktok: { hosts: ['tiktok.com', 'www.tiktok.com', 'vm.tiktok.com', 'vt.tiktok.com'], prefijo: 'https://www.tiktok.com/@', etiqueta: 'Usuario o enlace de TikTok' },
  whatsapp: { hosts: ['wa.me', 'api.whatsapp.com', 'chat.whatsapp.com', 'www.whatsapp.com', 'whatsapp.com'], etiqueta: 'Número con código de país o enlace de WhatsApp' },
  youtube: { hosts: ['youtube.com', 'www.youtube.com', 'm.youtube.com', 'youtu.be'], prefijo: 'https://www.youtube.com/@', etiqueta: 'Usuario o enlace de YouTube' },
  otro: { etiqueta: 'Enlace HTTPS' }
};

let usuario;
let acceso = 0;
let ocupado = false;
let pendiente;
let controlador;

function informar(texto, error = false) {
  $('estado').textContent = texto;
  $('estado').dataset.error = String(error);
}

function actualizarControles() {
  const retenido = Boolean(pendiente);
  for (const id of ['rut', 'red', 'destino', 'grabar']) $(id).disabled = ocupado || retenido;
  $('reintentar').hidden = !retenido;
  $('reintentar').disabled = ocupado;
}

function rutValido(valor) {
  const texto = valor.trim().replace(/[.\s-]/g, '').toUpperCase();
  if (!/^[1-9]\d{5,7}[0-9K]$/.test(texto)) throw new Error('Ingresa un RUT válido con dígito verificador.');
  const cuerpo = texto.slice(0, -1);
  let suma = 0;
  for (const [indice, digito] of [...cuerpo].reverse().entries()) suma += Number(digito) * (2 + indice % 6);
  const resto = 11 - suma % 11;
  const dv = resto === 11 ? '0' : resto === 10 ? 'K' : String(resto);
  if (dv !== texto.at(-1)) throw new Error('El dígito verificador del RUT no coincide.');
  return cuerpo + '-' + dv;
}

function construirEnlace(red, valor) {
  if (!Object.hasOwn(redes, red)) throw new Error('Selecciona una red social.');
  const config = redes[red];
  let texto = valor.trim();
  if (!texto) throw new Error('Ingresa el perfil, número o enlace.');
  if (red === 'whatsapp' && /^\+?[\d\s().-]+$/.test(texto)) {
    const numero = texto.replace(/\D/g, '');
    if (!/^[1-9]\d{7,14}$/.test(numero)) throw new Error('Incluye el código de país. Ejemplo para Chile: +56 9 1234 5678.');
    texto = 'https://wa.me/' + numero;
  } else if (config.prefijo && /^@?[a-z0-9_.-]{1,60}$/i.test(texto) && !config.hosts.includes(texto.toLowerCase())) {
    texto = config.prefijo + texto.replace(/^@/, '');
  } else if (!/^[a-z][a-z0-9+.-]*:/i.test(texto) && /^[\w-]+(?:\.[\w-]+)+(?:[/?#]|$)/.test(texto)) {
    texto = 'https://' + texto;
  }

  let url;
  try {
    url = new URL(texto);
  } catch {
    throw new Error('Ingresa un enlace válido.');
  }
  if (url.protocol !== 'https:' || url.username || url.password || url.port ||
      !url.hostname.includes('.') || url.href.length > 512) {
    throw new Error('Usa un enlace HTTPS válido de hasta 512 caracteres.');
  }
  if (config.hosts && !config.hosts.includes(url.hostname)) {
    throw new Error('El enlace no corresponde a la red elegida.');
  }
  if (config.hosts && url.pathname === '/') throw new Error('Ingresa el enlace del perfil, número o contenido.');
  return url.href;
}

function mostrarEnlace() {
  const red = $('red').value;
  $('etiqueta-destino').textContent = redes[red]?.etiqueta || 'Perfil o enlace';
  try {
    $('enlace').textContent = construirEnlace(red, $('destino').value);
    $('vista-enlace').hidden = false;
  } catch {
    $('enlace').textContent = '';
    $('vista-enlace').hidden = true;
  }
}

async function guardarPendiente() {
  const registro = pendiente;
  if (!registro || usuario?.uid !== registro.datos.grabadoPor) return;
  try {
    await setDoc(registro.ref, { ...registro.datos, grabadoEn: serverTimestamp() });
  } catch (error) {
    const existente = await getDocFromServer(registro.ref).catch(() => null);
    if (!existente?.exists()) throw error;
  }
  if (pendiente !== registro) return;
  pendiente = undefined;
  $('form-smart-band').reset();
  mostrarEnlace();
  informar('Pulsera grabada y entrega registrada.');
}

$('red').addEventListener('change', mostrarEnlace);
$('destino').addEventListener('input', mostrarEnlace);

$('login').addEventListener('submit', async event => {
  event.preventDefault();
  $('entrar').disabled = true;
  informar('Iniciando sesión…');
  try {
    await signInWithEmailAndPassword(auth, $('correo').value.trim(), $('clave').value);
  } catch {
    informar('No fue posible iniciar sesión. Revisa el correo, la contraseña y la conexión.', true);
  } finally {
    $('clave').value = '';
    $('entrar').disabled = false;
  }
});

onIdTokenChanged(auth, async cuenta => {
  const version = ++acceso;
  if (cuenta?.uid !== usuario?.uid) {
    controlador?.abort();
    pendiente = undefined;
    $('form-smart-band').reset();
    mostrarEnlace();
  }

  if (cuenta) {
    try {
      const { claims } = await cuenta.getIdTokenResult();
      if (version !== acceso) return;
      usuario = typeof claims.perfilCoordinadorId === 'string' && claims.perfilCoordinadorId
        ? cuenta : undefined;
    } catch {
      if (version !== acceso) return;
      usuario = undefined;
    }
  } else {
    usuario = undefined;
  }
  $('ingreso').hidden = Boolean(cuenta);
  $('smart-band').hidden = !usuario;
  actualizarControles();
  if (ocupado || pendiente) return;
  if (usuario) {
    informar('Usa Chrome en Android con NFC activado. Al grabar, el enlace reemplazará el contenido actual de la pulsera.');
  } else {
    informar(cuenta ? 'Tu cuenta no tiene un perfil de coordinador habilitado.' : 'Inicia sesión con tu cuenta de Rai Trai.', Boolean(cuenta));
  }
});

$('form-smart-band').addEventListener('submit', async event => {
  event.preventDefault();
  if (ocupado || pendiente || !usuario) return;
  const uid = usuario.uid;
  let datos;
  let url;
  try {
    const rut = rutValido($('rut').value);
    const red = $('red').value;
    url = construirEnlace(red, $('destino').value);
    datos = { rut, red, grabadoPor: uid };
    if (!window.isSecureContext || !('NDEFReader' in window)) {
      throw new Error('Para grabar, abre este enlace por HTTPS en Chrome para Android con NFC.');
    }
  } catch (error) {
    informar(error.message, true);
    return;
  }

  const ref = doc(collection(db, 'nfc_regalos'));
  ocupado = true;
  actualizarControles();
  controlador = new AbortController();
  const espera = setTimeout(() => controlador.abort(), 30000);
  informar('Acerca la pulsera que quieres regrabar y mantenla quieta.');
  try {
    await new NDEFReader().write({ records: [{ recordType: 'url', data: url }] }, {
      overwrite: true,
      signal: controlador.signal
    });
    if (usuario?.uid !== uid || auth.currentUser?.uid !== uid) {
      informar('La pulsera se grabó, pero la sesión cambió antes de registrar la entrega.', true);
      return;
    }
    pendiente = { ref, datos };
    informar('Pulsera grabada. Guardando el registro…');
    await guardarPendiente();
  } catch (error) {
    informar(pendiente
      ? 'La pulsera quedó grabada. Reintenta guardar el registro sin volver a acercarla.'
      : error.name === 'AbortError'
        ? 'La escritura se canceló o se agotó la espera. Vuelve a intentarlo.'
        : 'No se pudo grabar. Comprueba que NFC esté activado y que la pulsera sea compatible y permita escritura.', true);
  } finally {
    clearTimeout(espera);
    controlador = undefined;
    ocupado = false;
    actualizarControles();
  }
});

$('reintentar').addEventListener('click', async () => {
  if (ocupado || !pendiente) return;
  ocupado = true;
  actualizarControles();
  informar('Guardando el registro…');
  try {
    await guardarPendiente();
  } catch {
    informar('El registro todavía no se pudo guardar. Revisa la conexión o los permisos de Firestore y reintenta.', true);
  } finally {
    ocupado = false;
    actualizarControles();
  }
});
