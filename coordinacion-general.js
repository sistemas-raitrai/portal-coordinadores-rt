import { crearBotonSeguroMedico } from './seguro-medico-portal.js';
import { mostrarResultadosEncuesta } from './resultados-encuesta-portal.js';
import { abrirManifiestoGeneral } from './coordinacion-general-manifiesto.js?v=1';
import { mostrarCaja } from './coordinacion-general-caja.js?v=20261228-auditoria-v2';
import { auth, db } from './firebase-init-portal.js';
import { onAuthStateChanged, signInWithEmailAndPassword, signOut } from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-auth.js';

import {
  collection, doc, getDocs, onSnapshot, query, runTransaction, serverTimestamp, where
} from 'https://www.gstatic.com/firebasejs/11.7.3/firebase-firestore.js';

import { mostrarHoteles, mostrarComidas, mostrarComidasDestino, mostrarDocumentos, mostrarRenuncia } from './coordinacion-general-consultas.js?v=ficha-operativa';

const API = 'https://southamerica-west1-sist-op-rt.cloudfunctions.net/controlCoordinadoresApi';
const $ = id => document.getElementById(id);
const labels = {
  itinerario: 'Itinerario',
  hoy: 'Agenda de hoy',
  bitacora: 'Bitácora',
  nomina: 'Nómina y Manifiesto',
  contador: 'Contador',
  hoteles: 'Hoteles',
  comidas: 'Dietas especiales',
  turnosComida: 'Turnos de Comida',
  documentos: 'Documentos',
  vouchers: 'Vouchers',
  nfc: 'Grabar pulseras',
  leerPulseras: 'Leer pulseras',
  renuncia: 'Renuncia a actividad',
  encuestas: 'Resultados de encuestas',
  caja: 'Caja',
  buses: 'Buses Bariloche'
};

let account, access, section;
let vistaCoordinadorId = '';
let puedeVerOperacionPropia = false;
let cambiosVistaEnCurso = 0;
const edicionesStaff = new Map();
let generation = 0;
let detenerPulseras = () => {};
let detenerBuses = () => {};

function nuevaVista() {
  detenerPulseras();
  detenerBuses();
  detenerBuses = () => {};
  detenerPulseras = () => {};
  return ++generation;
}

async function api(action, data = {}) {
  const usuario = account;
  const vista = vistaCoordinadorId;
  const vistaActual = generation;
  const destinoVista = vista ? $('destino').value : '';
  const escritura = /Guardar|Crear|Subir|Confirmar|Eliminar|Corregir|Resolver|Enviar|Marcar|Asistencia|^generalVoucherLote$|^my(?:Profile|Asset)Save$/.test(action);
  if (vista && escritura) cambiosVistaEnCurso++;
  try {
    const token = await usuario.getIdToken();
    if (usuario !== account || vista !== vistaCoordinadorId) throw new Error('La vista cambió. Abre el módulo nuevamente.');
    const response = await fetch(API, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + token },
      body: JSON.stringify({ action, data: vista ? { destino: destinoVista, ...data } : data,
        requestId: crypto.randomUUID(), ...(vista ? { vistaCoordinadorId: vista } : {}) })
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok || !result.ok) throw new Error(result.error || 'No se pudo consultar Coordinación General.');
    if (vista && escritura && vistaActual === generation) {
      for (const campo of edicionesStaff.keys()) {
        const tarjeta = campo.closest('[data-voucher-grupo]');
        if (action === 'generalVoucherAsistencia' && tarjeta?.dataset.voucherGrupo === data.grupoId &&
            tarjeta.dataset.voucherActividad === data.actividad &&
            ['estudiantes','adultos','observaciones'].includes(campo.name) &&
            String(data[campo.name] ?? '') === campo.value) edicionesStaff.set(campo, campo.value);
        if (action === 'generalVoucherEnviar' && tarjeta?.dataset.voucherGrupo === data.grupoId &&
            tarjeta.dataset.voucherActividad === data.actividad &&
            ['destinatario','asunto','mensaje'].includes(campo.name) &&
            String(data[campo.name] ?? '') === campo.value) edicionesStaff.set(campo, campo.value);
      }
    }
    return result;
  } finally {
    if (vista && escritura) cambiosVistaEnCurso--;
  }
}

async function apiPasajeros(accion, datos, { pdf = false } = {}) {
  const vista = vistaCoordinadorId;
  const usuario = account;
  const token = await account.getIdToken();
  if (usuario !== account || vista !== vistaCoordinadorId) throw new Error('La vista cambió.');
  const respuesta = await fetch(
    'https://southamerica-west1-sist-op-rt.cloudfunctions.net/consultarPulseraPublica',
    {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + token },
      cache: 'no-store',
      body: JSON.stringify({ accion, ...datos, ...(vista ? { vistaCoordinadorId: vista } : {}) })
    }
  );
  if (pdf && respuesta.ok && respuesta.headers.get('Content-Type')?.startsWith('application/pdf')) {
    return respuesta.blob();
  }
  const resultado = await respuesta.json().catch(() => ({}));
  if (!respuesta.ok || !resultado.ok) {
    throw new Error(resultado.error || resultado.message || 'No se pudo consultar el grupo.');
  }
  return resultado;
}

function esc(valor) {
  const nodo = document.createElement('span');
  nodo.textContent = String(valor ?? '');
  return nodo.innerHTML.replaceAll(String.fromCharCode(34), '&quot;').replaceAll(String.fromCharCode(39), '&#39;');
}

function buildPassengerHtml(
  passenger,
  group
) {
  const identity =
    passenger.identificacion ||
    {};

  const contact =
    passenger.contactoPrincipal ||
    {};

  const secondaryContact =
    passenger.contactoSecundario ||
    {};

  const emergency =
    passenger.emergencia ||
    {};

  const secondaryEmergency =
    passenger.emergenciaSecundaria ||
    {};

  const health =
    passenger.salud ||
    {};

  const alerts =
    Array.isArray(
      passenger.alertasMedicas
    )
      ? passenger.alertasMedicas
      : [];

  const statusClass =
    passenger.anulado
      ? "danger"
      : passenger.fichaCompleta
        ? "ok"
        : "warn";

  return ("\n    <div class=\"person-header\">\n      <h3>\n        " + String((esc(
          identity.nombreCompleto ||
          passenger.nombreCompleto ||
          "Pasajero"
        ))) + "\n      </h3>\n\n      <p>\n        " + String((esc(
          [
            passenger.tipo,
            group.nombre ||
            group.colegio,
            group.destino
          ]
            .filter(Boolean)
            .join(" · ")
        ))) + "\n      </p>\n\n      <div class=\"status-row\">\n        <span class=\"status-pill " + String((statusClass)) + "\">\n          " + String((passenger.anulado
              ? "Anulado / no viaja"
              : passenger.fichaCompleta
                ? "Ficha médica completa"
                : "Ficha médica pendiente")) + "\n        </span>\n\n        " + String((alerts.length
            ? ("\n              <span class=\"status-pill danger\">\n                " + String((alerts.length)) + " alerta(s)\n              </span>\n            ")
            : ("\n              <span class=\"status-pill ok\">\n                Sin alertas detectadas\n              </span>\n            "))) + "\n      </div>\n    </div>\n\n    " + String((alerts.length
        ? ("\n          <div class=\"alerts-box\">\n            <h4>\n              Alertas médicas\n            </h4>\n\n            <ul>\n              " + String((alerts
                .map(
                  (
                    alert
                  ) => ("\n                    <li>\n                      " + String((esc(alert))) + "\n                    </li>\n                  ")
                )
                .join(""))) + "\n            </ul>\n          </div>\n        ")
        : "")) + "\n\n    " + String((buildSection(
      "Identificación",
      [
        [
          "Documento",
          identity.documento ||
          passenger.documento
        ],
        [
          "Fecha de nacimiento",
          identity.fechaNacimiento
        ],
        [
          "Edad",
          identity.edad
        ],
        [
          "Género",
          identity.genero
        ],
        [
          "Nacionalidad",
          identity.nacionalidad
        ],
        [
          "Tipo de viajante",
          passenger.tipoViajante
        ]
      ]
    ))) + "\n\n    " + String((buildSection(
      "Contacto principal",
      [
        [
          "Nombre",
          contact.nombre
        ],
        [
          "Relación",
          contact.relacion
        ],
        [
          "Teléfono",
          contact.telefono
        ],
        [
          "Correo",
          contact.correo
        ]
      ]
    ))) + "\n\n    " + String((buildSection(
      "Contacto secundario",
      [
        [
          "Nombre",
          secondaryContact.nombre
        ],
        [
          "Relación",
          secondaryContact.relacion
        ],
        [
          "Teléfono",
          secondaryContact.telefono
        ],
        [
          "Correo",
          secondaryContact.correo
        ]
      ]
    ))) + "\n\n    " + String((buildSection(
      "Contacto de emergencia",
      [
        [
          "Nombre",
          emergency.nombre
        ],
        [
          "Relación",
          emergency.relacion
        ],
        [
          "Teléfono",
          emergency.telefono
        ],
        [
          "Correo",
          emergency.correo
        ]
      ]
    ))) + "\n\n    " + String((buildSection(
      "Emergencia secundaria",
      [
        [
          "Nombre",
          secondaryEmergency.nombre
        ],
        [
          "Relación",
          secondaryEmergency.relacion
        ],
        [
          "Teléfono",
          secondaryEmergency.telefono
        ]
      ]
    ))) + "\n\n    " + String((buildMedicalSection(
      health
    ))) + "\n  ");
}

function buildMedicalSection(
  health
) {
  const rows = [
    [
      "Grupo sanguíneo",
      health.grupoSanguineo
    ],
    [
      "Discapacidad",
      health.discapacidad
    ],
    [
      "Ayudas técnicas",
      health.ayudasTecnicas
    ],
    [
      "Apoyos de autonomía",
      health.apoyosAutonomia
    ],
    [
      "Neurodivergencia",
      health.neurodivergencia
    ],
    [
      "Factores de sobrecarga",
      health.neuroFactores
    ],
    [
      "Estrategias de regulación",
      health.neuroEstrategias
    ],
    [
      "Apoyos neurodivergencia",
      health.neuroApoyos
    ],
    [
      "Salud mental",
      health.saludMental
    ],
    [
      "Enfermedad de base",
      health.enfermedadBase
    ],
    [
      "Salud general",
      health.saludGeneral
    ],
    [
      "Cirugías previas",
      health.cirugiasPrevias
    ],
    [
      "Emergencias médicas",
      health.emergenciaMedica
    ],
    [
      "Medicamentos",
      health.medicamentos
    ],
    [
      "Medicamentos prohibidos",
      health.medicamentosProhibidos
    ],
    [
      "Alergias",
      health.alergias
    ],
    [
      "Alergias alimentarias",
      health.alergiasAlimentarias
    ],
    [
      "Dieta principal",
      health.dietaPrincipal
    ],
    [
      "Restricciones alimentarias",
      health.dietaRestricciones
    ],
    [
      "Dieta especial",
      health.dieta
    ],
    [
      "Otros antecedentes",
      health.otrosAntecedentes
    ]
  ];

  return buildSection(
    "Ficha médica",
    rows,
    {
      medical:
        true,

      note:
        "Información confidencial para uso operativo durante el viaje."
    }
  );
}

function buildSection(
  title,
  rows,
  options = {}
) {
  const visible =
    rows.filter(
      (
        [
          _,
          value
        ]
      ) =>
        value !== undefined &&
        value !== null &&
        String(
          value
        ).trim() !== ""
    );

  if (!visible.length) {
    return "";
  }

  return ("\n    <section class=\"info-section " + String((options.medical
        ? "medical"
        : "")) + "\">\n      <h3>\n        " + String((esc(title))) + "\n      </h3>\n\n      " + String((options.note
          ? ("\n            <p class=\"section-note\">\n              " + String((esc(options.note))) + "\n            </p>\n          ")
          : "")) + "\n\n      <div class=\"data-grid\">\n        " + String((visible
          .map(
            (
              [
                label,
                value
              ]
            ) => ("\n              <div class=\"data-card\">\n                <span>\n                  " + String((esc(label))) + "\n                </span>\n\n                <strong>\n                  " + String((esc(value))) + "\n                </strong>\n              </div>\n            ")
          )
          .join(""))) + "\n      </div>\n    </section>\n  ");
}

let bibliotecaXlsNomina;

function cargarBibliotecaXlsNomina() {
  bibliotecaXlsNomina ??= new Promise((resolve, reject) => {
    const script = document.createElement('script');
    script.src = 'https://cdn.sheetjs.com/xlsx-0.20.3/package/dist/xlsx.full.min.js';
    script.onload = () => window.XLSX ? resolve(window.XLSX) : reject(new Error('Excel no está disponible.'));
    script.onerror = () => {
      script.remove();
      reject(new Error('No se pudo cargar el exportador Excel.'));
    };
    document.head.append(script);
  }).catch(error => {
    bibliotecaXlsNomina = undefined;
    throw error;
  });
  return bibliotecaXlsNomina;
}

async function exportarNominaXls({ destino, grupoId, vigente }) {
  const [XLSX, { filas, numeroNegocio }] = await Promise.all([
    cargarBibliotecaXlsNomina(),
    apiPasajeros('exportarNominaCoordinacionGeneral', { destino, grupoId })
  ]);

  if (!vigente()) return;
  if (!filas.length) throw new Error('Este grupo no tiene pasajeros para exportar.');

  const encabezados = [
    'Nombre',
    'Apellido',
    'Número de Documento',
    'Fecha de nacimiento',
    'nombre del contrato',
    'sexo',
    'acompañante',
    'Colegio'
  ];

  const hoja = XLSX.utils.aoa_to_sheet([encabezados, ...filas]);
  hoja['!cols'] = [24, 26, 24, 22, 24, 14, 16, 30].map(wch => ({ wch }));

  const libro = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(libro, hoja, 'Nómina');

  const contrato = String(numeroNegocio ?? '').replace(/[^a-z0-9_-]+/gi, '-');
  XLSX.writeFile(libro, ("Nomina-" + String((contrato || 'grupo')) + ".xlsx"), { bookType: 'xlsx' });
}

async function cargarPasajeros() {
  const request = nuevaVista();
  const resultado = $('resultado');
  resultado.replaceChildren();
  const grupoId = $('grupo').value;
  if (!grupoId) return;
  const destino = destination().id;
  const soloFichas = !destination().modulos.includes('nomina');
  const puedeVerFichas = destination().modulos.includes('fichas');
  resultado.textContent = 'Cargando pasajeros…';

  try {
    const { pasajeros } = await apiPasajeros(
      soloFichas ? 'pasajerosFichaCoordinacionGeneral' : 'nominaCoordinacionGeneral',
      { destino, grupoId }
    );
    if (request !== generation) return;
    resultado.textContent = pasajeros.length
      ? ("Integrantes · " + String((pasajeros.length)) + "")
      : 'Sin integrantes disponibles.';

    if (!soloFichas) {
      const manifiesto = document.createElement('button');
      manifiesto.type = 'button';
      manifiesto.textContent = 'Abrir manifiesto';
      manifiesto.className = 'cg-nomina-manifiesto';
      const usuario = account;
      const vista = vistaCoordinadorId;
      const vigente = () => request === generation && usuario === account && vista === vistaCoordinadorId;
      manifiesto.onclick = () => {
        if (!vigente()) return;
        void abrirManifiestoGeneral({
          clave: JSON.stringify([usuario.uid, vista, destino, grupoId]),
          vigente,
          cargar: () => apiPasajeros('manifiestoCoordinacionGeneral', { destino, grupoId })
        });
      };
      const acciones = document.createElement('div');
      acciones.className = 'cg-nomina-acciones';
      const exportar = document.createElement('button');
      exportar.type = 'button';
      exportar.textContent = 'Exportar lista XLSX';
      const estadoExportacion = document.createElement('div');
      estadoExportacion.setAttribute('role', 'status');
      exportar.onclick = async () => {
        if (!vigente()) return;
        exportar.disabled = true;
        estadoExportacion.textContent = 'Preparando XLS…';
        try {
          await exportarNominaXls({ destino, grupoId, vigente });
          if (vigente()) estadoExportacion.textContent = '';
        } catch (error) {
          if (vigente()) estadoExportacion.textContent = error.message || 'No se pudo exportar la lista.';
        } finally {
          exportar.disabled = false;
        }
      };
      const seguro = crearBotonSeguroMedico({
        vigente,
        consultar: (datos, opciones) =>
          apiPasajeros('seguroMedicoCoordinacionGeneral', { destino, grupoId, ...datos }, opciones)
      });
      acciones.append(manifiesto, seguro, exportar, estadoExportacion);
      resultado.append(acciones);
    }

    for (const pasajero of pasajeros) {
      const fila = document.createElement('article');
      const nombre = document.createElement('strong');
      nombre.textContent = pasajero.nombre;
      fila.append(nombre);

      if (!soloFichas && pasajero.talla) {
        const talla = document.createElement('p');
        talla.textContent = 'Polera ' + pasajero.talla;
        fila.append(talla);
      }
      if (puedeVerFichas) {
        const boton = document.createElement('button');
        boton.type = 'button';
        boton.textContent = 'Ver ficha';
        boton.setAttribute('aria-label', 'Ver ficha de ' + pasajero.nombre);
        const ficha = document.createElement('div');
        ficha.hidden = true;
        boton.setAttribute('aria-expanded', 'false');
        boton.addEventListener('click', async () => {
          if (!ficha.hidden) {
            ficha.hidden = true;
            ficha.replaceChildren();
            boton.setAttribute('aria-expanded', 'false');
            return;
          }
          ficha.hidden = false;
          ficha.textContent = 'Cargando ficha…';
          boton.disabled = true;
          boton.setAttribute('aria-expanded', 'true');
          try {
            const datos = await apiPasajeros('fichaCoordinacionGeneral', {
              destino, grupoId, grupoVentasId: pasajero.grupoVentasId, inscripcionId: pasajero.inscripcionId
            });
            if (request === generation) ficha.innerHTML = buildPassengerHtml(datos.pasajero, datos.grupo);
          } catch (error) {
            if (request === generation) ficha.textContent = error.message;
          } finally {
            boton.disabled = false;
          }
        });
        fila.append(boton, ficha);
      }
      resultado.append(fila);
    }
  } catch (error) {
    if (request === generation) resultado.textContent = error.message;
  }
}

function remember(value) {
  try {
    const key = 'rt-general-destino-' + account.uid + (vistaCoordinadorId ? '-' + vistaCoordinadorId : '');
    if (value !== undefined) localStorage.setItem(key, value);
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}

function destination() {
  return access.destinos.find(item => item.id === $('destino').value);
}

function normalizarRolCoordinacion(perfil){
  return String(perfil || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .toLowerCase().trim().replace(/[\s_-]+/g, ' ');
}

function esPerfilCoordinacionGeneral(perfil){
  return ['coordinador general', 'coordinacion general'].includes(normalizarRolCoordinacion(perfil));
}

function esPerfilAsistenteOMonitor(perfil){
  return ['asistente general', 'asistente de coordinacion general',
    'asistente coordinacion general', 'monitor'].includes(normalizarRolCoordinacion(perfil));
}

function perfilesCoordinacionActual(){
  if (vistaCoordinadorId){
    const opcion = Array.from(selectorStaff.options).find(item => item.value === vistaCoordinadorId);
    return [opcion?.dataset.rol || access?.perfil];
  }
  return [access?.perfil, access?.rol];
}

function puedeLeerPulserasCoordinacion(){
  return Boolean(account && access) && perfilesCoordinacionActual().some(perfil =>
    esPerfilCoordinacionGeneral(perfil) || esPerfilAsistenteOMonitor(perfil));
}

function esDestinoBariloche(destino){
  return /\bbariloche\b/i.test(`${destino?.nombre || ''} ${destino?.id || ''}`);
}

function puedeAbrirTurnosComida(destino){
  return puedeLeerPulserasCoordinacion() && esDestinoBariloche(destino);
}

function renderMenu() {
  nuevaVista();
  section = '';
  $('contenido').hidden = true;
  $('resultado').replaceChildren();
  const contenedor = $('menu');
  contenedor.replaceChildren();
  const selected = destination();
  if (!selected) return;

  const disponibles = new Set(selected.modulos.map(id => id === 'fichas' ? 'nomina' : id));
  // Los accesos adicionales conservan las condiciones del portal.
  disponibles.delete('turnosComida');
  disponibles.delete('buses');
  if (esDestinoBariloche(selected) && perfilesCoordinacionActual().some(p => esPerfilCoordinacionGeneral(p) || (esPerfilAsistenteOMonitor(p) && normalizarRolCoordinacion(p) !== 'monitor'))) disponibles.add('buses');
  disponibles.delete('leerPulseras');
  if (perfilesCoordinacionActual().some(esPerfilAsistenteOMonitor)) disponibles.delete('caja');
  if (puedeAbrirTurnosComida(selected)) disponibles.add('turnosComida');
  if (puedeLeerPulserasCoordinacion()) disponibles.add('leerPulseras');
  if (disponibles.has('itinerario')) disponibles.add('vouchers');
  if (disponibles.has('hoy')) disponibles.add('contador');

  const bariloche = esDestinoBariloche(selected);
  const filas = [
    ['caja', 'buses'],
    ['hoy', 'itinerario'],
    [bariloche ? 'turnosComida' : 'hoteles', 'comidas'],
    ['nfc', 'leerPulseras'],
    ['contador', 'vouchers'],
    bariloche ? ['nomina', 'hoteles'] : ['nomina'],
    ['bitacora', 'renuncia'],
    ['documentos', 'encuestas']
  ];
  const ordenados = new Set(filas.flat());
  for (const id of disponibles) {
    if (!ordenados.has(id)) filas.push([id]);
  }

  contenedor.style.display = 'grid';
  contenedor.style.gridTemplateColumns = 'repeat(2, minmax(0, 1fr))';
  for (const fila of filas) {
    const visible = fila.filter(id => disponibles.has(id));
    for (const id of visible) {
      const button = document.createElement('button');
      button.type = 'button';
      button.textContent = labels[id] || id;
      button.style.whiteSpace = 'normal';
      if (visible.length === 1) button.style.gridColumn = '1 / -1';
      if (id === 'caja') button.classList.add('cg-modulo-caja');

      if (id === 'leerPulseras') {
        button.addEventListener('click', abrirLectorCoordinacion);
      } else {
        button.addEventListener('click', () => {
          for (const item of contenedor.children) item.removeAttribute('aria-current');
          button.setAttribute('aria-current', 'true');
          section = id;
          $('titulo').textContent = labels[id] || id;
          $('contenido').hidden = false;
          $('titulo').focus();
          void openModule();
        });
      }
      contenedor.append(button);
    }
  }
}

async function openModule() {
  const request = nuevaVista();
  $('grupo').hidden = $('label-grupo').hidden = true;
  $('grupo').replaceChildren();
  $('resultado').textContent = 'Cargando…';
  if (section === 'buses') {
    const destino = destination();
    const usuario = account;
    const vista = vistaCoordinadorId;
    const vigente = () => request === generation && usuario === account &&
      vista === vistaCoordinadorId && destination()?.id === destino?.id &&
      esDestinoBariloche(destino) && perfilesCoordinacionActual().some(p =>
        esPerfilCoordinacionGeneral(p) || (esPerfilAsistenteOMonitor(p) && normalizarRolCoordinacion(p) !== 'monitor'));
    if (!vigente()) { $('resultado').textContent = 'Disponible para Coordinación General de Bariloche.'; return; }
    try {
      const { mostrarBusesBariloche } = await import('./coordinacion-general-buses.js?v=1');
      if (!vigente()) return;
      const cerrar = await mostrarBusesBariloche({ api, destino: destino.id, panel: $('resultado'), vigente, usuario, hotelGrupo: hotelesGrupoEnFecha });
      if (vigente()) detenerBuses = cerrar;
      else cerrar?.();
    } catch (error) {
      if (vigente()) $('resultado').textContent = error.message;
    }
    return;
  }
  if (section === 'turnosComida') {
    const destino = destination();
    const usuario = account;
    const vista = vistaCoordinadorId;
    const vigente = () => request === generation && usuario === account &&
      vista === vistaCoordinadorId && destination()?.id === destino?.id &&
      puedeAbrirTurnosComida(destino);
    if (!vigente()) {
      $('resultado').textContent = 'Turnos de Comida está disponible para la coordinación de Bariloche.';
      return;
    }
    try {
      const { mostrarTurnosComida } = await import('./coordinacion-general-turnos-comida.js?v=1');
      if (vigente()) await mostrarTurnosComida({ api, destino: destino.id, panel: $('resultado'), vigente });
    } catch (error) {
      if (vigente()) $('resultado').textContent = error.message;
    }
    return;
  }
  if (section === 'vouchers') {
    mostrarVouchers(request, destination().id);
    return;
  }
  if (section === 'contador') {
    mostrarContadorGeneral(request, destination().id);
    return;
  }
  if (section === 'hoy') {
    mostrarHoy(request, destination().id);
    return;
  }
  if (section === 'bitacora') {
    mostrarBitacora(request, destination().id);
    return;
  }
  const vistas = { encuestas: mostrarEncuestasGeneral, comidas: mostrarComidasDestino, hoteles: mostrarHoteles, documentos: mostrarDocumentos, caja: mostrarCaja };
  if (vistas[section]) {
    const vista = vistaCoordinadorId;
    const usuario = account;
    const apiModulo = (action, data) => {
      if (vista !== vistaCoordinadorId || usuario !== account || request !== generation) {
        return Promise.reject(new Error('La vista cambió. Abre el módulo nuevamente.'));
      }
      return api(action, data);
    };
    void vistas[section]({ api: apiModulo, destino: destination().id, panel: $('resultado'), vigente: () => request === generation });
    return;
  }
  if (!['itinerario', 'nomina', 'nfc', 'comidas', 'renuncia'].includes(section)) {
    $('resultado').textContent = 'Esta función no está disponible en esta versión del portal.';
    return;
  }
  try {
    const { grupos } = await api('generalGrupos', { destino: destination().id, incluirVendedor:true });
    if (request !== generation) return;
    $('resultado').textContent = grupos.length ? '' : 'No hay grupos para este destino.';
    if (!grupos.length) return;
    $('grupo').append(new Option('Selecciona un grupo', ''));
    for (const group of grupos) {
      const inicio = group.fechaInicio?.split('-').reverse().join('/');
      const nombre = ("" + String((inicio ? 'Inicio ' + inicio : 'Sin fecha de inicio')) + " · " + String((group.nombre)) + "");
      $('grupo').append(new Option(nombre + ' · Vendedor: ' + (group.vendedor || 'Sin informar'), group.id));
    }
    $('grupo').hidden = $('label-grupo').hidden = false;
  } catch (error) {
    if (request === generation) $('resultado').textContent = error.message;
  }
}

async function mostrarEncuestasGeneral({api,destino,panel,vigente}) {
  const selector = document.createElement('select');
  selector.setAttribute('aria-label','Grupo');
  const salida = document.createElement('div');
  salida.setAttribute('aria-live','polite');
  const {grupos} = await api('generalGrupos',{destino,incluirVendedor:true}).catch(error=>{
    if (vigente()) panel.textContent = error.message;
    return {};
  });
  if (!vigente() || !grupos) return;
  selector.append(new Option('Selecciona un grupo',''),...grupos.map(g=>new Option(g.nombre + ' · Vendedor: ' + (g.vendedor || 'Sin informar'),g.id)));
  panel.replaceChildren(selector,salida);
  let consulta = 0;
  selector.addEventListener('change',async ()=>{
    const turno = ++consulta;
    const grupoId = selector.value;
    salida.textContent = grupoId ? 'Cargando resultados…' : '';
    if (!grupoId) return;
    try {
      const datos = await api('generalResultadosEncuesta',{destino,grupoId});
      if (vigente() && turno === consulta) mostrarResultadosEncuesta(salida,datos);
    } catch (error) {
      if (vigente() && turno === consulta) salida.textContent = error.message;
    }
  });
}

function mostrarVouchers(request, destino) {
  const panel = $('resultado');
  panel.innerHTML = ("\n    <style>\n      .cg-voucher-actividad{padding:.9rem;border:1px solid var(--borde);border-radius:.65rem;margin-block:.7rem}\n      .cg-voucher-actividad>summary{cursor:pointer}\n      .cg-voucher-form input,.cg-voucher-form textarea{display:block;width:100%;max-width:100%;padding:.5rem;border:1px solid var(--borde);border-radius:.5rem}\n      .cg-voucher-form fieldset{min-width:0;border:1px solid var(--borde);border-radius:.5rem}\n      .cg-voucher-form label>input,.cg-voucher-form label>textarea{margin-top:.25rem}\n    </style>\n    <form class=\"cg-voucher-form\">\n      <label>Fecha de la actividad <input type=\"date\" name=\"fecha\" required value=\"" + String((hoyChileAgenda())) + "\"></label>\n      <button type=\"submit\">Consultar vouchers</button>\n    </form>\n    <p role=\"status\"></p>\n    <div></div>");
  const form = panel.querySelector('form');
  const estado = panel.querySelector('[role=status]');
  const lista = panel.lastElementChild;
  let consulta = 0;
  const abiertas = new Set();
  let resultados;
  const actividad = selectorActividadGeneral(() => void cargar('', true));
  form.insertBefore(actividad.etiqueta, form.querySelector('button'));
  lista.addEventListener('mostrar-todos-vouchers', () => {
    actividad.limpiar();
  });
  estiloPanelActividad(form, lista);

  async function cargar(aviso = "", reusar = false) {
    const numero = ++consulta;
    const dia = form.elements.fecha.value;
    const vigente = () => request === generation && numero === consulta;
    lista.replaceChildren();
    estado.textContent = 'Consultando vouchers…';
    try {
      let filas;
      if (reusar && resultados?.dia === dia) filas = resultados.filas;
      else {
        const [vouchers, info] = await Promise.all([
          api('generalVouchers', { destino, fecha: dia }),
          api('generalGrupos', { destino, incluirVendedor:true }).catch(() => ({grupos:[]}))
        ]);
        const vendedores = new Map(info.grupos.map(g => [g.id, g.vendedor]));
        filas = vouchers.filas.map(fila => ({...fila, vendedor:vendedores.get(fila.grupoId) || 'No disponible'}));
      }
      if (!vigente()) return;
      resultados = { dia, filas };
      actividad.opciones(filas.map(fila => fila.actividad));
      const enviados = filas.filter(fila => fila.correo?.estado === 'ENVIADA').length;
      estado.textContent = filas.length
        ? ("" + String((filas.length)) + " vouchers · " + String((enviados)) + " enviados · " + String((filas.length - enviados)) + " sin envío confirmado")
        : 'No hay actividades con Voucher por correo para esta fecha.';
      if (aviso) estado.textContent = aviso + ' · ' + estado.textContent;
      const actividades = new Map();
      for (const fila of filas) {
        if (actividad.campo.value && claveContadorGeneral(fila.actividad) !== claveContadorGeneral(actividad.campo.value)) continue;
        const clave = [fila.actividad, fila.proveedor].map(valor => String(valor || '').trim()
          .normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/\s+/g, ' ')).join('|');
        if (!actividades.has(clave)) actividades.set(clave, []);
        actividades.get(clave).push(fila);
      }
      for (const [clave, grupos] of actividades) {
        const tarjeta = actividadVoucherGeneral(grupos, { destino, fecha: dia }, vigente, () => {
          const cantidad = filas.filter(fila => fila.correo?.estado === 'ENVIADA').length;
          estado.textContent = ("" + String((filas.length)) + " vouchers · " + String((cantidad)) + " enviados · " + String((filas.length - cantidad)) + " pendientes");
        }, dia + clave, abiertas, filas);
        tarjeta.className = 'cg-voucher-actividad';
        lista.append(tarjeta);
      }
    } catch (error) {
      if (vigente()) estado.textContent = error.message;
    }
  }

  form.addEventListener('submit', event => {
    event.preventDefault();
    void cargar();
  });
  form.elements.fecha.addEventListener('change', () => {
    if (form.reportValidity()) void cargar();
  });
  void cargar();
}

function actividadVoucherGeneral(filas, filtros, vigente, actualizar, clave, abiertas, filasDia) {
  const seccion = document.createElement('details');
  seccion.open = abiertas.has(clave);
  seccion.addEventListener('toggle', () => {
    if (seccion.open) abiertas.add(clave);
    else abiertas.delete(clave);
  });
  const contarEnviados = () => filas.filter(fila => fila.correo?.estado === 'ENVIADA').length;
  const seleccionables = filas.filter(fila => !fila.ambiguo);
  const correos = [...new Set(seleccionables.map(fila => String(fila.destinatario || '').trim().toLowerCase()).filter(Boolean))];
  seccion.innerHTML = ("\n    <summary><strong>" + String((esc(filas[0].actividad))) + "</strong> · " + String((esc(filas[0].proveedor || 'Proveedor sin registrar'))) + "\n      · <span data-balance>" + String((filas.length)) + " grupos · " + String((contarEnviados())) + " enviados · " + String((filas.length - contarEnviados())) + " pendientes</span></summary>\n    <div data-grupos></div>\n    " + String((seleccionables.length ? ("<details>\n      <summary>Enviar o descargar varios vouchers</summary>\n      <form class=\"cg-voucher-form\" data-lote>\n        <label>Destinatario del correo conjunto <input name=\"destinatario\" type=\"email\" maxlength=\"254\" value=\"" + String((esc(correos.length === 1 ? correos[0] : ''))) + "\"></label>\n        <label>Asunto <input name=\"asunto\" maxlength=\"250\" value=\"" + String((esc(('RAITRAI - Vouchers · ' + filas[0].actividad + ' · ' + dmy(filtros.fecha)).slice(0, 250)))) + "\"></label>\n        <label>Mensaje <textarea name=\"mensaje\" rows=\"4\" maxlength=\"10000\">Hola,&#10;&#10;Adjuntamos los vouchers de los grupos seleccionados para este servicio.&#10;&#10;Saludos,&#10;Coordinación General · Rai Trai</textarea></label>\n        <button type=\"button\" data-completo>Descargar actividad completa (PDF)</button>\n        <button type=\"button\" data-descargar>Descargar seleccionados en ZIP</button>\n        <button type=\"button\" data-enviar>Enviar seleccionados en un correo</button>\n        <p role=\"status\"></p>\n      </form>\n    </details>") : '')) + "");

  function actualizarActividad() {
    const enviados = contarEnviados();
    seccion.querySelector('[data-balance]').textContent =
      ("" + String((filas.length)) + " grupos · " + String((enviados)) + " enviados · " + String((filas.length - enviados)) + " pendientes");
    actualizar();
  }
  const grupos = [];
  const lista = seccion.querySelector('[data-grupos]');
  for (const fila of filas) {
    const tarjeta = tarjetaVoucherGeneral(fila, filtros, vigente, actualizarActividad, filasDia);
    if (!fila.ambiguo) {
      const etiqueta = document.createElement('label');
      const checkbox = document.createElement('input');
      checkbox.type = 'checkbox';
      checkbox.checked = !['ENVIADA', 'ENVIANDO', 'POR_CONFIRMAR'].includes(fila.correo?.estado);
      etiqueta.append(checkbox, ' Seleccionar para enviar o descargar');
      tarjeta.prepend(etiqueta);
      grupos.push({ fila, tarjeta, checkbox });
    }
    lista.append(tarjeta);
  }

  const form = seccion.querySelector('form[data-lote]');
  if (!seleccionables.length || !form) return seccion;
  form.addEventListener('submit', event => event.preventDefault());
  const estado = form.querySelector('[role=status]');
  const botones = [...form.querySelectorAll('button')];
  for (const boton of botones) {
    boton.addEventListener('click', async () => {
      if (!vigente()) return;
      const completo = boton.hasAttribute('data-completo');
      const descargar = completo || boton.hasAttribute('data-descargar');
      const elegidos = completo ? grupos : grupos.filter(item => item.checkbox.checked);
      try {
        if (completo && filas.some(item => item.ambiguo)) throw new Error('Resuelve primero las actividades duplicadas de este día.');
        if (!elegidos.length) throw new Error('Selecciona al menos un grupo.');
        if (descargar && !await revisarDescargaVouchers(elegidos.map(item => item.fila))) return;
        if (!vigente()) return;
        const datos = elegidos.map(({fila}) => ({
          grupoId: fila.grupoId, reenviar: fila.correo?.estado === 'ENVIADA'
        }));
        const destinatario = form.elements.destinatario.value.trim();
        if (!descargar && (!destinatario || !form.elements.destinatario.reportValidity())) {
          throw new Error('Ingresa el correo del proveedor.');
        }
        const reenvios = datos.filter(item => item.reenviar).length;
        if (!descargar && !confirm(("¿Enviar " + String((datos.length)) + " PDF a " + String((destinatario)) + " en un solo correo?") +
          (reenvios ? (" Incluye " + String((reenvios)) + " reenvío(s).") : ''))) return;

        botones.forEach(control => { control.disabled = true; });
        estado.textContent = completo ? 'Preparando PDF…' : descargar ? 'Preparando ZIP…' : 'Enviando vouchers…';
        const resultado = await api(completo ? 'generalVoucherPdfActividad' : descargar ? 'generalVoucherZip' : 'generalVoucherLote', {
          ...filtros, actividad: filas[0].actividad, grupos: datos, destinatario,
          asunto: form.elements.asunto.value.trim(), mensaje: form.elements.mensaje.value.trim()
        });
        if (!vigente()) return;
        if (descargar) {
          descargarArchivoVoucher(completo ? resultado.pdf : resultado.zip, resultado.nombre, completo ? 'application/pdf' : 'application/zip');
          estado.textContent = completo ? 'PDF descargado.' : 'ZIP descargado.';
        } else {
          for (const item of elegidos) {
            item.tarjeta.actualizarEnvio('SENDGRID', destinatario);
            item.checkbox.checked = false;
          }
          actualizarActividad();
          estado.textContent = resultado.mensaje;
        }
      } catch (error) {
        if (vigente()) estado.textContent = error.message;
      } finally {
        botones.forEach(control => { control.disabled = false; });
      }
    });
  }
  return seccion;
}

function revisarDescargaVouchers(filas) {
  const cantidad = valor => valor != null && valor !== '' && Number.isSafeInteger(Number(valor)) &&
    Number(valor) >= 0 ? Number(valor) : null;
  const pendientes = filas.filter(fila => {
    const real = cantidad(fila.pax);
    if (real == null) return false;
    const estudiantes = cantidad(fila.asistencia?.estudiantes);
    const adultos = cantidad(fila.asistencia?.adultos);
    if (estudiantes != null || adultos != null) return estudiantes == null || adultos == null || estudiantes + adultos !== real;
    const planE = cantidad(fila.plan?.estudiantes);
    const planA = cantidad(fila.plan?.adultos);
    return planE == null || planA == null || planE + planA !== real;
  });
  if (!pendientes.length) return Promise.resolve(true);

  const dialogo = document.createElement('dialog');
  const titulo = document.createElement('h3');
  titulo.id = 'voucher-revision-' + crypto.randomUUID();
  titulo.textContent = 'Revisa el desglose de asistencia';
  dialogo.className = 'cg-voucher-revision';
  dialogo.setAttribute('aria-labelledby', titulo.id);
  const texto = document.createElement('p');
  texto.textContent = 'El total real se conserva. Revisa cuántos asistentes eran estudiantes y cuántos eran adultos o profesores.';
  const lista = document.createElement('ul');
  for (const fila of pendientes) {
    const item = document.createElement('li');
    item.textContent = fila.grupo + ' · ' + fila.actividad + ' · Planificados: ' +
      (fila.plan?.total ?? '—') + ' · Asistencia real: ' + fila.pax;
    lista.append(item);
  }
  const acciones = document.createElement('form');
  acciones.method = 'dialog';
  for (const [valor, nombre] of [['revisar', 'Revisar desglose'], ['descargar', 'Descargar de todos modos']]) {
    const boton = document.createElement('button');
    boton.value = valor;
    boton.textContent = nombre;
    acciones.append(boton);
  }
  dialogo.append(titulo, texto, lista, acciones);
  document.body.append(dialogo);
  return new Promise(resolve => {
    dialogo.addEventListener('close', () => {
      const descargar = dialogo.returnValue === 'descargar';
      dialogo.remove();
      if (!descargar) {
        const primera = pendientes[0];
        const buscarTarjeta = () => [...document.querySelectorAll('[data-voucher-grupo]')].find(nodo =>
          nodo.dataset.voucherGrupo === primera.grupoId && nodo.dataset.voucherActividad === primera.actividad);
        let tarjeta = buscarTarjeta();
        if (!tarjeta && document.querySelector('.cg-voucher-actividad')) {
          document.querySelector('.cg-voucher-actividad').parentElement
            .dispatchEvent(new Event('mostrar-todos-vouchers'));
          tarjeta = buscarTarjeta();
        }
        if (tarjeta) {
          const actividad = tarjeta.closest('.cg-voucher-actividad');
          if (actividad) actividad.open = true;
          const editor = tarjeta.querySelector('details:has(form)');
          if (editor) editor.open = true;
          tarjeta.querySelector('[name=estudiantes]')?.focus();
        }
      }
      resolve(descargar);
    }, { once: true });
    dialogo.showModal();
  });
}

function descargarArchivoVoucher(base64, nombre, tipo) {
  const bytes = Uint8Array.from(atob(base64), c => c.charCodeAt(0));
  const url = URL.createObjectURL(new Blob([bytes], { type: tipo }));
  const enlace = document.createElement('a');
  enlace.href = url;
  enlace.download = nombre;
  document.body.append(enlace);
  enlace.click();
  enlace.remove();
  setTimeout(() => URL.revokeObjectURL(url), 30000);
}

function etiquetaEnvioVoucher(correo) {
  if (!correo) return 'Pendiente';
  if (correo.estado === 'ENVIADA') {
    if (correo.canal === 'MANUAL') return 'Enviado manualmente';
    if (correo.canal === 'SENDGRID') {
      return correo.anticipado ? 'Anticipado · aceptado por SendGrid' : 'Aceptado por SendGrid';
    }
    return 'Envío registrado';
  }
  return ({ ENVIANDO: 'En proceso o por confirmar', POR_CONFIRMAR: 'Por confirmar', ERROR: 'Error de envío' })[correo.estado] || 'Pendiente';
}

function tarjetaVoucherGeneral(fila, filtros, vigente, notificar, filasDia) {
  const tarjeta = document.createElement('article');
  tarjeta.dataset.voucherGrupo = fila.grupoId;
  tarjeta.dataset.voucherActividad = fila.actividad;
  const correo = fila.correo;
  let enviado = correo?.estado === 'ENVIADA';
  const pendienteAsistencia = fila.futuro && fila.pax == null;
  const total = fila.pax ?? (pendienteAsistencia ? null : 'sin registrar');
  const asunto = correo?.asunto || ("RAITRAI - Voucher · " + String((fila.actividad)) + " · " + String((dmy(filtros.fecha))) + " · " + String((fila.grupo)) + "");
  const mensaje = correo?.mensaje || [
    'Hola,', '',
    ("Adjuntamos el voucher de " + String((fila.actividad)) + " del grupo " + String((fila.grupo)) + "."),
    pendienteAsistencia ? 'La asistencia está pendiente de confirmar.' : '',
    '', 'Saludos,', 'Coordinación General · Rai Trai'
  ].join('\n');
  const fechaEnvio = correo?.fecha ? new Date(correo.fecha).toLocaleString('es-CL', { timeZone: 'America/Santiago' }) : '';
  tarjeta.innerHTML = ("\n    <h3>" + String((esc(fila.grupo))) + "</h3>\n    <p>" + String((esc(['Vendedor: ' + (fila.vendedor || 'Sin informar'), fila.hora, fila.proveedor].filter(Boolean).join(' · ')))) + "</p>\n    <p data-envio><strong>" + String((esc(etiquetaEnvioVoucher(correo)))) + "</strong>\n      " + String((esc([correo?.destinatario, fechaEnvio].filter(Boolean).join(' · ')))) + "</p>\n    <details>\n      <summary>Historial de envíos</summary>\n      <div data-historial></div>\n    </details>\n    " + String((fila.ambiguo ? '<p>Hay dos actividades con el mismo nombre en este grupo y fecha. Revisa el itinerario para identificar el servicio.</p>' : ("\n    <details>\n      <summary>Preparar voucher</summary>\n      <form class=\"cg-voucher-form\" style=\"display:grid;gap:.5rem;margin-top:.75rem\">\n        <label>Destinatario <input name=\"destinatario\" type=\"email\" maxlength=\"254\" value=\"" + String((esc(fila.destinatario))) + "\"></label>\n        <label>Asunto <input name=\"asunto\" maxlength=\"250\" value=\"" + String((esc(asunto.slice(0, 250)))) + "\"></label>\n        <label>Mensaje <textarea name=\"mensaje\" rows=\"4\" maxlength=\"10000\">" + String((esc(mensaje))) + "</textarea></label>\n        <fieldset>\n          <legend>" + String((pendienteAsistencia ? 'PAX planificados · Asistencia pendiente' : 'Asistencia real')) + " · <span data-total>" + String((esc(fila.pax ?? fila.plan?.total ?? '—'))) + "</span> PAX</legend>\n          <label>Estudiantes <input name=\"estudiantes\" type=\"number\" min=\"0\" step=\"1\" value=\"" + String((esc(fila.asistencia?.estudiantes ?? fila.borrador?.estudiantes ?? fila.plan?.estudiantes ?? ''))) + "\"></label>\n          <label>Adultos / profesores <input name=\"adultos\" type=\"number\" min=\"0\" step=\"1\" value=\"" + String((esc(fila.asistencia?.adultos ?? fila.borrador?.adultos ?? fila.plan?.adultos ?? ''))) + "\"></label>\n        </fieldset>\n        <label>Observaciones del PDF <textarea name=\"observaciones\" rows=\"3\" maxlength=\"600\">" + String((esc(fila.borrador?.observaciones ?? correo?.observaciones ?? ''))) + "</textarea></label>\n        <button type=\"button\" data-accion=\"generalVoucherAsistencia\">Guardar cambios</button>\n        <button type=\"button\" data-accion=\"generalVoucherZipGrupo\">Descargar todos los vouchers del grupo</button>\n        <button type=\"button\" data-accion=\"generalVoucherPdf\">Descargar PDF</button>\n        <button type=\"button\" data-accion=\"generalVoucherEnviar\">" + String((enviado ? 'Reenviar por SendGrid' : 'Enviar por SendGrid')) + "</button>\n        " + String((enviado ? '' : '<button type="button" data-accion="generalVoucherMarcar">Marcar como enviado manualmente</button>')) + "\n        <label>Correo de prueba <input name=\"prueba\" type=\"email\" maxlength=\"254\"></label>\n        <button type=\"button\" data-accion=\"generalVoucherPrueba\">TestMail</button>\n        <p role=\"status\"></p>\n      </form>\n    </details>"))) + "");

  const datos = { ...filtros, grupoId: fila.grupoId, actividad: fila.actividad };
  const historial = tarjeta.querySelector('[data-historial]');
  historial.parentElement.addEventListener('toggle', async () => {
    if (!historial.parentElement.open || historial.dataset.cargado) return;
    historial.textContent = 'Cargando historial…';
    try {
      const resultado = await api('generalVoucherHistorial', datos);
      if (!vigente()) return;
      historial.dataset.cargado = 'true';
      if (!resultado.historial.length) {
        historial.textContent = 'Aún no hay envíos registrados.';
        return;
      }
      const ul = document.createElement('ul');
      for (const envio of resultado.historial) {
        const li = document.createElement('li');
        li.textContent = [
          etiquetaEnvioVoucher(envio), envio.destinatario,
          envio.fecha && new Date(envio.fecha).toLocaleString('es-CL', { timeZone: 'America/Santiago' }),
          envio.usuarioEmail || envio.usuarioUid
        ].filter(Boolean).join(' · ');
        ul.append(li);
      }
      historial.replaceChildren(ul);
    } catch (error) {
      if (vigente()) historial.textContent = error.message;
    }
  });

  const form = tarjeta.querySelector('form');
  if (!form) return tarjeta;
  form.addEventListener('submit', event => event.preventDefault());
  const totalVista = form.querySelector('[data-total]');
  for (const nombre of ['estudiantes', 'adultos']) form.elements[nombre].addEventListener('input', () => {
    const totalIngresado = form.elements.estudiantes.valueAsNumber + form.elements.adultos.valueAsNumber;
    totalVista.textContent = Number.isFinite(totalIngresado) ? totalIngresado : '—';
  });
  const botones = [...form.querySelectorAll('button[data-accion]')];
  const estado = form.querySelector('[role=status]');
  for (const boton of botones) {
    boton.addEventListener('click', async () => {
      const accion = boton.dataset.accion;
      const manual = accion === 'generalVoucherMarcar';
      const guardar = accion === 'generalVoucherAsistencia';
      const zipGrupo = accion === 'generalVoucherZipGrupo';
      const descargar = accion === 'generalVoucherPdf' || zipGrupo;
      const prueba = accion === 'generalVoucherPrueba';
      const correoInput = form.elements[prueba ? 'prueba' : 'destinatario'];
      const destinatario = correoInput.value.trim();
      if (!guardar && !descargar && ((!manual && !destinatario) || !correoInput.checkValidity())) {
        estado.textContent = 'Ingresa un correo de destino válido.';
        correoInput.focus();
        return;
      }
      const estudiantes = form.elements.estudiantes?.valueAsNumber;
      const adultos = form.elements.adultos?.valueAsNumber;
      if (guardar && (!Number.isSafeInteger(estudiantes) || estudiantes < 0 ||
          !Number.isSafeInteger(adultos) || adultos < 0)) {
        estado.textContent = 'Ingresa estudiantes y adultos.';
        return;
      }
      if (manual && !confirm('¿Registrar que el voucher se envió fuera del portal?')) return;
      if (!guardar && !manual && !descargar && !prueba &&
          !confirm(("¿" + String((enviado ? 'Reenviar' : 'Enviar')) + " el voucher a " + String((destinatario)) + "?"))) return;
      if (descargar && !await revisarDescargaVouchers(zipGrupo
        ? filasDia.filter(item => item.grupoId === fila.grupoId) : [fila])) return;
      if (!vigente()) return;
      botones.forEach(b => { b.disabled = true; });
      estado.textContent = guardar ? 'Guardando…' : 'Procesando…';
      try {
        const respuesta = await api(accion, {
          ...datos,
          ...(zipGrupo ? { grupos: filasDia.filter(item => item.grupoId === fila.grupoId)
            .map(item => ({ grupoId: item.grupoId, actividad: item.actividad })) } : {}),
          destinatario, asunto: form.elements.asunto.value.trim(),
          mensaje: form.elements.mensaje.value.trim(),
          observaciones: form.elements.observaciones.value.trim(),
          estudiantes, adultos, reenviar: enviado && !prueba && !descargar && !manual
        });
        if (!vigente()) return;
        if (descargar) {
          descargarArchivoVoucher(zipGrupo ? respuesta.zip : respuesta.pdf, respuesta.nombre,
            zipGrupo ? 'application/zip' : 'application/pdf');
          estado.textContent = zipGrupo ? 'ZIP descargado.' : 'PDF descargado.';
        } else if (guardar) {
          Object.assign(fila, { pax: respuesta.pax, borrador: respuesta });
          if (respuesta.pax != null) fila.asistencia = { estudiantes: respuesta.estudiantes, adultos: respuesta.adultos };
          estado.textContent = respuesta.mensaje;
        } else if (prueba) {
          estado.textContent = respuesta.mensaje;
        } else {
          enviado = true;
          tarjeta.actualizarEnvio(manual ? 'MANUAL' : 'SENDGRID', destinatario);
          notificar();
          estado.textContent = respuesta.mensaje;
        }
      } catch (error) {
        if (vigente()) estado.textContent = error.message;
      } finally {
        botones.forEach(b => { b.disabled = false; });
      }
    });
  }
  tarjeta.actualizarEnvio = (canal, destinatario) => {
    enviado = true;
    fila.correo = { ...fila.correo, estado: 'ENVIADA', canal, destinatario, anticipado: fila.futuro && fila.pax == null };
    tarjeta.querySelector('[data-envio]').textContent = [etiquetaEnvioVoucher(fila.correo), destinatario].filter(Boolean).join(' · ');
    delete historial.dataset.cargado;
    historial.parentElement.open = false;
    form.querySelector('[data-accion=generalVoucherMarcar]')?.remove();
    form.querySelector('[data-accion=generalVoucherEnviar]').textContent = 'Reenviar por SendGrid';
  };
  return tarjeta;
}

async function loadItinerary() {
  const request = nuevaVista();
  const result = $('resultado');
  result.replaceChildren();
  const group = $('grupo').value;
  if (!group) return;
  result.textContent = 'Cargando itinerario…';
  try {
    const { dias, grupo } = await api('generalItinerario', { destino: destination().id, grupoId: group });
    if (request !== generation) return;
    result.textContent = dias.length ? '' : 'Este grupo aún no tiene itinerario cargado.';
    if (grupo) {
      const datos = document.createElement('p');
      datos.textContent = [
        grupo.nombre,
        'Vendedor: ' + (grupo.vendedor || 'Sin informar'),
        grupo.paxGrupo?.estudiantes != null && grupo.paxGrupo.estudiantes + ' estudiantes',
        grupo.paxGrupo?.adultos != null && grupo.paxGrupo.adultos + ' adultos',
        grupo.fechaInicio && 'Inicio ' + dmy(grupo.fechaInicio),
        grupo.pax != null && grupo.pax + ' pax de grupo',
        grupo.coordinadores?.join(' / ')
      ].filter(Boolean).join(' · ');
      result.prepend(datos);
    }
    for (const day of dias) {
      const card = document.createElement('article');
      const title = document.createElement('h3');
      title.textContent = day.fecha.split('-').reverse().join('/');
      const list = document.createElement('ul');
      for (const activity of day.actividades) {
        const item = document.createElement('li');
        item.textContent = [activity.hora, activity.nombre].filter(Boolean).join(' · ');
        list.append(item);
      }
      const hotel = document.createElement('p');
      hotel.textContent = 'Hotel: ' + hotelesGrupoEnFecha(grupo || {},day.fecha);
      card.append(title, hotel, list);
      result.append(card);
    }
  } catch (error) {
    if (request === generation) result.textContent = error.message;
  }
}

$('destino').addEventListener('change', () => {
  remember($('destino').value);
  renderMenu();
});
$('grupo').addEventListener('change', () => {
  if (section === 'renuncia' || section === 'comidas') {
    const request = nuevaVista();
    const mostrar = section === 'renuncia' ? mostrarRenuncia : mostrarComidas;
    void mostrar({ api, destino: destination().id, grupoId: $('grupo').value,
      panel: $('resultado'), vigente: () => request === generation });
  } else if (section === 'nfc') void abrirGrabadorNfc();
  else if (section === 'itinerario') void loadItinerary();
  else if (section === 'nomina' || section === 'fichas') void cargarPasajeros();
});

async function abrirLectorCoordinacion() {
  const usuario = account;
  const vista = vistaCoordinadorId;
  if (!puedeLeerPulserasCoordinacion()) return;
  const pagina = new URL('https://comunicaciones-raitrai.vercel.app/');
  const canal = crypto.randomUUID();
  pagina.searchParams.set('coordinacion', canal);
  const lector = window.open(pagina.href, '_blank');
  if (!lector) {
    $('estado').textContent = 'Permite las ventanas emergentes para abrir el lector NFC.';
    return;
  }
  let listo = false;
  let acceso;
  function enviarAcceso() {
    if (!listo || !acceso || lector.closed) return;
    if (usuario !== account || vista !== vistaCoordinadorId){
      lector.close();
      limpiar();
      return;
    }
    lector.postMessage({ tipo: 'raitrai-lector-acceso', canal, token: acceso }, pagina.origin);
    limpiar();
  }
  function recibir(evento) {
    if (evento.origin !== pagina.origin || evento.source !== lector ||
        evento.data?.tipo !== 'raitrai-lector-listo' || evento.data.canal !== canal) return;
    listo = true;
    enviarAcceso();
  }
  function limpiar() {
    window.removeEventListener('message', recibir);
    clearTimeout(temporizador);
  }
  const temporizador = setTimeout(limpiar, 20000);
  window.addEventListener('message', recibir);
  try {
    const resultado = await apiPasajeros('iniciarLectorCoordinacion', {});
    if (usuario !== account || vista !== vistaCoordinadorId) {
      lector.close();
      limpiar();
      return;
    }
    acceso = resultado.sessionToken;
    enviarAcceso();
  } catch (error) {
    limpiar();
    lector.close();
    $('estado').textContent = error.message;
  }
}

const botonPerfil = document.createElement('button');
botonPerfil.type = 'button';
botonPerfil.textContent = 'Mi perfil';
botonPerfil.hidden = true;
const panelPerfil = document.createElement('dialog');
panelPerfil.className = 'cg-perfil-dialogo';
const estilosPerfil = document.createElement('style');
estilosPerfil.textContent = ("\n  .cg-ingreso { display:grid; gap:.85rem; margin:.75rem 0; }\n  .cg-ingreso[hidden] { display:none; }\n  .cg-ingreso input { box-sizing:border-box; display:block; width:100%; min-height:46px;\n    padding:.65rem; border:1px solid #d5c9df; border-radius:.65rem; font:inherit; }\n  .cg-perfil-dialogo { box-sizing:border-box; width:min(calc(100% - 1.5rem),42rem); max-height:90dvh;\n    overflow:auto; border:1px solid #d9cde3; border-radius:1rem; background:#f9f6fb; color:#271a32; padding:1rem; }\n  .cg-perfil-dialogo::backdrop { background:rgba(36,24,46,.48); }\n  .cg-perfil-dialogo h3 { margin:1rem 0 .7rem; }\n  .cg-perfil-dialogo form { display:grid; gap:.9rem; margin:0 0 1rem; padding:1rem;\n    background:#fff; border:1px solid #e3d9ea; border-radius:.8rem; }\n  .cg-perfil-dialogo fieldset { min-width:0; display:grid; gap:.65rem; margin:0; padding:0; border:0; }\n  .cg-perfil-dialogo legend { color:#542c6f; font-weight:700; margin-bottom:.5rem; }\n  .cg-perfil-dialogo .rtPerfilCampo { display:grid; gap:.35rem; min-width:0; margin:0; }\n  .cg-perfil-dialogo input, .cg-perfil-dialogo textarea {\n    box-sizing:border-box; width:100%; min-width:0; min-height:44px; padding:.6rem;\n    border:1px solid #d5c9df; border-radius:.45rem; background:#fff; font:inherit; color:inherit; }\n  .cg-perfil-dialogo input[readonly] { background:#f2edf5; }\n  .cg-perfil-dialogo textarea { min-height:5rem; }\n  .cg-perfil-dialogo button[type=submit] { background:#4a235f; border-color:#4a235f; color:#fff; }\n  .cg-perfil-dialogo [role=status]:empty { display:none; }\n");
document.head.append(estilosPerfil);
const cerrarPerfil = document.createElement('button');
cerrarPerfil.type = 'button';
cerrarPerfil.textContent = 'Cerrar perfil';
cerrarPerfil.addEventListener('click', () => panelPerfil.close());
const contenidoPerfil = document.createElement('section');
panelPerfil.append(cerrarPerfil, contenidoPerfil);
document.body.append(panelPerfil);
document.querySelector('main header').append(botonPerfil);
panelPerfil.addEventListener('close', () => contenidoPerfil.replaceChildren());
botonPerfil.addEventListener('click', () => {
  panelPerfil.showModal();
  void renderPerfilPortal(contenidoPerfil);
});
const ingreso = document.createElement('form');
ingreso.className = 'cg-ingreso';
ingreso.hidden = true;
const correoIngreso = document.createElement('input');
correoIngreso.type = 'email';
correoIngreso.autocomplete = 'username';
correoIngreso.required = true;
const claveIngreso = document.createElement('input');
claveIngreso.type = 'password';
claveIngreso.autocomplete = 'current-password';
claveIngreso.required = true;
const entrar = document.createElement('button');
entrar.textContent = 'Iniciar sesión';
const salir = document.createElement('button');
salir.type = 'button';
salir.textContent = 'Cerrar sesión';
salir.hidden = true;
for (const [nombre, campo] of [['Correo electrónico', correoIngreso], ['Contraseña', claveIngreso]]) {
  const label = document.createElement('label');
  label.textContent = nombre;
  label.append(campo);
  ingreso.append(label);
}
ingreso.append(entrar);
$('estado').after(ingreso);
($('sesion-acciones') || document.querySelector('main')).append(salir);
ingreso.addEventListener('submit', async event => {
  event.preventDefault();
  entrar.disabled = true;
  try {
    await signInWithEmailAndPassword(auth, correoIngreso.value.trim(), claveIngreso.value);
    ingreso.reset();
  } catch {
    $('estado').textContent = 'No se pudo iniciar sesión. Revisa el correo y la contraseña.';
  } finally {
    entrar.disabled = false;
  }
});
salir.addEventListener('click', async () => {
  try { await signOut(auth); }
  catch { $('estado').textContent = 'No se pudo cerrar la sesión. Intenta nuevamente.'; }
});

const encabezadoStaff = document.createElement('div');
encabezadoStaff.hidden = true;
const etiquetaStaff = document.createElement('label');
etiquetaStaff.textContent = 'Ver portal de';
const selectorStaff = document.createElement('select');
selectorStaff.id = 'cg-vista-staff';
etiquetaStaff.htmlFor = selectorStaff.id;
const estadoStaff = document.createElement('p');
estadoStaff.setAttribute('role', 'status');
encabezadoStaff.append(etiquetaStaff, selectorStaff, estadoStaff);
document.querySelector('main header').insertBefore(encabezadoStaff, botonPerfil);

const valorEdicionStaff = campo => campo.type === 'file'
  ? [...campo.files].map(archivo => archivo.name + ':' + archivo.size).join('|')
  : ['checkbox','radio'].includes(campo.type) ? String(campo.checked) : campo.value;

$('resultado').addEventListener('focusin', event => {
  const campo = event.target;
  if (!vistaCoordinadorId || !campo.matches?.('input,textarea,select')) return;
  const form = campo.closest('form');
  if (form && !form.matches('.cg-filtros-actividad') && !edicionesStaff.has(campo)) {
    edicionesStaff.set(campo, valorEdicionStaff(campo));
  }
});
function hayEdicionesStaff() {
  return [...edicionesStaff].some(([campo, valor]) => campo.isConnected && valorEdicionStaff(campo) !== valor);
}

selectorStaff.addEventListener('change', async () => {
  const seleccion = selectorStaff.value;
  if (cambiosVistaEnCurso) {
    selectorStaff.value = vistaCoordinadorId;
    estadoStaff.textContent = 'Espera a que termine el cambio en curso.';
    return;
  }
  if (hayEdicionesStaff() && !confirm('Hay cambios sin guardar. ¿Cambiar de persona y descartar esos cambios?')) {
    selectorStaff.value = vistaCoordinadorId;
    return;
  }
  estadoStaff.textContent = '';
  edicionesStaff.clear();
  vistaCoordinadorId = seleccion;
  await cargarVistaGeneral();
});

async function cargarVistaGeneral() {
  const request = nuevaVista();
  $('portal').hidden = true;
  $('resultado').replaceChildren();
  $('perfil').textContent = '';
  if (panelPerfil.open) panelPerfil.close();
  botonPerfil.textContent = vistaCoordinadorId ? 'Ver ficha' : 'Mi perfil';
  botonPerfil.hidden = true;

  if (!encabezadoStaff.hidden && !vistaCoordinadorId && !puedeVerOperacionPropia) {
    $('estado').textContent = selectorStaff.options.length > 1
      ? 'Selecciona al coordinador general, asistente o monitor que quieres ver.'
      : 'No hay perfiles operativos activos para seleccionar.';
    return;
  }

  $('estado').textContent = 'Consultando asignaciones…';
  try {
    const permisos = await api('generalAcceso');
    if (request !== generation) return;
    access = permisos;
    const { destinos } = access;
    $('perfil').textContent = vistaCoordinadorId
      ? 'Viendo el portal de ' + access.nombreVista + ' · ' + access.perfil
      : access.perfil;
    botonPerfil.hidden = false;
    $('estado').textContent = destinos.length ? '' : 'No tienes asignaciones habilitadas.';
    if (!destinos.length) return;
    const saved = remember();
    $('destino').replaceChildren();
    if (destinos.length > 1) $('destino').append(new Option('Selecciona un destino', ''));
    for (const item of destinos) $('destino').append(new Option(item.nombre, item.id));
    $('destino').value = destinos.some(item => item.id === saved)
      ? saved : destinos.length === 1 ? destinos[0].id : '';
    $('portal').hidden = false;
    renderMenu();
  } catch (error) {
    if (request === generation) $('estado').textContent = !vistaCoordinadorId && !encabezadoStaff.hidden
      ? 'Selecciona al coordinador, asistente o monitor que quieres ver.' : error.message;
  }
}

// Enlace exportado a Excel: requiere sesión activa y usa la autorización existente de Caja.
let limpiarVisorAuditoria = () => {};
async function verComprobanteAuditoria(usuario,request){
  const parametros = new URLSearchParams(location.search);
  const movimientoId = parametros.get('comprobanteCaja');
  if (!movimientoId) return false;
  const responsable = parametros.get('responsableCaja') || '';
  const destino = parametros.get('destinoCaja') || '';
  const clase = parametros.get('claseCaja') === 'bancario' ? 'bancario' : 'proveedor';
  const valido = x => typeof x === 'string' && x.length > 0 && x.length <= 150 && !x.includes('/') && x !== '.' && x !== '..';
  const portal = $('portal'),visor=document.createElement('section');
  visor.style.cssText='max-width:900px;margin:1rem auto;padding:1rem;border:1px solid #ddd8e8;border-radius:12px;background:#fff;color:#25264a;overflow:auto';
  const encabezado=document.createElement('h2');encabezado.textContent='Comprobante de Caja';
  const estado=document.createElement('p');estado.setAttribute('role','status');estado.textContent='Consultando permisos y comprobante…';
  const volver=document.createElement('a');const url=new URL(location.href);for(const k of ['comprobanteCaja','responsableCaja','destinoCaja','claseCaja'])url.searchParams.delete(k);volver.href=url.href;volver.textContent='Volver a Coordinación General';
  visor.append(encabezado,volver,estado);portal.before(visor);let objeto='';
  limpiarVisorAuditoria=()=>{if(objeto)URL.revokeObjectURL(objeto);visor.remove();};
  $('estado').textContent='';
  if(!valido(movimientoId)||!valido(responsable)||destino.length>150){estado.textContent='El enlace del comprobante no es válido.';return true;}
  try{
    const token=await usuario.getIdToken();
    async function consultar(vista){
      const response=await fetch(API,{method:'POST',headers:{'Content-Type':'application/json',Authorization:'Bearer '+token},body:JSON.stringify({action:'generalCajaComprobante',data:{movimientoId,destino,clase},requestId:crypto.randomUUID(),...(vista?{vistaCoordinadorId:vista}:{})})});
      const result=await response.json().catch(()=>({}));return {response,result};
    }
    // Primero intenta con la identidad propia. Si corresponde a otra persona, el backend vuelve a validar "Ver como".
    let {response,result}=await consultar('');
    if(!response.ok && [403,404].includes(response.status) && responsable){({response,result}=await consultar(responsable));}
    if(request!==generation||usuario!==account)return true;
    if(!response.ok||!result.ok||!result.base64)throw new Error(result.error||'No tienes acceso al comprobante o ya no está disponible.');
    if(!['application/pdf','image/jpeg','image/png'].includes(result.mime))throw new Error('Formato de comprobante no admitido.');
    const bytes=Uint8Array.from(atob(result.base64),c=>c.charCodeAt(0));objeto=URL.createObjectURL(new Blob([bytes],{type:result.mime}));
    estado.textContent=result.nombre||'Comprobante disponible';
    const descarga=document.createElement('a');descarga.href=objeto;descarga.download=result.nombre||'comprobante';descarga.textContent='Descargar comprobante';descarga.style.cssText='display:block;margin:.8rem 0;font-weight:600';visor.append(descarga);
    const abrir=document.createElement('a');abrir.href=objeto;abrir.target='_blank';abrir.rel='noopener';abrir.textContent='Abrir en nueva pestaña';visor.append(abrir);
    if(result.mime.startsWith('image/')){const img=document.createElement('img');img.alt=result.nombre||'Comprobante';img.src=objeto;img.style.cssText='display:block;max-width:100%;height:auto;margin:1rem auto';visor.append(img);}
    else{const iframe=document.createElement('iframe');iframe.title='Comprobante PDF';iframe.src=objeto;iframe.style.cssText='width:100%;height:70vh;border:1px solid #ddd;margin:1rem 0';visor.append(iframe);}
  }catch(e){if(request===generation&&usuario===account)estado.textContent=e.message||'No se pudo abrir el comprobante.';}
  return true;
}


onAuthStateChanged(auth, async user => {
  limpiarVisorAuditoria();
  const request = nuevaVista();
  $('portal').hidden = true;
  $('resultado').replaceChildren();
  $('perfil').textContent = '';
  if (panelPerfil.open) panelPerfil.close();
  account = user;
  vistaCoordinadorId = '';
  puedeVerOperacionPropia = false;
  edicionesStaff.clear();
  encabezadoStaff.hidden = true;
  selectorStaff.replaceChildren();
  botonPerfil.hidden = true;
  ingreso.hidden = !!user;
  salir.hidden = !user;
  if (!user) {
    $('estado').textContent = 'Inicia sesión para entrar a Coordinación General.';
    return;
  }
  if (await verComprobanteAuditoria(user,request)) return;
  $('estado').textContent = 'Consultando asignaciones…';
  try {
    const permisos = await api('generalStaffPerfiles');
    if (request !== generation) return;
    if (permisos.verificarCorreoStaff) {
      $('estado').textContent = 'Verifica el correo de tu cuenta de staff en Firebase Auth y vuelve a iniciar sesión.';
      return;
    }
    if (permisos.staff) {
      puedeVerOperacionPropia = permisos.puedeVerOperacionPropia === true;
      selectorStaff.append(new Option(puedeVerOperacionPropia ? 'Mi operación' : 'Selecciona una persona', ''));
      for (const perfil of permisos.perfiles) {
        const opcion = new Option(perfil.nombre + ' · ' + perfil.rol, perfil.id);
        opcion.dataset.rol = perfil.rol || '';
        selectorStaff.append(opcion);
      }
      estadoStaff.textContent = permisos.perfiles.length ? '' : 'No hay perfiles operativos activos.';
      encabezadoStaff.hidden = false;
    }
  } catch (error) {
    if (request !== generation) return;
    $('estado').textContent = 'No se pudo consultar el acceso a Coordinación General. ' + error.message;
    return;
  }
  await cargarVistaGeneral();
});

async function abrirGrabadorNfc() {
  const request = nuevaVista();
  const resultado = $('resultado');
  resultado.replaceChildren();
  const grupoId = $('grupo').value;
  if (!grupoId) return;
  const destino = destination().id;
  const usuario = account;
  resultado.textContent = 'Buscando lotes…';

  try {
    const { grupoVentasId } = await apiPasajeros('grupoNfcCoordinacionGeneral', { destino, grupoId });
    if (request !== generation) return;
    const lotes = collection(db, 'ventas_pulseras_nfc_lotes');
    const snapshot = await getDocs(query(lotes, where('groupDocId', '==', grupoVentasId)));
    if (request !== generation) return;

    const disponibles = snapshot.docs.filter(lote => lote.get('activo') !== false);
    if (!disponibles.length) {
      resultado.textContent = 'Este grupo todavía no tiene un lote activo.';
      return;
    }

    const selector = document.createElement('select');
    selector.id = 'nfc-lote';
    selector.append(new Option('Selecciona un lote', ''));
    for (const lote of disponibles) {
      const nombre = lote.get('modalidad') || 'Lote';
      selector.append(new Option(nombre + ' · ' + lote.id, lote.id));
    }

    const zona = document.createElement('div');
    zona.style.marginTop = '1rem';
    resultado.replaceChildren(etiquetaNfc('Lote', selector.id), selector, zona);
    selector.addEventListener('change', () => {
      detenerPulseras();
      detenerPulseras = () => {};
      zona.replaceChildren();
      if (selector.value) montarPulseras(doc(lotes, selector.value), zona, usuario, selector);
    });
    if (disponibles.length === 1) {
      selector.value = disponibles[0].id;
      selector.dispatchEvent(new Event('change'));
    }
  } catch (error) {
    if (request === generation) resultado.textContent = error.message;
  }
}

function etiquetaNfc(texto, id) {
  const label = document.createElement('label');
  label.htmlFor = id;
  label.textContent = texto;
  return label;
}

function montarPulseras(lote, zona, usuario, selectorLote) {
  const modo = document.createElement('select');
  modo.id = 'nfc-modo';
  modo.append(new Option('Grabar nueva', 'nueva'), new Option('Regrabar existente', 'regrabar'));

  const buscar = document.createElement('input');
  buscar.id = 'nfc-buscar';
  buscar.type = 'search';
  buscar.placeholder = 'Nombre o número';
  buscar.style.cssText = 'width:100%;min-height:48px;font:inherit;padding:.75rem';

  const persona = document.createElement('select');
  persona.id = 'nfc-persona';

  const progreso = document.createElement('p');
  progreso.setAttribute('role', 'status');
  progreso.textContent = 'Cargando pulseras…';
  const estado = document.createElement('p');
  estado.setAttribute('role', 'status');

  const grabar = document.createElement('button');
  grabar.type = 'button';
  grabar.textContent = 'Grabar pulsera';
  grabar.disabled = true;

  zona.append(
    etiquetaNfc('Acción', modo.id), modo,
    etiquetaNfc('Buscar pasajero o pulsera', buscar.id), buscar,
    etiquetaNfc('Pulsera', persona.id), persona, progreso, grabar, estado
  );

  let pulseras = [];
  let ocupado = false;
  let errorLectura = '';
  const normalizar = valor => String(valor ?? '').normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '').toLowerCase().trim();

  function pintar() {
    const previo = persona.value;
    const filtro = normalizar(buscar.value);
    const grabadas = pulseras.filter(item => item.grabada === true).length;
    const visibles = pulseras.filter(item => (item.grabada === true) === (modo.value === 'regrabar'))
      .filter(item => normalizar(item.etiqueta).includes(filtro));
    persona.replaceChildren(new Option('Selecciona una pulsera', ''));
    for (const item of visibles) persona.append(new Option(item.etiqueta, item.id));
    if (visibles.some(item => item.id === previo)) persona.value = previo;
    progreso.textContent = errorLectura || ("" + String((grabadas)) + " de " + String((pulseras.length)) + " grabadas · " + String((visibles.length)) + " disponibles");
    grabar.textContent = modo.value === 'regrabar' ? 'Regrabar pulsera' : 'Grabar pulsera';
    grabar.disabled = ocupado || Boolean(errorLectura) || !persona.value;
  }

  modo.addEventListener('change', pintar);
  buscar.addEventListener('input', pintar);
  persona.addEventListener('change', pintar);

  const controlador = new AbortController();
  const detener = onSnapshot(collection(lote, 'pulseras'), snapshot => {
    errorLectura = '';
    pulseras = snapshot.docs.map(documento => {
      const datos = documento.data();
      const nombre = datos.nombre || datos.nombreCompleto || datos.nombrePasajero || datos.codigo;
      return { ...datos, id: documento.id, etiqueta: [datos.numero, nombre].filter(Boolean).join(' · ') };
    }).sort((a, b) => Number(a.numero) - Number(b.numero));
    pintar();
  }, error => {
    errorLectura = 'No se pudo leer el lote. ' + error.message;
    pintar();
  });
  detenerPulseras = () => {
    controlador.abort();
    detener();
  };

  grabar.addEventListener('click', async () => {
    const item = pulseras.find(pulsera => pulsera.id === persona.value);
    if (ocupado || !item?.codigo || account?.uid !== usuario.uid) return;
    if (!window.isSecureContext || !('NDEFReader' in window)) {
      estado.textContent = 'Para grabar, abre este portal en Chrome para Android con NFC activado.';
      return;
    }

    ocupado = true;
    for (const campo of [selectorLote, modo, buscar, persona, grabar]) campo.disabled = true;
    const ref = doc(lote, 'pulseras', item.id);
    const codigo = String(item.codigo);
    const url = 'https://comunicaciones-raitrai.vercel.app/?nfc=' + encodeURIComponent(codigo);
    let escrita = false;
    estado.textContent = 'Acerca la pulsera al teléfono y mantenla quieta.';

    try {
      await new NDEFReader().write({ records: [{ recordType: 'url', data: url }] }, {
        overwrite: true, signal: controlador.signal
      });
      escrita = true;
      await guardarGrabacionNfc(lote, ref, codigo, url, usuario);
      estado.textContent = 'Pulsera grabada correctamente.';
    } catch (error) {
      estado.textContent = escrita
        ? 'La pulsera se escribió, pero el lote no pudo actualizarse. Reintenta con la misma pulsera. ' + error.message
        : 'No se completó la escritura NFC. ' + error.message;
    } finally {
      ocupado = false;
      for (const campo of [selectorLote, modo, buscar, persona]) campo.disabled = false;
      pintar();
    }
  });
}

function guardarGrabacionNfc(lote, ref, codigo, url, usuario) {
  return runTransaction(db, async tx => {
    const [loteSnap, pulseraSnap] = await Promise.all([tx.get(lote), tx.get(ref)]);
    if (!loteSnap.exists() || loteSnap.get('activo') === false ||
        !pulseraSnap.exists() || String(pulseraSnap.get('codigo')) !== codigo) {
      throw new Error('El lote o el código cambió. Actualiza antes de seguir.');
    }

    const ahora = serverTimestamp();
    const correo = usuario.email || '';
    tx.update(ref, {
      estado: 'GRABADA', grabada: true, error: false, mensajeError: '',
      formatoNfc: 'URL', urlNfc: url, codigoNfc: codigo, verificada: true,
      intentos: Number(pulseraSnap.get('intentos') || 0) + 1,
      grabadaAt: ahora, grabadaPor: usuario.displayName || correo,
      grabadaPorCorreo: correo, actualizadoAt: ahora
    });

    if (pulseraSnap.get('grabada') === true) {
      tx.update(lote, { actualizadoAt: ahora });
      return;
    }

    const total = Number(loteSnap.get('total') || 0);
    const grabadas = Math.min(total, Number(loteSnap.get('grabadas') || 0) + 1);
    const pendientes = Math.max(0, total - grabadas);
    tx.update(lote, {
      grabadas, pendientes, estado: pendientes ? 'EN_PROCESO' : 'COMPLETADO',
      iniciadoAt: loteSnap.get('iniciadoAt') || ahora,
      completadoAt: pendientes ? loteSnap.get('completadoAt') || null : ahora,
      actualizadoAt: ahora
    });
  });
}
function selectorActividadGeneral(alCambiar) {
  const etiqueta = document.createElement('div');
  etiqueta.className = 'cg-selector-actividad';
  const etiquetaTexto = document.createElement('label');
  etiquetaTexto.textContent = 'Actividad';
  const input = document.createElement('input');
  const lista = document.createElement('ul');
  const campo = document.createElement('input');
  campo.type = 'hidden';
  input.type = 'text';
  input.autocomplete = 'off';
  input.placeholder = 'Todas las actividades';
  input.id = 'actividad-selector-' + crypto.randomUUID();
  etiquetaTexto.htmlFor = input.id;
  lista.id = input.id + '-opciones';
  lista.hidden = true;
  lista.setAttribute('role', 'listbox');
  input.setAttribute('role', 'combobox');
  input.setAttribute('aria-controls', lista.id);
  input.setAttribute('aria-expanded', 'false');
  input.setAttribute('aria-autocomplete', 'list');
  let opciones = [], visibles = [], activa = -1;
  const clave = valor => claveContadorGeneral(valor);

  function cerrar() {
    lista.hidden = true;
    input.setAttribute('aria-expanded', 'false');
    input.removeAttribute('aria-activedescendant');
    input.value = opciones.find(item => item.valor === campo.value)?.nombre || '';
    activa = -1;
  }
  function elegir(item) {
    campo.value = item.valor;
    cerrar();
    alCambiar();
  }
  function marcar(indice) {
    activa = indice;
    for (const [pos, item] of [...lista.children].entries()) item.classList.toggle('cg-opcion-activa', pos === activa);
    const elemento = lista.children[activa];
    if (elemento) {
      input.setAttribute('aria-activedescendant', elemento.id);
      elemento.scrollIntoView?.({ block: 'nearest' });
    } else input.removeAttribute('aria-activedescendant');
  }
  function abrir(filtrar = false) {
    const filtro = filtrar ? clave(input.value) : '';
    visibles = [{ nombre: 'Todas las actividades', valor: '' },
      ...opciones.filter(item => clave(item.nombre).includes(filtro))];
    lista.replaceChildren();
    visibles.forEach((item, indice) => {
      const li = document.createElement('li');
      li.id = lista.id + '-' + indice;
      li.textContent = item.nombre;
      li.setAttribute('role', 'option');
      li.setAttribute('aria-selected', String(item.valor === campo.value));
      li.addEventListener('mousedown', event => event.preventDefault());
      li.addEventListener('click', () => elegir(item));
      lista.append(li);
    });
    if (filtro && visibles.length === 1) {
      const aviso = document.createElement('li');
      aviso.textContent = 'No se encontraron actividades.';
      aviso.setAttribute('role', 'presentation');
      lista.append(aviso);
    }
    lista.hidden = false;
    input.setAttribute('aria-expanded', 'true');
    activa = -1;
    input.removeAttribute('aria-activedescendant');
  }
  input.addEventListener('focus', () => { input.select(); abrir(); });
  input.addEventListener('click', () => { if (lista.hidden) abrir(); });
  input.addEventListener('input', () => abrir(true));
  input.addEventListener('blur', cerrar);
  input.addEventListener('keydown', event => {
    if (event.key === 'Escape') { cerrar(); return; }
    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      if (lista.hidden) abrir();
      marcar(event.key === 'ArrowDown' ? Math.min(activa + 1, visibles.length - 1) :
        activa < 0 ? visibles.length - 1 : Math.max(0, activa - 1));
    } else if (event.key === 'Enter' && !lista.hidden) {
      event.preventDefault();
      if (activa >= 0) elegir(visibles[activa]);
      else if (visibles.length === 2) elegir(visibles[1]);
    }
  });
  etiqueta.append(etiquetaTexto, input, campo, lista);
  return {
    campo, etiqueta,
    limpiar: () => elegir({ valor: '' }),
    opciones(nombres) {
      opciones = [...new Map(nombres.map(item => {
        const nombre = typeof item === 'string' ? item : item.nombre;
        const valor = typeof item === 'string' ? item : item.valor;
        return [clave(valor), { nombre, valor }];
      })).values()].sort((a,b) => a.nombre.localeCompare(b.nombre, 'es'));
      if (!opciones.some(item => item.valor === campo.value)) campo.value = '';
      if (lista.hidden) cerrar();
      else abrir(true);
    }
  };
}

function estiloPanelActividad(form, lista) {
  form.classList.add('cg-filtros-actividad');
  lista.classList.add('cg-lista-actividad');
  if (document.getElementById('cg-estilo-actividad')) return;
  const estilo = document.createElement('style');
  estilo.id = 'cg-estilo-actividad';
  estilo.textContent = ("\n    .cg-filtros-actividad{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,12rem),1fr));gap:.85rem;align-items:end;background:#f7f6fc;border:1px solid #e4dff1;padding:1rem;border-radius:1rem;margin-bottom:1rem}\n    .cg-filtros-actividad label,.cg-filtros-actividad fieldset{min-width:0;margin:0}\n    .cg-filtros-actividad fieldset{border:0;padding:0;grid-column:1/-1}\n    .cg-filtros-actividad nav{grid-column:1/-1}\n    .cg-filtros-actividad input,.cg-filtros-actividad select{width:100%;min-height:44px;padding:.55rem .75rem;border-radius:.65rem;border:1px solid #d9d1e8;background:#fff;font:inherit;color:inherit;box-sizing:border-box}\n    .cg-selector-actividad{position:relative;min-width:0;grid-column:1/-1}\n    .cg-selector-actividad ul{position:absolute;z-index:10;top:100%;left:0;right:0;max-height:min(45vh,18rem);overflow:auto;margin:.2rem 0 0;padding:.25rem;list-style:none;background:white;border:1px solid #d9d1e8;border-radius:.65rem;box-shadow:0 .6rem 1.7rem #35254a25}\n    .cg-selector-actividad li{padding:.55rem .75rem;border-radius:.4rem}\n    .cg-selector-actividad [role=option]{cursor:pointer}\n    .cg-selector-actividad [role=option]:hover,.cg-selector-actividad li.cg-opcion-activa{background:#eee6f8}\n    .cg-selector-actividad [aria-selected=true]{font-weight:700}\n    .cg-voucher-revision{width:min(38rem,calc(100% - 2rem));box-sizing:border-box;border:1px solid #d9d1e8;border-radius:1rem;padding:1.25rem}\n    .cg-voucher-revision::backdrop{background:#21133270}\n    .cg-voucher-revision ul{max-height:40vh;overflow:auto}\n    .cg-voucher-revision form{display:flex;flex-wrap:wrap;gap:.6rem}\n    .cg-voucher-revision button{flex:1}\n    .cg-filtros-actividad>button{background:#4e3269;color:white;border:0;border-radius:.7rem}\n    .cg-lista-actividad article{border:1px solid #e5dfed;border-radius:1rem;padding:1rem;margin-block:.8rem}\n    .cg-lista-actividad article h3,.cg-lista-actividad article h4{margin:.15rem 0 .55rem}\n    .cg-lista-actividad details>summary{cursor:pointer}\n    .cg-metricas-actividad{display:grid;grid-template-columns:repeat(auto-fit,minmax(7rem,1fr));gap:.55rem;margin-block:.8rem}\n    .cg-metricas-actividad>div{padding:.6rem .75rem;background:#f4f0fa;border-radius:.7rem}\n    .cg-metricas-actividad strong{display:block;font-size:1.25rem}\n    #titulo:focus:not(:focus-visible){outline:none}\n    #titulo:focus-visible{outline:2px solid #62477c;outline-offset:3px}\n  ");
  document.head.append(estilo);
}

function controlAgenda(tipo, titulo, valor = '') {
  const etiqueta = document.createElement('label');
  const campo = document.createElement('input');
  campo.type = tipo;
  campo.value = valor;
  campo.style.cssText = 'display:block;width:100%;min-height:44px;font:inherit';
  etiqueta.append(titulo,campo);
  return {etiqueta,campo};
}

function hoyChileAgenda() {
  return new Intl.DateTimeFormat('sv-SE',{timeZone:'America/Santiago'}).format(new Date());
}

function mostrarHoy(vista,destino) {
  const inicio = controlAgenda('date','Fecha',hoyChileAgenda());
  const fin = controlAgenda('date','Hasta (opcional)');
  const actividad = selectorActividadGeneral(() => void consultar(true));
  const lista = document.createElement('div');
  const form = document.createElement('form');
  const navegar = document.createElement('nav');
  const buscar = document.createElement('button');
  buscar.textContent = 'Consultar agenda';
  let solicitud = 0;

  let resultados;
  let rangoGuardado;
  async function consultar(reusar = false) {
    if (!inicio.campo.value || !form.reportValidity()) return;
    const actual = ++solicitud;
    lista.textContent = 'Cargando agenda…';
    try {
      const rango = inicio.campo.value + '|' + fin.campo.value;
      const resultado = reusar && resultados && rangoGuardado === rango ? resultados : await api('generalHoy',{
        destino,fecha:inicio.campo.value,fechaHasta:fin.campo.value,incluirDesgloseProgramado:true
      });
      const {grupos,actividadesSinTramo} = resultado;
      if (vista !== generation || solicitud !== actual) return;
      resultados = resultado;
      rangoGuardado = rango;
      actividad.opciones(grupos.flatMap(grupo => grupo.actividades.map(item => item.nombre)));
      const elegida = claveContadorGeneral(actividad.campo.value);
      const bloques = new Map();
      const claveNombre = v => v.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/\s+/g,' ').trim();
      for (const grupo of grupos) for (const item of grupo.actividades) {
        if (elegida && claveContadorGeneral(item.nombre) !== elegida) continue;
        const dia = item.fecha || inicio.campo.value;
        const hora = item.hora ? item.hora.padStart(5,'0') : 'Sin hora';
        const clave = JSON.stringify([dia,hora,claveNombre(item.nombre)]);
        if (!bloques.has(clave)) bloques.set(clave,{dia,hora,nombre:item.nombre,grupos:new Map()});
        const filas = bloques.get(clave).grupos;
        if (!filas.has(grupo.id)) filas.set(grupo.id,{grupo,item,lugares:new Set()});
        if (item.lugar) filas.get(grupo.id).lugares.add(item.lugar);
      }
      lista.textContent = bloques.size ? '' : 'No hay actividades en esta consulta.';
      let diaAnterior = '';
      const orden = [...bloques.values()].sort((a,b)=>a.dia.localeCompare(b.dia) ||
        a.hora.localeCompare(b.hora) || a.nombre.localeCompare(b.nombre,'es'));
      for (const bloque of orden) {
        if (diaAnterior !== bloque.dia) {
          const fecha = document.createElement('h3');
          fecha.textContent = dmy(bloque.dia);
          lista.append(fecha);
          diaAnterior = bloque.dia;
        }
        const filas = [...bloque.grupos.values()];
        const sumar = campo => filas.reduce((s,x)=>s+(x.item[campo] ?? 0),0);
        const registrados = campo => filas.filter(x=>x.item[campo] != null).length;
        const tituloPax = (campo,etiqueta) => registrados(campo)
          ? ("" + String((sumar(campo))) + " " + String((etiqueta)) + "" + String((registrados(campo) < filas.length ? ' (parcial)' : '')) + "") : '';
        const tarjeta = document.createElement('article');
        const titulo = document.createElement('h4');
        titulo.textContent = [bloque.hora,bloque.nombre,("" + String((filas.length)) + " grupos"),
          tituloPax('pax','pax programados'),tituloPax('paxReal','pax reales')].filter(Boolean).join(' · ');
        const detalle = document.createElement('ul');
        for (const {grupo,item,lugares} of filas.sort((a,b)=>a.grupo.nombre.localeCompare(b.grupo.nombre,'es'))) {
          const li = document.createElement('li');
          li.style.marginBottom = '.8rem';
          const nombre = document.createElement('strong');
          nombre.textContent = grupo.nombre;
          li.append(nombre);
          const desglose = [
            item.estudiantes != null && item.estudiantes + ' estudiantes',
            item.adultos != null && item.adultos + ' adultos'
          ].filter(Boolean).join(' · ');
          const pax = item.pax != null ? item.pax + ' PAX programados' : 'PAX sin informar';
          const campos = [
            'Vendedor: ' + (grupo.vendedor || 'Sin informar'),
            pax + (desglose ? ' (' + desglose + ')' : ''),
            item.paxReal != null && item.paxReal + ' PAX reales',
            'Coordinador: ' + (grupo.coordinadores?.join(' / ') || 'Sin informar'),
            'Hotel: ' + hotelesGrupoEnFecha(grupo,diaAnterior),
            lugares.size && 'Lugar: ' + [...lugares].join(' / ')
          ].filter(Boolean);
          for (const campo of campos) {
            const linea = document.createElement('div');
            linea.textContent = campo;
            li.append(linea);
          }
          detalle.append(li);
        }
        tarjeta.append(titulo,detalle);
        lista.append(tarjeta);
      }
      if (actividadesSinTramo) {
        const aviso = document.createElement('p');
        aviso.textContent = ("" + String((actividadesSinTramo)) + " actividades tienen tramo por confirmar. Puedes consultarlas en Itinerarios.");
        lista.append(aviso);
      }
    } catch (error) {
      if (vista === generation && solicitud === actual) lista.textContent = error.message;
    }
  }
  for (const [texto,pasos] of [['Anterior',-1],['Hoy',0],['Siguiente',1]]) {
    const boton = document.createElement('button');
    boton.type = 'button';
    boton.textContent = texto;
    boton.onclick = () => {
      inicio.campo.value ||= hoyChileAgenda();
      if (pasos) inicio.campo.stepUp(pasos);
      else inicio.campo.value = hoyChileAgenda();
      fin.campo.value = '';
      void consultar();
    };
    navegar.append(boton);
  }
  navegar.style.cssText = 'display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:.5rem;margin:.75rem 0';
  inicio.campo.required = true;
  form.append(inicio.etiqueta,navegar,fin.etiqueta,actividad.etiqueta,buscar);
  form.addEventListener('submit',e=>{e.preventDefault();void consultar();});
  estiloPanelActividad(form, lista);
  $('resultado').replaceChildren(form,lista);
  void consultar();
}

const camposContadorGeneral = ['pax', 'estudiantes', 'adultos'];

function cantidadContadorGeneral(valor) {
  if (typeof valor !== 'number' && typeof valor !== 'string') return null;
  if (typeof valor === 'string' && !/^\d+$/.test(valor.trim())) return null;
  const cantidad = Number(valor);
  return Number.isSafeInteger(cantidad) && cantidad >= 0 ? cantidad : null;
}

function acumularContadorGeneral(totales, actividad) {
  const estudiantes = cantidadContadorGeneral(actividad.estudiantes);
  const adultos = cantidadContadorGeneral(actividad.adultos);
  const pax = cantidadContadorGeneral(actividad.pax) ??
    (estudiantes !== null && adultos !== null ? estudiantes + adultos : null);

  for (const [campo, cantidad] of Object.entries({ pax, estudiantes, adultos })) {
    const subtotal = totales[campo] ??= { valor: 0, conocidos: 0, faltantes: 0 };
    if (cantidad === null) subtotal.faltantes++;
    else {
      subtotal.valor += cantidad;
      subtotal.conocidos++;
    }
  }
}

function claveContadorGeneral(nombre) {
  return String(nombre ?? '').normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .toLowerCase().trim().replace(/\s+/g, ' ');
}

function agruparContadorGeneral(grupos, desde, hasta, filtro) {
  const actividades = new Map();
  for (const grupo of grupos) {
    for (const item of grupo.actividades ?? []) {
      const nombre = String(item.nombre ?? '').trim();
      const clave = claveContadorGeneral(nombre);
      const fecha = item.fecha || (desde === hasta ? desde : '');
      if (!clave || (filtro && clave !== filtro) || !fecha || fecha < desde || fecha > hasta) continue;

      if (!actividades.has(clave)) {
        actividades.set(clave, { nombre, fechas: new Map(), grupos: new Set(), totales: {} });
      }
      const actividad = actividades.get(clave);
      if (!actividad.fechas.has(fecha)) {
        actividad.fechas.set(fecha, { grupos: new Map(), totales: {} });
      }
      const dia = actividad.fechas.get(fecha);
      if (!dia.grupos.has(grupo.id)) {
        dia.grupos.set(grupo.id, { nombre: grupo.nombre || grupo.id, totales: {} });
      }
      actividad.grupos.add(grupo.id);
      acumularContadorGeneral(actividad.totales, item);
      acumularContadorGeneral(dia.totales, item);
      acumularContadorGeneral(dia.grupos.get(grupo.id).totales, item);
    }
  }
  return [...actividades.values()].sort((a, b) => a.nombre.localeCompare(b.nombre, 'es'));
}

function cifraContadorGeneral(subtotal) {
  if (!subtotal?.conocidos) return 'Sin informar';
  return subtotal.valor + (subtotal.faltantes ? ' (parcial)' : '');
}

function resumenContadorGeneral(totales, grupos) {
  return ("" + String((grupos)) + " " + String((grupos === 1 ? 'grupo' : 'grupos')) + " · ") +
    ("PAX: " + String((cifraContadorGeneral(totales.pax))) + " · ") +
    ("Estudiantes: " + String((cifraContadorGeneral(totales.estudiantes))) + " · ") +
    ("Adultos / profesores: " + String((cifraContadorGeneral(totales.adultos))) + "");
}

function pintarContadorGeneral(lista, actividades) {
  lista.replaceChildren();
  for (const actividad of actividades) {
    const tarjeta = document.createElement('article');
    const titulo = document.createElement('h3');
    titulo.textContent = actividad.nombre;
    const total = document.createElement('div');
    total.className = 'cg-metricas-actividad';
    for (const [nombre,cifra] of [
      ['Grupos', actividad.grupos.size], ['PAX', cifraContadorGeneral(actividad.totales.pax)],
      ['Estudiantes', cifraContadorGeneral(actividad.totales.estudiantes)],
      ['Adultos / profesores', cifraContadorGeneral(actividad.totales.adultos)]
    ]) {
      const indicador = document.createElement('div');
      const valor = document.createElement('strong');
      valor.textContent = cifra;
      indicador.append(valor, nombre);
      total.append(indicador);
    }
    tarjeta.append(titulo, total);

    for (const [fecha, dia] of [...actividad.fechas].sort(([a], [b]) => a.localeCompare(b))) {
      const seccion = document.createElement('details');
      const encabezado = document.createElement('summary');
      encabezado.textContent = dmy(fecha) + ' · ' + resumenContadorGeneral(dia.totales, dia.grupos.size);
      const contenedor = document.createElement('div');
      contenedor.style.overflowX = 'auto';
      const tabla = document.createElement('table');
      tabla.style.cssText = 'width:100%;text-align:left;border-spacing:.5rem';
      const filaTitulos = tabla.createTHead().insertRow();
      for (const texto of ['Grupo', 'PAX', 'Estudiantes', 'Adultos / profesores']) {
        const celda = document.createElement('th');
        celda.scope = 'col';
        celda.textContent = texto;
        filaTitulos.append(celda);
      }
      const cuerpo = tabla.createTBody();
      for (const grupo of [...dia.grupos.values()].sort((a, b) => a.nombre.localeCompare(b.nombre, 'es'))) {
        const fila = cuerpo.insertRow();
        const nombre = document.createElement('th');
        nombre.scope = 'row';
        nombre.textContent = grupo.nombre;
        fila.append(nombre);
        for (const campo of camposContadorGeneral) {
          fila.insertCell().textContent = cifraContadorGeneral(grupo.totales[campo]);
        }
      }
      contenedor.append(tabla);
      seccion.append(encabezado, contenedor);
      tarjeta.append(seccion);
    }
    lista.append(tarjeta);
  }
}

function hotelesGrupoEnFecha(grupo, fecha) {
  return [...new Set((grupo.hoteles || []).filter(h => h.checkIn <= fecha && fecha < h.checkOut)
    .map(h=>h.nombre).filter(Boolean))].join(' / ') || 'Hotel sin informar';
}

function pintarCruceContador(panel, grupos, fechaA, actividadA, fechaB, actividadB) {
  const titulo = document.createElement('h3');
  titulo.textContent = actividadB ? 'Cruce de actividades' : 'Grupos en la fecha consultada';
  const tabla = document.createElement('table');
  const encabezado = tabla.createTHead().insertRow();
  for (const nombre of ['Grupo','Coordinación','PAX del grupo','Actividad A · ' + dmy(fechaA),
    ...(actividadB ? ['Actividad B · ' + dmy(fechaB),'Cruce'] : [])]) {
    const th = document.createElement('th');
    th.scope = 'col';
    th.textContent = nombre;
    encabezado.append(th);
  }
  const cuerpo = tabla.createTBody();
  function datos(grupo,fecha,actividad) {
    const items = grupo.actividades.filter(item => item.fecha === fecha &&
      claveContadorGeneral(item.nombre) === actividad);
    const presente = grupo.diasPresente?.includes(fecha);
    const totales = {};
    for (const item of items) acumularContadorGeneral(totales,item);
    let detalle = (grupo.primeraFecha && fecha < grupo.primeraFecha) || (grupo.ultimaFecha && fecha > grupo.ultimaFecha)
      ? 'Fuera del destino ese día' : 'Presencia sin confirmar';
    if (presente) detalle = 'En destino · sin actividad programada';
    if (items.length) detalle = 'Programada · ' + resumenContadorGeneral(totales,1);
    if (presente || items.length) detalle += ' · ' + hotelesGrupoEnFecha(grupo,fecha);
    return {asiste:items.length > 0,presente,detalle};
  }
  for (const grupo of [...grupos].sort((a,b)=>a.nombre.localeCompare(b.nombre,'es'))) {
    const a = datos(grupo,fechaA,actividadA);
    const b = actividadB ? datos(grupo,fechaB,actividadB) : null;
    if (!a.presente && !a.asiste && !b?.presente && !b?.asiste) continue;
    const {estudiantes,adultos,total} = grupo.paxGrupo || {};
    const fila = cuerpo.insertRow();
    const celdas = [grupo.nombre,grupo.coordinadores?.join(' / ') || 'Sin informar',
      (estudiantes ?? '—') + ' estudiantes · ' + (adultos ?? '—') + ' adultos · ' + (total ?? '—') + ' total',
      a.detalle];
    if (b) celdas.push(b.detalle,a.asiste && b.asiste ? 'Ambas' : a.asiste ? 'Solo A' : b.asiste ? 'Solo B' : 'Ninguna');
    for (const texto of celdas) fila.insertCell().textContent = texto;
  }
  const scroll = document.createElement('div');
  scroll.style.overflowX = 'auto';
  scroll.append(tabla);
  panel.replaceChildren(titulo,scroll);
}

function mostrarContadorGeneral(vista, destino) {
  const inicio = controlAgenda('date', 'Desde', hoyChileAgenda());
  const fin = controlAgenda('date', 'Hasta (opcional)');
  const actividad = selectorActividadGeneral(pintar);
  const segunda = selectorActividadGeneral(pintar);
  const cruce = document.createElement('div');
  const form = document.createElement('form');
  const boton = document.createElement('button');
  const estado = document.createElement('p');
  const lista = document.createElement('div');
  inicio.campo.required = true;
  boton.textContent = 'Consultar contador';
  estado.setAttribute('role', 'status');
  segunda.etiqueta.firstChild.textContent = 'Actividad B (opcional, en la fecha final)';
  form.append(inicio.etiqueta, fin.etiqueta, actividad.etiqueta, segunda.etiqueta, boton);
  estiloPanelActividad(form, lista);
  $('resultado').replaceChildren(form, estado, lista, cruce);
  let solicitud = 0;
  let respuesta = null;

  function pintar() {
    if (!respuesta) return;
    const { grupos, desde, hasta, actividadesSinTramo } = respuesta;
    const actividades = agruparContadorGeneral(grupos, desde, hasta, claveContadorGeneral(actividad.campo.value));
    pintarContadorGeneral(lista, actividades);
    const claveA = claveContadorGeneral(actividad.campo.value);
    cruce.replaceChildren();
    if (claveA) pintarCruceContador(cruce,grupos,desde,claveA,hasta,claveContadorGeneral(segunda.campo.value));
    const mensaje = actividades.length
      ? ("" + String((actividades.length)) + " " + String((actividades.length === 1 ? 'actividad' : 'actividades')) + " · PAX programados")
      : 'No hay actividades para esta consulta.';
    estado.textContent = actividadesSinTramo
      ? ("" + String((mensaje)) + " · " + String((actividadesSinTramo)) + " actividades con tramo por confirmar en Itinerario.")
      : mensaje;
  }

  async function consultar() {
    const desde = inicio.campo.value;
    const hasta = fin.campo.value || desde;
    const actual = ++solicitud;
    respuesta = null;
    lista.replaceChildren();
    cruce.replaceChildren();
    if (hasta < desde) {
      estado.textContent = 'La fecha final debe ser igual o posterior a la fecha inicial.';
      return;
    }
    estado.textContent = 'Cargando actividades…';
    try {
      const datos = await api('generalHoy', {
        destino, fecha: desde, fechaHasta: hasta, incluirDesgloseProgramado: true, incluirPresencia: true
      });
      if (vista !== generation || actual !== solicitud) return;
      respuesta = { ...datos, desde, hasta };
      actividad.opciones(datos.grupos.flatMap(grupo => grupo.actividades.filter(item=>item.fecha === desde).map(item=>item.nombre)));
      segunda.opciones(datos.grupos.flatMap(grupo => grupo.actividades.filter(item=>item.fecha === hasta).map(item=>item.nombre)));
      pintar();
    } catch (error) {
      if (vista === generation && actual === solicitud) estado.textContent = error.message;
    }
  }

  form.addEventListener('submit', event => {
    event.preventDefault();
    void consultar();
  });
  void consultar();
}

function mostrarBitacora(vista,destino) {
  const inicio = controlAgenda('date','Fecha',hoyChileAgenda());
  const fin = controlAgenda('date','Hasta (opcional)');
  const autor = controlAgenda('search','Correo del autor (opcional)');
  const actividad = selectorActividadGeneral(() => form.requestSubmit());
  const grupo = document.createElement('select');
  grupo.append(new Option('Todos los grupos',''));
  const etiquetaGrupo = document.createElement('label');
  etiquetaGrupo.append('Grupo',grupo);
  const form = document.createElement('form');
  const buscar = document.createElement('button');
  buscar.textContent = 'Buscar';
  const mas = document.createElement('button');
  mas.textContent = 'Ver más';
  mas.type = 'button';
  mas.hidden = true;
  const lista = document.createElement('div');
  const estado = document.createElement('p');
  estado.setAttribute('role','status');
  let pendientes, token = 0;
  async function cargar(filtros,pagina,actual) {
    estado.textContent = 'Buscando anotaciones…';
    mas.disabled = true;
    try {
      const {filas,hayMas,actividades} = await api('generalBitacora',{destino,...filtros,pagina});
      if (vista !== generation || token !== actual) return;
      if (pagina === 0) actividad.opciones(actividades || []);
      for (const fila of filas) {
        const tarjeta = document.createElement('article');
        const titulo = document.createElement('h4');
        titulo.textContent = ("" + String((dmy(fila.fecha))) + " · " + String((fila.grupo)) + " · " + String((fila.actividad)) + "");
        const autor = document.createElement('p');
        autor.textContent = ['Vendedor: ' + (fila.vendedor || 'Sin informar'),fila.autor,fila.hora && new Date(fila.hora).toLocaleTimeString('es-CL',{timeZone:'America/Santiago'})].filter(Boolean).join(' · ');
        const nota = document.createElement('p');
        nota.textContent = fila.texto;
        tarjeta.append(titulo,autor,nota);
        lista.append(tarjeta);
      }
      estado.textContent = lista.childNodes.length ? '' :
        hayMas ? 'Sin coincidencias en esta página. Puedes seguir buscando.' : 'No hay anotaciones para estos filtros.';
      pendientes = {filtros,pagina:pagina+1};
      mas.hidden = !hayMas;
    } catch (error) {
      if (vista === generation && token === actual) estado.textContent = error.message;
    } finally {
      if (token === actual) mas.disabled = false;
    }
  }
  inicio.campo.required = true;
  form.append(inicio.etiqueta,fin.etiqueta,etiquetaGrupo,autor.etiqueta,actividad.etiqueta,buscar);
  form.addEventListener('submit',e=>{
    e.preventDefault();
    lista.replaceChildren();
    mas.hidden = true;
    void cargar({fecha:inicio.campo.value,fechaHasta:fin.campo.value,grupoId:grupo.value,
      autor:autor.campo.value,actividad:actividad.campo.value,actividadExacta:true},0,++token);
  });
  mas.onclick = () => { if (pendientes) void cargar(pendientes.filtros,pendientes.pagina,token); };
  estiloPanelActividad(form, lista);
  $('resultado').replaceChildren(form,estado,lista,mas);
  form.requestSubmit();
  api('generalGrupos',{destino,incluirVendedor:true}).then(({grupos})=>{
    if (vista !== generation) return;
    for (const g of grupos) grupo.append(new Option(("" + String((g.fechaInicio ? 'Inicio '+dmy(g.fechaInicio) : 'Sin fecha de inicio')) + " · " + String((g.nombre)) + " · Vendedor: " + (g.vendedor || "Sin informar")),g.id));
  }).catch(error=>{if(vista === generation) estado.textContent=error.message;});
}
const RT_DOCUMENTOS_PERFIL = [
  ['foto', 'Foto de perfil'],
  ['antecedentes', 'Certificado de antecedentes'],
  ['inhabilidad', 'Certificado de inhabilidad para trabajar con menores'],
  ['primerosAuxilios', 'Certificado de primeros auxilios'],
  ['carnetAnverso', 'Carnet de identidad · anverso'],
  ['carnetReverso', 'Carnet de identidad · reverso']
];

const llamarApiPerfil = api;
const dmy = fecha => fecha.split('-').reverse().join('-');
function obtenerFechaChile() {
  const [ano, mes, dia] = new Intl.DateTimeFormat('sv-SE', {
    timeZone: 'America/Santiago'
  }).format(new Date()).split('-');
  return { ano, mes, dia };
}

function fechaPerfilISO(valor) {
  return String(valor ?? '').match(/^\d{4}-\d{2}-\d{2}/)?.[0] || '';
}

function textoVigenciaPerfil(meta, vencimiento) {
  if (!meta) return 'Faltante';

  const vence = fechaPerfilISO(vencimiento);
  if (!vence) return 'Sin vigencia informada';

  const { ano, mes, dia } = obtenerFechaChile();
  const hoy = ("" + String((ano)) + "-" + String((String(mes).padStart(2, '0'))) + "-" + String((String(dia).padStart(2, '0'))) + "");
  const dias = (Date.parse(vence) - Date.parse(hoy)) / 86400000;

  if (dias < 0) return ("Vencido · " + String((dmy(vence))) + "");
  if (dias <= 30) return ("Por vencer · " + String((dmy(vence))) + "");
  return ("Vigente hasta " + String((dmy(vence))) + "");
}

async function prepararArchivoPerfil(file, tipo) {
  const carnet = tipo.startsWith('carnet');
  const max = (carnet ? 12 : tipo === 'foto' ? 5 : 10) * 1024 * 1024;
  const imagenes = ['image/jpeg', 'image/png', 'image/webp'];
  const permitidos = carnet || tipo === 'foto'
    ? imagenes
    : [...imagenes, 'application/pdf'];

  if (!permitidos.includes(file.type)) {
    throw new Error('Selecciona un archivo en un formato admitido.');
  }

  if (!file.size || file.size > max) {
    throw new Error(("Selecciona un archivo de hasta " + String((max / 1024 / 1024)) + " MB."));
  }

  let contenido = file;
  let mime = file.type;

  if (carnet) {
    const url = URL.createObjectURL(file);

    try {
      const imagen = new Image();
      await new Promise((resolve, reject) => {
        imagen.onload = resolve;
        imagen.onerror = () => reject(new Error('No se pudo abrir la imagen.'));
        imagen.src = url;
      });

      const escala = Math.min(1, 1200 / Math.max(imagen.width, imagen.height));
      const canvas = document.createElement('canvas');
      canvas.width = Math.max(1, Math.round(imagen.width * escala));
      canvas.height = Math.max(1, Math.round(imagen.height * escala));

      const ctx = canvas.getContext('2d');
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, canvas.width, canvas.height);
      ctx.drawImage(imagen, 0, 0, canvas.width, canvas.height);

      let comprimida = null;
      for (const calidad of [0.88, 0.75, 0.6, 0.45, 0.3]) {
        comprimida = await new Promise(resolve =>
          canvas.toBlob(resolve, 'image/jpeg', calidad)
        );
        if (comprimida?.size <= 180000) break;
      }

      if (!comprimida || comprimida.size > 180000) {
        throw new Error('La imagen del carnet es demasiado grande.');
      }

      contenido = comprimida;
      mime = 'image/jpeg';
    } finally {
      URL.revokeObjectURL(url);
    }
  }

  const base64 = await new Promise((resolve, reject) => {
    const lector = new FileReader();
    lector.onload = () => resolve(String(lector.result).split(',')[1]);
    lector.onerror = () => reject(new Error('No se pudo leer el archivo.'));
    lector.readAsDataURL(contenido);
  });

  return {
    nombre: carnet ? ("" + String((tipo)) + ".jpg") : file.name,
    mime,
    base64
  };
}

function crearCampoPerfil(texto, tipo, valor = '') {
  const label = document.createElement('label');
  label.className = 'rtPerfilCampo';
  label.append(document.createTextNode(texto));

  const input = document.createElement(tipo === 'textarea' ? 'textarea' : 'input');

  if (tipo !== 'textarea') input.type = tipo;
  if (tipo !== 'file') input.value = valor;

  label.append(input);
  return { label, input };
}

async function abrirDocumentoPerfil(coordinadorId, tipo, nombre) {
  const resultado = await llamarApiPerfil('myFileRead', { coordinadorId, tipo });
  const admitidos = ['application/pdf', 'image/jpeg', 'image/png', 'image/webp'];
  const mime = admitidos.includes(resultado.mime)
    ? resultado.mime
    : 'application/octet-stream';

  const bytes = Uint8Array.from(atob(resultado.base64), letra => letra.charCodeAt(0));
  const url = URL.createObjectURL(new Blob([bytes], { type: mime }));
  const link = document.createElement('a');
  link.href = url;
  link.download = nombre || tipo;
  document.body.append(link);
  link.click();
  link.remove();

  setTimeout(() => URL.revokeObjectURL(url), 60000);
}

function calcularRenovacionPerfil(tipo, valorEmision) {
  const emision = fechaPerfilISO(valorEmision);
  if (!emision) return '';

  const fecha = new Date(("" + String((emision)) + "T12:00:00Z"));
  if (!Number.isFinite(fecha.getTime())) return '';

  if (tipo === 'antecedentes' || tipo === 'inhabilidad') {
    const dias = tipo === 'antecedentes' ? 60 : 90;
    fecha.setUTCDate(fecha.getUTCDate() + dias);
    return fecha.toISOString().slice(0, 10);
  }

  if (tipo === 'primerosAuxilios') {
    const ano = fecha.getUTCFullYear() + 2;
    const mes = fecha.getUTCMonth();
    const dia = fecha.getUTCDate();
    const ultimoDia = new Date(Date.UTC(ano, mes + 1, 0)).getUTCDate();

    return new Date(Date.UTC(ano, mes, Math.min(dia, ultimoDia)))
      .toISOString().slice(0, 10);
  }

  return '';
}

function crearDocumentoPerfil(perfil, tipo, titulo) {
  const foto = tipo === 'foto';
  const carnet = tipo.startsWith('carnet');
  const meta = perfil.documentos?.[tipo];
  const certificado = !foto && !carnet;
  const venceActual = certificado
    ? calcularRenovacionPerfil(tipo, meta?.emision)
    : carnet
      ? perfil.carnetVence || meta?.vence || ''
      : '';

  const form = document.createElement('form');
  form.className = 'card rtPerfilForm';

  const encabezado = document.createElement('h4');
  encabezado.textContent = titulo;
  form.append(encabezado);

  if (foto && perfil.fotoURL) {
    const imagen = document.createElement('img');
    imagen.className = 'rtPerfilFoto';
    imagen.alt = 'Foto de perfil';
    imagen.src = perfil.fotoURL;
    form.append(imagen);
  }

  const estado = document.createElement('p');
  estado.className = 'muted';
  estado.textContent = foto
    ? (perfil.fotoURL ? 'Foto cargada' : 'Sin foto')
    : certificado && meta && !fechaPerfilISO(meta.emision)
      ? 'Falta fecha de emisión'
      : textoVigenciaPerfil(meta, venceActual);
  form.append(estado);

  const mensaje = document.createElement('p');
  mensaje.setAttribute('role', 'status');

  if (meta) {
    const abrir = document.createElement('button');
    abrir.type = 'button';
    abrir.className = 'btn sec';
    abrir.textContent = 'Descargar archivo';

    abrir.onclick = async () => {
      abrir.disabled = true;
      mensaje.textContent = '';

      try {
        await abrirDocumentoPerfil(perfil.id, tipo, meta.nombre);
      } catch (error) {
        mensaje.textContent = error.message;
      } finally {
        abrir.disabled = false;
      }
    };

    form.append(abrir);
  }

  const archivo = crearCampoPerfil('Seleccionar archivo', 'file');
  archivo.input.accept = foto || carnet
    ? 'image/jpeg,image/png,image/webp'
    : 'application/pdf,image/jpeg,image/png,image/webp';
  archivo.input.required = foto || !meta;
  form.append(archivo.label);

  const emision = crearCampoPerfil(
    'Fecha de emisión',
    'date',
    fechaPerfilISO(meta?.emision)
  );

  const vence = crearCampoPerfil(
    carnet ? 'Vencimiento del carnet' : 'Próxima renovación',
    'date',
    fechaPerfilISO(venceActual)
  );

  if (certificado) {
    emision.input.required = true;
    vence.input.readOnly = true;

    const actualizarRenovacion = () => {
      vence.input.value = calcularRenovacionPerfil(tipo, emision.input.value);
    };

    emision.input.addEventListener('input', actualizarRenovacion);
    emision.input.addEventListener('change', actualizarRenovacion);
    form.append(emision.label, vence.label);
  }

  if (carnet) {
    vence.input.required = true;
    form.append(vence.label);
  }

  const guardar = document.createElement('button');
  guardar.type = 'submit';
  guardar.className = 'btn ok';
  guardar.textContent = 'Guardar';
  form.append(guardar, mensaje);

  form.onsubmit = async event => {
    event.preventDefault();
    guardar.disabled = true;
    mensaje.textContent = 'Guardando…';

    try {
      const data = {
        coordinadorId: perfil.id,
        tipo,
        emision: emision.input.value,
        vence: vence.input.value
      };

      const file = archivo.input.files[0];
      if (file) data.archivo = await prepararArchivoPerfil(file, tipo);

      await llamarApiPerfil('myAssetSave', data);

      archivo.input.value = '';
      archivo.input.required = foto;
      mensaje.textContent = 'Guardado. Abre Perfil nuevamente para ver el archivo actualizado.';

      if (!foto) {
        estado.textContent = textoVigenciaPerfil(
          { nombre: file?.name || meta?.nombre },
          vence.input.value
        );
      }
    } catch (error) {
      mensaje.textContent = error.message;
    } finally {
      guardar.disabled = false;
    }
  };

  return form;
}

function crearFormularioDatosPerfil(perfil) {
  const form = document.createElement('form');
  form.className = 'card rtPerfilForm';

  const campos = [
    ['nombre', 'Nombre', 'text'],
    ['correo', 'Correo electrónico', 'email'],
    ['rut', 'RUT', 'text'],
    ['fechaNacimiento', 'Fecha de nacimiento', 'date'],
    ['telefono', 'Teléfono', 'tel'],
    ['direccion', 'Dirección', 'text'],
    ['ciudadResidencia', 'Ciudad de residencia', 'text'],
    ['celularMarcaModelo', 'Marca y modelo del celular', 'text'],
    ['tallaPolera', 'Talla de polera', 'text'],
    ['sexo', 'Sexo', 'text'],
    ['notas', 'Información adicional', 'textarea'],
    ['banco', 'Banco', 'text'],
    ['tipoCuenta', 'Tipo de cuenta', 'text'],
    ['numeroCuenta', 'Número de cuenta', 'text']
  ];

  const inputs = {};
  let bloque;
  const secciones = {
    nombre: 'Identificación y contacto',
    celularMarcaModelo: 'Información adicional',
    banco: 'Datos bancarios'
  };

  for (const [campo, etiqueta, tipo] of campos) {
    const valor = tipo === 'date'
      ? fechaPerfilISO(perfil[campo])
      : perfil[campo] ?? '';
    const { label, input } = crearCampoPerfil(etiqueta, tipo, valor);

    if (campo === 'nombre' || campo === 'correo') input.readOnly = true;
    if (campo === 'tallaPolera') input.placeholder = 'XS, S, M, L, XL o XXL';
    if (campo === 'sexo') input.placeholder = 'hombre, mujer o sin_informar';

    inputs[campo] = input;
    if (secciones[campo]) {
      bloque = document.createElement('fieldset');
      const titulo = document.createElement('legend');
      titulo.textContent = secciones[campo];
      bloque.append(titulo);
      form.append(bloque);
    }
    bloque.append(label);
  }

  const guardar = document.createElement('button');
  guardar.type = 'submit';
  guardar.className = 'btn ok';
  guardar.textContent = 'Guardar mis datos';

  const mensaje = document.createElement('p');
  mensaje.setAttribute('role', 'status');
  form.append(guardar, mensaje);

  form.onsubmit = async event => {
    event.preventDefault();
    guardar.disabled = true;
    mensaje.textContent = 'Guardando…';

    try {
      const banco = ['banco', 'tipoCuenta', 'numeroCuenta'];
      const valores = {};
      const antes = {};

      for (const [campo, input] of Object.entries(inputs)) {
        if (input.readOnly || banco.includes(campo)) continue;

        const anterior = campo === 'fechaNacimiento'
          ? fechaPerfilISO(perfil[campo])
          : String(perfil[campo] ?? '');

        if (input.value.trim() === anterior) continue;

        valores[campo] = input.value.trim();
        antes[campo] = perfil[campo] ?? '';
      }

      const bancoEditado = banco.some(campo =>
        inputs[campo].value.trim() !== String(perfil[campo] ?? '')
      );

      if (bancoEditado) {
        for (const campo of banco) {
          valores[campo] = inputs[campo].value.trim();
          antes[campo] = perfil[campo] ?? '';
        }
        antes.datosTransferir = perfil.datosTransferir ?? '';
      }

      if (!Object.keys(valores).length) {
        mensaje.textContent = 'Tus datos están al día.';
        return;
      }

      await llamarApiPerfil('myProfileSave', {
        coordinadorId: perfil.id,
        valores,
        antes,
        bancoEditado
      });

      const resultado = await llamarApiPerfil('myProfileGet');
      Object.assign(perfil, resultado.perfil);

      for (const [campo, input] of Object.entries(inputs)) {
        input.value = campo === 'fechaNacimiento'
          ? fechaPerfilISO(perfil[campo])
          : perfil[campo] ?? '';
      }

      mensaje.textContent = 'Datos guardados.';
    } catch (error) {
      mensaje.textContent = error.message;
    } finally {
      guardar.disabled = false;
    }
  };

  return form;
}

async function renderPerfilPortal(panel) {
  panel.textContent = 'Cargando perfil…';
  const vista = vistaCoordinadorId;

  try {
    const { perfil } = await llamarApiPerfil('myProfileGet');
    if (vista !== vistaCoordinadorId || !panelPerfil.open) return;
    panel.replaceChildren();

    const titulo = document.createElement('h3');
    titulo.textContent = vista ? perfil.nombre || 'Ficha seleccionada' : 'Mi perfil';
    panel.append(titulo, crearFormularioDatosPerfil(perfil));

    const documentos = document.createElement('h3');
    documentos.textContent = 'Foto y documentos';
    panel.append(documentos);

    for (const [tipo, nombre] of RT_DOCUMENTOS_PERFIL) {
      panel.append(crearDocumentoPerfil(perfil, tipo, nombre));
    }
    if (vista) {
      for (const campo of panel.querySelectorAll('input,select,textarea,button[type=submit]')) {
        campo.disabled = true;
        if (campo.type === 'submit' || campo.type === 'file') campo.hidden = true;
      }
    }

  } catch (error) {
    if (vista === vistaCoordinadorId && panelPerfil.open) panel.textContent = error.message;
  }
}
