'use strict';
const express  = require('express');
const path     = require('path');
const crypto   = require('crypto');
const jwt      = require('jsonwebtoken');
const Database = require('better-sqlite3');
const fs       = require('fs');
const multer   = require('multer');

const app  = express();
const PORT = process.env.PORT || 3000;

// ── Config ───────────────────────────────────────────────────────────────────
const JWT_SECRET = process.env.JWT_SECRET || 'facturacion-mt-tg-dev-secret-change-me';
const DATA_DIR   = process.env.RAILWAY_VOLUME_MOUNT_PATH || path.join(__dirname, 'data');
if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

// ── DB open con recuperación ante corrupción ─────────────────────────────────
const DB_PATH = path.join(DATA_DIR, 'app.db');
let db;
try {
    db = new Database(DB_PATH);
    db.pragma('journal_mode = WAL');
    db.pragma('integrity_check');
    console.log('[DB] Abierta correctamente:', DB_PATH);
} catch (dbErr) {
    console.error('[DB] Error abriendo DB, iniciando recuperación:', dbErr.message);
    const ts = Date.now();
    for (const ext of ['', '-wal', '-shm']) {
          const src = DB_PATH + ext;
          if (fs.existsSync(src)) { try { fs.renameSync(src, src + '.corrupted.' + ts); } catch(e) {} }
    }
    db = new Database(DB_PATH);
    db.pragma('journal_mode = WAL');
    console.warn('[DB] DB corrupta respaldada. Nueva DB creada. Ts:', ts);
}

// Upload config
const upload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 50 * 1024 * 1024 } });

// ── Schema ───────────────────────────────────────────────────────────────────
db.exec(`
  CREATE TABLE IF NOT EXISTS app_data (
    key TEXT PRIMARY KEY, value TEXT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS login_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL,
    display_name TEXT,
    empresa TEXT,
    timestamp_cl TEXT NOT NULL,
    read_by_admin INTEGER DEFAULT 0
  );
  CREATE TABLE IF NOT EXISTS movimientos (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    empresa_id TEXT NOT NULL,
    id_transferencia TEXT,
    fecha TEXT,
    monto REAL,
    glosa TEXT,
    rut TEXT,
    rut_normalizado TEXT,
    nombre_origen TEXT,
    banco_origen TEXT,
    banco_cartola TEXT,
    cuenta_origen TEXT,
    id_compuesto TEXT UNIQUE,
    estado TEXT DEFAULT 'pendiente',
    tipo_dte INTEGER,
    razon_social TEXT,
    giro TEXT,
    direccion TEXT,
    comuna TEXT,
    ciudad TEXT,
    email_receptor TEXT,
    nombre_item TEXT,
    descripcion_item TEXT,
    precio REAL,
    monto_exento REAL,
    monto_total REAL,
    folio_dte TEXT,
    fecha_emision TEXT,
    fecha_carga TEXT,
    fecha_facturacion TEXT,
    lote_id TEXT,
    created_at TEXT,
    updated_at TEXT
  );
  CREATE TABLE IF NOT EXISTS clientes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    empresa_id TEXT NOT NULL,
    tipo TEXT DEFAULT 'empresa',
    rut TEXT,
    rut_normalizado TEXT,
    razon_social TEXT,
    giro TEXT,
    direccion TEXT,
    comuna TEXT,
    ciudad TEXT,
    nombre TEXT,
    email TEXT,
    telefono TEXT,
    representante_legal TEXT,
    rut_representante TEXT,
    created_at TEXT,
    updated_at TEXT
  );
  CREATE TABLE IF NOT EXISTS lotes_facturacion (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    lote_id TEXT UNIQUE,
    empresa_id TEXT NOT NULL,
    cantidad INTEGER,
    monto_total REAL,
    estado TEXT DEFAULT 'pendiente',
    metodo TEXT DEFAULT 'manual',
    response_api TEXT,
    created_at TEXT,
    updated_at TEXT
  );
`);

// Indexes
try { db.exec('CREATE INDEX IF NOT EXISTS idx_mov_empresa ON movimientos(empresa_id)'); } catch(e){}
try { db.exec('CREATE INDEX IF NOT EXISTS idx_mov_id_compuesto ON movimientos(id_compuesto)'); } catch(e){}
try { db.exec('CREATE INDEX IF NOT EXISTS idx_mov_estado ON movimientos(estado)'); } catch(e){}
try { db.exec('CREATE INDEX IF NOT EXISTS idx_clientes_rut ON clientes(rut_normalizado, empresa_id)'); } catch(e){}
try { db.exec('CREATE INDEX IF NOT EXISTS idx_mov_lote ON movimientos(lote_id)'); } catch(e){}

// ── Schema migrations ─────────────────────────────────────────────────────────
try { db.exec('ALTER TABLE movimientos ADD COLUMN lote_carga_id TEXT'); } catch(e){}
try { db.exec('ALTER TABLE lotes_facturacion ADD COLUMN nombre TEXT'); } catch(e){}
try { db.exec('ALTER TABLE movimientos ADD COLUMN cargado_por TEXT'); } catch(e){}

// ── Soporte cartola provisoria Santander ──────────────────────────────────────
// tipo_cartola: 'definitiva' (tradicional/Transferencias Recibidas, diaria)
//             | 'provisoria' (Cartola provisoria Cta. Cte., preliminar del día)
//             | 'historica'  (Cartola Histórica CtaCte, oficial de período cerrado)
// dedup_key: clave canónica común a los 3 formatos. La histórica detecta y no
// duplica movimientos ya cargados vía provisoria o tradicional, y promueve
// provisorias previas a estado oficial conservando facturación.
//   Formato: {YYYY-MM-DD}_{monto_int}_{glosa_normalizada}_{seq_dentro_de_bucket}
try { db.exec("ALTER TABLE movimientos ADD COLUMN tipo_cartola TEXT DEFAULT 'definitiva'"); } catch(e){}
try { db.exec("ALTER TABLE movimientos ADD COLUMN orden_no TEXT DEFAULT ''"); } catch(e){}
try { db.exec('ALTER TABLE movimientos ADD COLUMN dedup_key TEXT'); } catch(e){}
try { db.exec('CREATE INDEX IF NOT EXISTS idx_mov_dedup ON movimientos(empresa_id, banco_cartola, dedup_key)'); } catch(e){}

// ── nmov_santander: N° de movimiento del banco (ancla dedup instantánea↔tradicional) ──
// La cartola instantánea ("Consulta de movimientos", Movimientos CtaCte) usa FECHA
// CONTABLE (día hábil siguiente para transferencias fuera de horario/fin de semana),
// mientras la tradicional ("Transferencias Recibidas") usa la fecha REAL. Validado
// con archivos TG jul-2026: ~48% de los movimientos difieren en fecha entre formatos,
// así que la dedup_key (que incluye fecha) NO basta para ese cruce. El N° de
// movimiento + monto SÍ calza 100% (1857/1857 en la validación).
try { db.exec('ALTER TABLE movimientos ADD COLUMN nmov_santander TEXT'); } catch(e){}
try { db.exec('CREATE INDEX IF NOT EXISTS idx_mov_nmov ON movimientos(empresa_id, banco_cartola, nmov_santander)'); } catch(e){}
// Backfill: las filas cargadas desde la tradicional tienen id_transferencia 'YYYY-MM-DD_0000NNNNN'
try {
  const r = db.prepare(`
    UPDATE movimientos
    SET nmov_santander = LTRIM(SUBSTR(id_transferencia, 12), '0')
    WHERE banco_cartola = 'SANTANDER'
      AND (nmov_santander IS NULL OR nmov_santander = '')
      AND id_transferencia GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]_[0-9]*'
      AND SUBSTR(id_transferencia, 12) NOT GLOB '*[^0-9]*'
      AND LTRIM(SUBSTR(id_transferencia, 12), '0') != ''
  `).run();
  if (r.changes > 0) console.log(`[MIGRATION] nmov_santander backfilled en ${r.changes} movimientos Santander`);
} catch(e) { console.warn('[MIGRATION] Error backfill nmov_santander:', e.message); }

// ── tipo_dte_forzado por cliente: excepción a la regla por rango de RUT ──────
// Valores: NULL (según regla), 33, 34, 39, 41. Prioridad sobre tipo_dte_personas/
// tipo_dte_empresas. Caso: persona natural con inicio de actividades que requiere
// Factura Exenta 34 aunque su RUT caiga en Boleta 41.
// Declarada AQUÍ (temprano) porque resolverTipoDte se llama desde migraciones de
// startup (reclassify IIFE ~línea 575) que corren antes de las declaraciones tardías:
// un const posterior quedaría en TDZ y el try/catch lo tragaría silenciosamente.
const TIPOS_DTE_VALIDOS_FORZADO = [33, 34, 39, 41];
try { db.exec('ALTER TABLE clientes ADD COLUMN tipo_dte_forzado INTEGER'); } catch(e){}
// Seed idempotente: RUT 26.644.586-5 (ts-capital, cliente con inicio de actividades) → 34
try {
  const rSeed = db.prepare(`UPDATE clientes SET tipo_dte_forzado = 34, updated_at = datetime('now')
    WHERE empresa_id = 'ts-capital' AND rut_normalizado = '266445865'
      AND (tipo_dte_forzado IS NULL OR tipo_dte_forzado != 34)`).run();
  if (rSeed.changes > 0) console.log('[TIPO DTE FORZADO] Seed: ts-capital RUT 26.644.586-5 → 34 (Factura Exenta)');
  // Sincronizar movs aún no facturados ni en lote de ese RUT (no toca facturados/lotes)
  const rSync = db.prepare(`UPDATE movimientos SET tipo_dte = 34, updated_at = datetime('now')
    WHERE empresa_id = 'ts-capital' AND rut_normalizado = '266445865'
      AND estado IN ('pendiente','listo') AND COALESCE(tipo_dte, 0) != 34`).run();
  if (rSync.changes > 0) console.log(`[TIPO DTE FORZADO] Seed: ${rSync.changes} movs pendiente/listo de 26.644.586-5 actualizados a 34`);
} catch(e) { console.warn('[MIGRATION] Error seed tipo_dte_forzado:', e.message); }

// ── Audit log de cargas de cartola ────────────────────────────────────────────
// Registra TODA subida de cartola, aunque no haya generado movimientos nuevos
// (caso histórica 100% duplicada/promovida). Permite a admin auditar quién subió
// qué y cuándo, sin depender de GROUP BY sobre movimientos.
try {
  db.exec(`CREATE TABLE IF NOT EXISTS cartolas_cargas (
    lote_carga_id TEXT PRIMARY KEY,
    empresa_id TEXT,
    banco_cartola TEXT,
    tipo_cartola TEXT,
    cargado_por TEXT,
    fecha_carga TEXT,
    filename TEXT,
    total_filas INTEGER DEFAULT 0,
    nuevos INTEGER DEFAULT 0,
    duplicados INTEGER DEFAULT 0,
    promovidos INTEGER DEFAULT 0,
    errores INTEGER DEFAULT 0,
    monto_total REAL DEFAULT 0
  )`);
  db.exec('CREATE INDEX IF NOT EXISTS idx_cc_fecha ON cartolas_cargas(fecha_carga DESC)');
  db.exec('CREATE INDEX IF NOT EXISTS idx_cc_empresa ON cartolas_cargas(empresa_id)');
} catch(e){ console.warn('[SCHEMA] cartolas_cargas:', e.message); }

// ── Backfill cartolas_cargas desde movimientos existentes (cada startup) ─────
// 1) Inserta cargas nuevas que aún no estén en el audit log.
// 2) Refresca cargado_por desde movimientos cuando el audit log lo tiene NULL
//    pero los movs sí tienen el username (caso uploads viejos o vía legacy).
try {
  const backfilled = db.prepare(`
    INSERT OR IGNORE INTO cartolas_cargas
      (lote_carga_id, empresa_id, banco_cartola, tipo_cartola, cargado_por,
       fecha_carga, total_filas, nuevos, duplicados, promovidos, errores, monto_total)
    SELECT lote_carga_id, empresa_id, banco_cartola,
           COALESCE(MAX(tipo_cartola),'definitiva'),
           MAX(cargado_por),
           MIN(fecha_carga),
           COUNT(*), COUNT(*), 0, 0, 0,
           COALESCE(SUM(monto),0)
    FROM movimientos
    WHERE lote_carga_id IS NOT NULL AND lote_carga_id != ''
    GROUP BY lote_carga_id, empresa_id, banco_cartola
  `).run();
  if (backfilled.changes > 0) console.log(`[BACKFILL] ${backfilled.changes} cargas históricas registradas en cartolas_cargas`);

  // Refresca cargado_por en filas existentes donde el audit log lo perdió.
  const refreshed = db.prepare(`
    UPDATE cartolas_cargas
    SET cargado_por = (
      SELECT MAX(m.cargado_por) FROM movimientos m
      WHERE m.lote_carga_id = cartolas_cargas.lote_carga_id
        AND m.cargado_por IS NOT NULL AND m.cargado_por != ''
    )
    WHERE (cargado_por IS NULL OR cargado_por = '')
      AND EXISTS (
        SELECT 1 FROM movimientos m
        WHERE m.lote_carga_id = cartolas_cargas.lote_carga_id
          AND m.cargado_por IS NOT NULL AND m.cargado_por != ''
      )
  `).run();
  if (refreshed.changes > 0) console.log(`[BACKFILL] ${refreshed.changes} cargado_por refrescados desde movimientos`);
} catch(e){ console.warn('[BACKFILL] cartolas_cargas:', e.message); }

// ── Flag email_provisional ────────────────────────────────────────────────────
// Marca movimientos/clientes cuyo email_receptor fue asignado genericamente
// (ej: vanhercapitalchile@gmail.com) y requiere edicion manual posterior con
// el correo real del cliente.
try { db.exec('ALTER TABLE movimientos ADD COLUMN email_provisional INTEGER DEFAULT 0'); } catch(e){}
try { db.exec('ALTER TABLE clientes ADD COLUMN email_provisional INTEGER DEFAULT 0'); } catch(e){}
// email_manual (dic 2026): 1 = el email fue ingresado o corregido A MANO en el portal
// (crear/editar cliente, edición rápida de contacto, email-rápido). Los imports
// masivos de correos NO pisan un email manual — lo manual prevalece sobre el archivo.
try { db.exec('ALTER TABLE clientes ADD COLUMN email_manual INTEGER DEFAULT 0'); } catch(e){}

// ── Migration: fecha de emisión forzada (ago 2026) ───────────────────────────
// Permite emitir un DTE con una FchEmis distinta a la fecha del movimiento
// bancario (ej: boletas del 29..31-jul de MT emitidas con fecha 01-08-2026 por
// atraso en la carga). Si es NULL se usa m.fecha como siempre. Se setea/limpia
// desde POST /api/facturacion/forzar-fecha-emision (solo admin).
try { db.exec('ALTER TABLE movimientos ADD COLUMN fecha_emision_forzada TEXT'); } catch(e){}

// ── Migration: limpiar CR/LF en campos de texto (emails con newline al final) ─
// Causa de error SF: "Field at index N does not exist" cuando un email tiene \n
try {
  const cleaned = db.prepare(`UPDATE movimientos SET
    email_receptor = TRIM(REPLACE(REPLACE(email_receptor, char(13), ''), char(10), '')),
    nombre_origen  = TRIM(REPLACE(REPLACE(nombre_origen,  char(13), ''), char(10), '')),
    razon_social   = TRIM(REPLACE(REPLACE(razon_social,   char(13), ''), char(10), '')),
    giro           = TRIM(REPLACE(REPLACE(giro,           char(13), ''), char(10), ''))
    WHERE email_receptor LIKE '%' || char(10) || '%'
       OR email_receptor LIKE '%' || char(13) || '%'
       OR nombre_origen  LIKE '%' || char(10) || '%'
       OR razon_social   LIKE '%' || char(10) || '%'
       OR giro           LIKE '%' || char(10) || '%'`).run();
  if (cleaned.changes > 0) console.log(`[MIGRATION] Limpiados CR/LF en ${cleaned.changes} movimientos`);
} catch(e) { console.warn('[MIGRATION] Error limpiando CR/LF en movimientos:', e.message); }
try {
  const cleanedCli = db.prepare(`UPDATE clientes SET
    email = TRIM(REPLACE(REPLACE(email, char(13), ''), char(10), '')),
    razon_social = TRIM(REPLACE(REPLACE(razon_social, char(13), ''), char(10), ''))
    WHERE email LIKE '%' || char(10) || '%'
       OR email LIKE '%' || char(13) || '%'`).run();
  if (cleanedCli.changes > 0) console.log(`[MIGRATION] Limpiados CR/LF en ${cleanedCli.changes} clientes`);
} catch(e) { console.warn('[MIGRATION] Error limpiando CR/LF en clientes:', e.message); }

// ── Migration: Santander id_compuesto → incluir fecha para evitar duplicados entre meses ─
// Santander usa un contador secuencial (1,2,3...) que se reinicia cada período.
// Sin la fecha, "1_SANTANDER" de marzo bloquea "1_SANTANDER" de abril.
try {
  const staleRows = db.prepare(`
    SELECT id, fecha, id_transferencia
    FROM movimientos
    WHERE banco_cartola = 'SANTANDER'
    AND id_compuesto NOT LIKE '%____-__-__%'
  `).all();
  if (staleRows.length > 0) {
    const updateRow = db.prepare(`UPDATE movimientos SET id_transferencia = ?, id_compuesto = ? WHERE id = ?`);
    let migrated = 0;
    for (const row of staleRows) {
      const fechaPrefix = (row.fecha || '').substring(0, 10); // YYYY-MM-DD
      if (!fechaPrefix || fechaPrefix.length < 10) continue;
      try {
        updateRow.run(`${fechaPrefix}_${row.id_transferencia}`, `${fechaPrefix}_${row.id_transferencia}_SANTANDER`, row.id);
        migrated++;
      } catch(innerErr) {
        console.warn(`[MIGRATION] Santander ID skip id=${row.id}: ${innerErr.message}`);
      }
    }
    console.log(`[MIGRATION] Santander IDs migrados con fecha: ${migrated}/${staleRows.length}`);
  }
} catch(e) { console.warn('[MIGRATION] Error en migración Santander IDs:', e.message); }

// ── Migration: prefixar id_compuesto con empresa_id para unicidad per-empresa ──
// Evita que la constraint UNIQUE global bloquee IDs idénticos entre empresas distintas.
// Seguro de correr múltiples veces: omite filas cuyo id_compuesto ya tiene el prefijo.
try {
  const rows = db.prepare(`
    SELECT id, empresa_id, id_compuesto
    FROM movimientos
    WHERE id_compuesto IS NOT NULL AND id_compuesto != ''
      AND id_compuesto NOT LIKE (empresa_id || '_%')
  `).all();
  if (rows.length > 0) {
    const stmtPfx = db.prepare(`UPDATE movimientos SET id_compuesto = ? WHERE id = ?`);
    let pfxMigrated = 0, pfxSkipped = 0;
    for (const row of rows) {
      const newId = `${row.empresa_id}_${row.id_compuesto}`;
      try { stmtPfx.run(newId, row.id); pfxMigrated++; }
      catch(e) { pfxSkipped++; }
    }
    console.log(`[MIGRATION] id_compuesto empresa-prefix: ${pfxMigrated} migrados, ${pfxSkipped} omitidos`);
  }
} catch(e) { console.warn('[MIGRATION] Error prefijando id_compuesto con empresa:', e.message); }

// ── Migration: re-procesar movimientos Santander con rut_normalizado vacío cuya glosa ─
// venga en formato "XX.XXX.XXX-X Transf..." (bug del parser anterior).
// Detectado abr 2026: ~12+ movimientos por cartola afectados, no se podían facturar
// porque quedaban con rut/nombre vacíos.
try {
  const stale = db.prepare(`
    SELECT id, glosa, fecha
    FROM movimientos
    WHERE banco_cartola = 'SANTANDER'
      AND (rut_normalizado IS NULL OR rut_normalizado = '')
      AND glosa IS NOT NULL AND glosa != ''
  `).all();
  if (stale.length > 0) {
    const upd = db.prepare(`
      UPDATE movimientos
      SET rut = ?, rut_normalizado = ?, nombre_origen = ?,
          razon_social = COALESCE(NULLIF(razon_social, ''), ?),
          updated_at = ?
      WHERE id = ?
    `);
    let fixed = 0;
    const nowMig = new Date().toISOString();
    db.transaction(() => {
      for (const m of stale) {
        const mm = (m.glosa || '').match(/^(\d{1,2}\.\d{3}\.\d{3}-[\dkK])\s+Transf[\s.]*(?:de\s+)?(.*)$/i);
        if (mm) {
          const rutFmt = mm[1];
          const rutNorm = rutFmt.replace(/[.\-]/g, '').toUpperCase();
          const nombre = (mm[2] || '').trim();
          upd.run(rutFmt, rutNorm, nombre, nombre, nowMig, m.id);
          fixed++;
        }
      }
    })();
    if (fixed > 0) console.log(`[MIGRATION] Re-procesados ${fixed} movimientos Santander con RUT en glosa formato puntos`);
  }
} catch(e) { console.warn('[MIGRATION] Error fix RUT con puntos:', e.message); }

// ── Migration: marcar como interno movimientos de socios recién agregados ─────
// Margoth (177277614), José (188744567), Vanessa (168693591) se agregaron 2026-05-25.
try {
  const nuevosRutsInternos = ['177277614', '188744567', '168693591'];
  const placeholders = nuevosRutsInternos.map(() => '?').join(',');
  const migResult = db.prepare(`
    UPDATE movimientos
    SET estado = 'interno', updated_at = datetime('now')
    WHERE rut_normalizado IN (${placeholders})
      AND estado IN ('pendiente', 'listo')
  `).run(...nuevosRutsInternos);
  if (migResult.changes > 0) {
    console.log(`[MIGRATION] ${migResult.changes} movimientos de socios marcados como interno (Margoth/José/Vanessa)`);
  }
} catch(e) { console.warn('[MIGRATION] Error marcando socios como internos:', e.message); }

// ── RUTs internos excluidos de facturación (transferencias entre empresas propias) ─
// Regla de negocio: nunca facturar ni boletear a los socios/dueños de las empresas.
// MT Inversiones: excluir RUT corporativo + Margoth Sofía Turra Guzmán (17.727.761-4)
// TG Inversiones: excluir RUT corporativo + José Javier Turra Guzmán (18.874.456-7)
// TS Capital:     excluir RUT corporativo + Hernán Ariel Turra Guzmán (16.793.858-2)
// Vanher Capital: excluir RUT corporativo + Vanessa Andrea Soto Castillo (16.869.359-1)
const RUTS_INTERNOS = [
  '778593769', '778856980', '775063432', '779766063', // RUTs corporativos: TG / MT / TS Capital / Vanher Capital
  '167938582', // Hernán Ariel Turra Guzmán (TS Capital)
  '177277614', // Margoth Sofía Turra Guzmán (MT Inversiones)
  '188744567', // José Javier Turra Guzmán (TG Inversiones)
  '168693591'  // Vanessa Andrea Soto Castillo (Vanher Capital)
];

// ── RUTs OTC (plataformas cripto) — NUNCA facturables (política Hernán, oct 2026) ──
// Los abonos desde estas plataformas corresponden a RETIROS PROPIOS (devolución de
// fondos enviados de más a la plataforma), NO a ventas. Aplica a TODAS las empresas.
// ⚠️ BUDA existe como *cliente* en la base de MT (76.415.528-9 "BUDA.C") → el filtro
// debe correr ANTES del matching de clientes; por eso va en el chequeo global.
// OJO: "BUDARE CASH SPA" es un cliente legítimo distinto — el match por nombre usa
// 'BUDACOM' (no 'BUDA') para no confundirlos.
const RUTS_OTC_NO_FACTURABLES = [
  '764155289',  // BUDA.COM SPA (Buda)
  '77638982K',  // KOYWE SPA (Koywe)
  '775542381'   // SKIPO CHILE SPA (Skipo) — RUT 77.554.238-1 verificado en registro CMF
];
const NOMBRES_OTC_NO_FACTURABLES = [
  'BUDACOM',    // "BUDA COM SPA" / "BUDA.COM SPA" normalizado — NO usar 'BUDA' a secas
  'KOYWE',
  'SKIPO'
];
function esRutOtc(rutNorm) {
  return !!rutNorm && RUTS_OTC_NO_FACTURABLES.includes(String(rutNorm).toUpperCase());
}
function esNombreOtc(nombreOrigen) {
  if (!nombreOrigen) return false;
  const norm = String(nombreOrigen).toUpperCase().replace(/[\s.\-]/g, '');
  return NOMBRES_OTC_NO_FACTURABLES.some(frag => norm.includes(frag));
}
try {
  // Marcar interno TODOS los RUTs de la lista RUTS_INTERNOS (no solo 5).
  // Antes faltaban Margoth/José/Vanessa históricos → quedaban facturables.
  const phold = RUTS_INTERNOS.map(() => '?').join(',');
  const stmt = db.prepare(
    `UPDATE movimientos SET estado='interno', updated_at=datetime('now')
     WHERE rut_normalizado IN (${phold})
     AND estado IN ('pendiente','listo')`
  );
  const r = stmt.run(...RUTS_INTERNOS);
  if (r.changes > 0) console.log(`[STARTUP] ${r.changes} movimientos marcados como interno (RUTs internos completos)`);
} catch(e) { console.warn('[STARTUP] Error marcando RUTs internos:', e.message); }

// ── Nombres internos — coincidencia por nombre cuando el RUT no viene en la cartola ─
// Aplica a TS Capital (y cualquier empresa) donde el nombre puede aparecer sin RUT.
const NOMBRES_INTERNOS = [
  'TURRAGUZMAN',    // Hernán Ariel Turra Guzmán — normalizado sin espacios
];

function esNombreInterno(nombreOrigen) {
  if (!nombreOrigen) return false;
  const norm = String(nombreOrigen).toUpperCase().replace(/[\s.\-]/g, '');
  return NOMBRES_INTERNOS.some(frag => norm.includes(frag));
}

// Migración: marcar por nombre además de RUT
try {
  const byName = db.prepare(`
    UPDATE movimientos SET estado='interno', updated_at=datetime('now')
    WHERE estado IN ('pendiente','listo')
      AND UPPER(REPLACE(REPLACE(nombre_origen,' ',''),'.','')) LIKE '%TURRAGUZMAN%'
  `).run();
  if (byName.changes > 0)
    console.log(`[STARTUP] ${byName.changes} movimientos de Hernán Turra marcados como interno (por nombre)`);
} catch(e) { console.warn('[STARTUP] Error marcando Turra Guzmán por nombre:', e.message); }

// ── RUTs excluidos por empresa (representantes legales, socios propios, etc.) ──
// Vanher Capital: excluir RUT propio + representantes legales Vanessa Soto / Hernán Turra
try {
  db.exec(`UPDATE movimientos SET estado='interno', updated_at=datetime('now')
           WHERE empresa_id='vanher-capital'
           AND rut_normalizado IN ('779766063','168693591','167938582')
           AND estado IN ('pendiente','listo')`);
  console.log('[STARTUP] RUTs excluidos Vanher marcados como interno');
} catch(e) { console.warn('[STARTUP] Error marcando RUTs excluidos Vanher:', e.message); }

// ── Migración OTC: Buda / Koywe / Skipo nunca facturables (política oct 2026) ──
// Marca 'interno' cualquier mov pendiente/listo de esos RUTs o nombres, saca de
// lotes NO emitidos los que se hayan colado, y AUDITA si ya existen DTE facturados
// a esas plataformas (esos requieren revisión manual / Nota de Crédito).
try {
  const pholdOtc = RUTS_OTC_NO_FACTURABLES.map(() => '?').join(',');
  const r1 = db.prepare(
    `UPDATE movimientos SET estado='interno', updated_at=datetime('now')
     WHERE UPPER(COALESCE(rut_normalizado,'')) IN (${pholdOtc})
     AND estado IN ('pendiente','listo')`
  ).run(...RUTS_OTC_NO_FACTURABLES);
  const r2 = db.prepare(
    `UPDATE movimientos SET estado='interno', lote_id=NULL, updated_at=datetime('now')
     WHERE UPPER(COALESCE(rut_normalizado,'')) IN (${pholdOtc})
     AND estado IN ('en_lote','error')`
  ).run(...RUTS_OTC_NO_FACTURABLES);
  // Por nombre (glosas sin RUT): BUDACOM / KOYWE / SKIPO — 'BUDA' a secas NO
  // ('BUDARE CASH SPA' es un cliente legitimo distinto).
  const r3 = db.prepare(
    `UPDATE movimientos SET estado='interno', updated_at=datetime('now')
     WHERE estado IN ('pendiente','listo')
     AND (
       REPLACE(REPLACE(REPLACE(UPPER(COALESCE(nombre_origen,'')),' ',''),'.',''),'-','') LIKE '%BUDACOM%'
       OR REPLACE(REPLACE(REPLACE(UPPER(COALESCE(nombre_origen,'')),' ',''),'.',''),'-','') LIKE '%KOYWE%'
       OR REPLACE(REPLACE(REPLACE(UPPER(COALESCE(nombre_origen,'')),' ',''),'.',''),'-','') LIKE '%SKIPO%'
     )`
  ).run();
  const total = r1.changes + r2.changes + r3.changes;
  if (total > 0) console.log(`[OTC] ${total} movimientos Buda/Koywe/Skipo marcados como interno (${r1.changes} pendiente/listo por RUT, ${r2.changes} sacados de lotes, ${r3.changes} por nombre)`);

  // AUDITORIA: DTE ya facturados a plataformas OTC — no se tocan, pero se reportan
  const yaFact = db.prepare(
    `SELECT empresa_id, COUNT(*) n, GROUP_CONCAT(COALESCE(folio_dte,'s/folio')) folios
     FROM movimientos
     WHERE UPPER(COALESCE(rut_normalizado,'')) IN (${pholdOtc}) AND estado='facturado'
     GROUP BY empresa_id`
  ).all(...RUTS_OTC_NO_FACTURABLES);
  for (const f of yaFact) {
    console.warn(`[OTC] ⚠️ ${f.empresa_id}: ${f.n} DTE YA FACTURADOS a RUTs OTC (folios: ${String(f.folios).substring(0,300)}) — revisar y anular con Nota de Credito si corresponde`);
  }
  if (!yaFact.length) console.log('[OTC] ✓ Sin DTE facturados a RUTs de Buda/Koywe/Skipo');
} catch(e) { console.warn('[OTC] Error en migracion OTC:', e.message); }

// ── Cleanup: eliminar intentos fallidos de facturación anteriores al deploy ──
// Resetea movimientos y borra lotes con estado 'error'. Seguro de correr múltiples veces.
try {
  db.transaction(() => {
    // Devolver movimientos de lotes fallidos a estado 'listo'
    db.exec(`UPDATE movimientos SET estado = 'listo', lote_id = NULL, updated_at = datetime('now')
             WHERE lote_id IN (SELECT lote_id FROM lotes_facturacion WHERE estado = 'error')`);
    // Eliminar los lotes con error
    db.exec(`DELETE FROM lotes_facturacion WHERE estado = 'error'`);
  })();
  console.log('[STARTUP] Limpieza de lotes con error completada');
} catch(e) { console.warn('[STARTUP] Error en limpieza de lotes:', e.message); }

// ── Tabla de Notas de Crédito emitidas (anulación de DTE duplicados) ──────────
// Registra cada NC emitida para: (a) trazabilidad y (b) evitar volver a proponer
// anular un folio que YA fue acreditado (la detección de duplicados lo excluye).
try {
  db.exec(`CREATE TABLE IF NOT EXISTS notas_credito (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    empresa_id TEXT NOT NULL,
    nc_batch_id TEXT,          -- agrupa las NC emitidas en un mismo envío
    tipo_ref INTEGER,          -- tipo del DTE original (33/34/39/41)
    folio_ref TEXT,            -- folio del DTE original que se anula
    fch_ref TEXT,              -- fecha del DTE original
    rut TEXT,
    razon_social TEXT,
    monto REAL,
    folio_nc TEXT,             -- folio de la Nota de Crédito emitida
    estado TEXT DEFAULT 'emitida',
    error TEXT,
    created_at TEXT
  )`);
  db.exec('CREATE INDEX IF NOT EXISTS idx_nc_empresa_folioref ON notas_credito(empresa_id, folio_ref)');
  console.log('[STARTUP] Tabla notas_credito lista');
} catch(e) { console.warn('[STARTUP] Error creando tabla notas_credito:', e.message); }

// ── Migration: movs huérfanos con lote_id apuntando a lote inexistente ──
// Caso reportado: usuario eliminó lote y movs quedaron en estado 'en_lote'
// con lote_id de un lote ya borrado de lotes_facturacion. Resetear a 'listo'
// para que vuelvan a aparecer en la sección Facturar. Aplica a TODAS las
// empresas. Idempotente: solo afecta movs cuyo lote_id NO existe en lotes_facturacion
// y que NO están facturados (esos conservan su lote_id por trazabilidad).
try {
  const r = db.prepare(`
    UPDATE movimientos
    SET estado = 'listo', lote_id = NULL, updated_at = datetime('now')
    WHERE lote_id IS NOT NULL AND lote_id != ''
      AND estado IN ('en_lote', 'error')
      AND lote_id NOT IN (SELECT lote_id FROM lotes_facturacion WHERE lote_id IS NOT NULL)
  `).run();
  if (r.changes > 0) {
    console.log(`[STARTUP] ${r.changes} movimientos huérfanos reseteados a 'listo' (lote_id sin lote correspondiente)`);
  }
} catch(e) { console.warn('[STARTUP] Error reset huérfanos:', e.message); }

// ── Re-classify existing movements on startup using empresa config ─────────────
(function reclassifyMovimientos() {
  try {
    const empresas = getAppData('empresas') || {};
    // FIX: excluir 'interno' — antes este SELECT los incluía y el loop de abajo
    // promovía tipo-41 a 'listo', RESUCITANDO a los socios excluidos (caso real:
    // rep legal TS 16.793.858-2 reapareció en Facturar). La migración RUTS_INTERNOS
    // corre ANTES que esto en el startup, así que sin este filtro se deshacía sola.
    const movs = db.prepare("SELECT id, empresa_id, rut_normalizado, nombre_origen, estado, tipo_dte FROM movimientos WHERE estado NOT IN ('facturado','interno')").all();
    if (!movs.length) return;
    const upd = db.prepare("UPDATE movimientos SET tipo_dte=?, estado=?, razon_social=COALESCE(NULLIF(razon_social,''), nombre_origen, razon_social), updated_at=? WHERE id=?");
    const updInterno = db.prepare("UPDATE movimientos SET estado='interno', updated_at=? WHERE id=?");
    const now = nowCL ? nowCL() : new Date().toISOString();
    let fixed = 0;
    db.transaction(() => {
      for (const m of movs) {
        if (!m.rut_normalizado) continue;
        // RUT de socio/empresa propia → forzar 'interno', nunca reclasificar a facturable
        // (chequeo inline con `empresas` ya cargado — evita un SELECT por movimiento)
        const exclEmp = (empresas[m.empresa_id]?.ruts_excluidos) || [];
        if (RUTS_INTERNOS.includes(m.rut_normalizado) || esRutOtc(m.rut_normalizado) || exclEmp.includes(m.rut_normalizado) || esNombreInterno(m.nombre_origen) || esNombreOtc(m.nombre_origen)) {
          updInterno.run(now, m.id);
          continue;
        }
        const empConfig = empresas[m.empresa_id];
        const correcto = resolverTipoDte(m.empresa_id, empConfig, m.rut_normalizado);
        if (m.tipo_dte !== correcto) {
          // Solo promover boletas (41) a 'listo'. Para facturas (34) NO bajar a 'pendiente':
          // si ya tenía datos completos y estaba 'listo', debe seguir disponible para facturar.
          const nuevoEstado = correcto === 41 ? 'listo' : m.estado;
          upd.run(correcto, nuevoEstado, now, m.id);
          fixed++;
        }
      }
    })();
    if (fixed > 0) console.log(`[MIGRATE] Re-clasificados ${fixed} movimientos con tipo_dte incorrecto`);
  } catch(e) { console.error('[MIGRATE] Error en reclassify:', e.message); }
})();

// ── Migration: restaurar movimientos tipo_34 que quedaron en 'pendiente' por bug ─
// El bug anterior bajaba de 'listo' a 'pendiente' al corregir tipo_dte.
// Si un movimiento tipo 34 tiene razon_social + email completos, puede facturarse.
try {
  const restored = db.prepare(`
    UPDATE movimientos
    SET estado = 'listo', updated_at = datetime('now')
    WHERE tipo_dte = 34
      AND estado = 'pendiente'
      AND razon_social IS NOT NULL AND razon_social != ''
      AND email_receptor IS NOT NULL AND email_receptor != ''
  `).run();
  if (restored.changes > 0)
    console.log(`[MIGRATION] Restaurados ${restored.changes} movimientos tipo_34 a estado='listo' (tenían datos completos)`);
} catch(e) { console.warn('[MIGRATION] Error restaurando movimientos tipo_34:', e.message); }

// ── Migration: sacar de lotes NO emitidos cualquier mov con RUT interno ───────
// Complementa la migración RUTS_INTERNOS (que solo cubre pendiente/listo): si un
// socio se coló hasta un lote pendiente/error, sacarlo antes de que se emita.
try {
  const phold2 = RUTS_INTERNOS.map(() => '?').join(',');
  const r2 = db.prepare(
    `UPDATE movimientos SET estado='interno', lote_id=NULL, updated_at=datetime('now')
     WHERE rut_normalizado IN (${phold2}) AND estado IN ('en_lote','error')`
  ).run(...RUTS_INTERNOS);
  if (r2.changes > 0) console.log(`[MIGRATION] ${r2.changes} movs con RUT interno sacados de lotes no emitidos`);
} catch(e) { console.warn('[MIGRATION] Error sacando internos de lotes:', e.message); }

// ── Migration: backfill folio_dte de emisiones Haulmer históricas ─────────────
// El endpoint emitir-haulmer guardaba el folio solo en response_api.resultados
// del lote (no en movimientos.folio_dte). Recuperarlo para los ya facturados.
try {
  const lotesH = db.prepare(`SELECT lote_id, response_api FROM lotes_facturacion WHERE response_api LIKE '%resultados%'`).all();
  let backfilled = 0;
  const updFolio = db.prepare(`UPDATE movimientos SET folio_dte=?, updated_at=datetime('now') WHERE id=? AND (folio_dte IS NULL OR folio_dte='')`);
  for (const l of lotesH) {
    let ra; try { ra = JSON.parse(l.response_api); } catch(e) { continue; }
    for (const r of (ra?.resultados || [])) {
      if (r && r.status === 'emitido' && r.folio != null && r.id) {
        backfilled += updFolio.run(String(r.folio), r.id).changes;
      }
    }
  }
  if (backfilled > 0) console.log(`[MIGRATION] Backfill folio_dte Haulmer: ${backfilled} movimientos actualizados desde response_api de lotes`);
} catch(e) { console.warn('[MIGRATION] Error backfill folios Haulmer:', e.message); }

// ── Seed ─────────────────────────────────────────────────────────────────────
(function seedIfEmpty() {
  if (db.prepare('SELECT value FROM app_data WHERE key = ?').get('users')) return;
  const seedPath = path.join(__dirname, 'seed-data.json');
  if (!fs.existsSync(seedPath)) return;
  const seed = JSON.parse(fs.readFileSync(seedPath, 'utf8'));
  const stmt = db.prepare('INSERT OR REPLACE INTO app_data (key, value) VALUES (?, ?)');
  db.transaction(() => {
    stmt.run('users', JSON.stringify(seed.users));
    stmt.run('empresas', JSON.stringify(seed.empresas));
    stmt.run('config', JSON.stringify(seed.config));
  })();
  console.log('[SEED] Database initialised from seed-data.json');
})();

// ── Migration: asegurar que ts-capital tenga config Haulmer en la BD ──────────
(function ensureHaulmerConfig() {
  try {
    const empresas = getAppData('empresas');
    if (!empresas) return;
    const ts = empresas['ts-capital'];
    if (!ts) {
      // Si ts-capital no existe en BD pero sí en seed, insertarlo
      const seedPath = path.join(__dirname, 'seed-data.json');
      if (fs.existsSync(seedPath)) {
        const seed = JSON.parse(fs.readFileSync(seedPath, 'utf8'));
        if (seed.empresas?.['ts-capital']) {
          empresas['ts-capital'] = seed.empresas['ts-capital'];
          setAppData('empresas', empresas);
          console.log('[MIGRATE] ts-capital insertado desde seed-data.json');
        }
      }
    } else if (!ts.haulmer || !ts.haulmer.api_key || !ts.acteco) {
      // ts-capital existe pero le falta la config Haulmer — restaurar desde seed
      const seedPath = path.join(__dirname, 'seed-data.json');
      if (fs.existsSync(seedPath)) {
        const seed = JSON.parse(fs.readFileSync(seedPath, 'utf8'));
        const seedTs = seed.empresas?.['ts-capital'];
        if (seedTs?.haulmer) {
          ts.haulmer = { ...seedTs.haulmer, ...(ts.haulmer || {}) };
          ts.proveedor_dte = ts.proveedor_dte || seedTs.proveedor_dte || 'haulmer';
          ts.acteco = ts.acteco || seedTs.acteco || 643000;
          empresas['ts-capital'] = ts;
          setAppData('empresas', empresas);
          console.log('[MIGRATE] Restaurada config Haulmer + acteco para ts-capital');
        }
      }
    }
  } catch(e) { console.warn('[MIGRATE] ensureHaulmerConfig error:', e.message); }
})();

// ── Migration: asegurar que vanher-capital esté en la BD con config completa ──
(function ensureVanherCapital() {
  try {
    const empresas = getAppData('empresas');
    if (!empresas) return;
    const seedPath = path.join(__dirname, 'seed-data.json');
    if (!fs.existsSync(seedPath)) return;
    const seed = JSON.parse(fs.readFileSync(seedPath, 'utf8'));
    const seedVH = seed.empresas?.['vanher-capital'];
    if (!seedVH) return;

    if (!empresas['vanher-capital']) {
      // Primera vez: insertar completo
      empresas['vanher-capital'] = seedVH;
      setAppData('empresas', empresas);
      console.log('[MIGRATE] vanher-capital insertada desde seed-data.json');
    } else {
      // Ya existe: sincronizar campos que el admin no debería perder (ruts_excluidos, credenciales SF)
      const vh = empresas['vanher-capital'];
      let changed = false;

      if (!vh.ruts_excluidos || vh.ruts_excluidos.length < 3) {
        vh.ruts_excluidos = seedVH.ruts_excluidos;
        changed = true;
      }
      // Restaurar credenciales SF si faltan
      if (!vh.simplefactura) vh.simplefactura = {};
      const sf = vh.simplefactura;
      const sfSeed = seedVH.simplefactura || {};
      if (!sf.api_token   && sfSeed.api_token)   { sf.api_token = sfSeed.api_token; changed = true; }
      if (!sf.username    && sfSeed.username)    { sf.username  = sfSeed.username;  changed = true; }
      if (!sf.password    && sfSeed.password)    { sf.password  = sfSeed.password;  changed = true; }
      if (!sf.rut_emisor  && sfSeed.rut_emisor)  { sf.rut_emisor = sfSeed.rut_emisor; changed = true; }
      if (!sf.rut_emisor_sf && sfSeed.rut_emisor_sf) { sf.rut_emisor_sf = sfSeed.rut_emisor_sf; changed = true; }
      if (!sf.nombre_sucursal) { sf.nombre_sucursal = sfSeed.nombre_sucursal || 'Casa Matriz'; changed = true; }

      // Asegurar proveedor_dte = 'simplefactura' (Vanher usa SF, no Haulmer)
      if (vh.proveedor_dte !== 'simplefactura' && (seedVH.proveedor_dte === 'simplefactura' || !seedVH.proveedor_dte)) {
        vh.proveedor_dte = 'simplefactura';
        changed = true;
      }

      if (changed) {
        vh.simplefactura = sf;
        empresas['vanher-capital'] = vh;
        setAppData('empresas', empresas);
        console.log('[MIGRATE] Credenciales y config Vanher actualizadas en BD');
      }
    }
  } catch(e) { console.warn('[MIGRATE] ensureVanherCapital error:', e.message); }
})();

// ── Password migration: actualizar credenciales y renombrar hturra→admin ─────
(function migratePasswords() {
  try {
    const users = getAppData('users');
    if (!users) return;
    let changed = false;
    // Revertir admin → hturra si se renombró por error
    if (users.admin && !users.hturra) {
      users.hturra = { ...users.admin };
      delete users.admin;
      changed = true;
      console.log('[MIGRATE] Revertido usuario admin → hturra');
    }
    // Actualizar hashes de contraseñas
    const newHashes = {
      hturra:    '1a36e3204acafe38cf3ef45f0bfdae04d527e1ab2f503d574ad33f0c7d3243dc',
      dbravo:    'f1715b8db3bd44bbae81666c6fa794ed0ea93390536a4724c2695bb7b452fe69',
      strujillo: 'ff54329f276f7364be2e3d36a7c13bac328b13a43be274db933cb56985c3954d'
    };
    for (const [uname, hash] of Object.entries(newHashes)) {
      if (users[uname] && users[uname].passHash !== hash) {
        users[uname].passHash = hash;
        changed = true;
        console.log(`[MIGRATE] Contraseña actualizada para ${uname}`);
      }
    }
    if (changed) {
      db.prepare('INSERT OR REPLACE INTO app_data (key, value) VALUES (?, ?)').run('users', JSON.stringify(users));
    }
  } catch(e) { console.error('[MIGRATE] Error en migratePasswords:', e.message); }
})();

// ── Helpers ──────────────────────────────────────────────────────────────────
app.use(express.json({ limit: '50mb' }));
app.use(express.static(path.join(__dirname, 'public'), {
  setHeaders: (res, filePath) => {
    // HTML nunca se cachea (evita que UI vieja persista tras deploy).
    // Assets estáticos (PNG, ICO, etc.) sí, con revalidación corta.
    if (filePath.endsWith('.html')) {
      res.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate');
      res.setHeader('Pragma', 'no-cache');
      res.setHeader('Expires', '0');
    } else {
      res.setHeader('Cache-Control', 'public, max-age=300');
    }
  }
}));

function sha256(str) { return crypto.createHash('sha256').update(str).digest('hex'); }

function nowCL() {
  return new Date().toLocaleString('es-CL', {
    timeZone: 'America/Santiago',
    day: '2-digit', month: '2-digit', year: 'numeric',
    hour: '2-digit', minute: '2-digit', second: '2-digit'
  });
}

function todayCL() {
  return new Date().toLocaleDateString('es-CL', {
    timeZone: 'America/Santiago', year: 'numeric', month: '2-digit', day: '2-digit'
  }).split('-').reverse().join('-');
}

function getAppData(key) {
  const row = db.prepare('SELECT value FROM app_data WHERE key = ?').get(key);
  return row ? JSON.parse(row.value) : {};
}

function setAppData(key, value) {
  db.prepare('INSERT OR REPLACE INTO app_data (key, value) VALUES (?, ?)').run(key, JSON.stringify(value));
}

function requireAuth(req, res, next) {
  // Aceptar token desde header Authorization o desde query param ?token=
  // El query param es necesario para window.open() (descargas CSV en nueva pestaña)
  const h = req.headers.authorization;
  const raw = h?.startsWith('Bearer ') ? h.slice(7) : (req.query.token || null);
  if (!raw) return res.status(401).json({ error: 'No token' });
  try {
    req.user = jwt.verify(raw, JWT_SECRET);
    next();
  } catch { res.status(401).json({ error: 'Token inválido o expirado' }); }
}

function requireAdmin(req, res, next) {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo administradores' });
  next();
}

function filterByEmpresa(req) {
  if (req.user.role === 'admin') return req.query.empresa_id || null;
  return req.user.empresa;
}

// Empresas cuya facturación está restringida a rol admin
const EMPRESAS_SOLO_ADMIN = ['vanher-capital'];

// Devuelve true y responde 403 si el usuario no tiene permiso para facturar esa empresa
function checkEmpresaAdminOnly(req, res, empresaId) {
  if (EMPRESAS_SOLO_ADMIN.includes(empresaId) && req.user.role !== 'admin') {
    res.status(403).json({ error: 'Solo el administrador puede facturar esta empresa' });
    return true;
  }
  return false;
}

// Devuelve true si el RUT está excluido de facturación para una empresa específica
// Combina los globales (RUTS_INTERNOS + plataformas OTC) con los excluidos por config de empresa
function esRutExcluido(rutNorm, empresaId) {
  if (rutNorm && RUTS_INTERNOS.includes(rutNorm)) return true;
  if (esRutOtc(rutNorm)) return true;
  const empConf = getAppData('empresas')?.[empresaId] || {};
  const excluidos = empConf.ruts_excluidos || [];
  if (rutNorm && excluidos.includes(rutNorm)) return true;
  return false;
}

// Devuelve true si el movimiento debe excluirse por nombre (cuando RUT no disponible)
function esMovimientoInterno(rutNorm, nombreOrigen, empresaId) {
  if (esRutExcluido(rutNorm, empresaId)) return true;
  if (esNombreInterno(nombreOrigen)) return true;
  if (esNombreOtc(nombreOrigen)) return true;
  return false;
}

// ── Detección de "nombre destinatario" en cartola BCI/Banco Chile ────────────
// Aplica a TODAS las empresas que usen BCI. Caso: BCI-Tbanc (red interna BCI)
// pone en la columna "Nombre Destino/Origen" el nombre del DESTINATARIO
// (= nuestra empresa receptora), no del emisor real. Resultado: si copiamos
// ese nombre como razon_social, el cliente externo queda registrado con
// nuestro propio nombre. Esta función normaliza ambos strings (sin acentos,
// sin sufijos societarios, solo alfanumérico) y detecta si coinciden.
function normalizeNombreEmpresa(s) {
  if (!s) return '';
  return String(s)
    .toUpperCase()
    .normalize('NFD').replace(/[̀-ͯ]/g, '') // quita acentos
    .replace(/\b(SPA|S\.?A\.?|LTDA|LIMITADA|CIA|EIRL|INVERSIONES|CAPITAL)\b/g, ' ')
    .replace(/[^A-Z0-9]/g, '');
}
function nombreCoincideConEmpresa(empresaConfig, nombreCartola) {
  if (!empresaConfig?.nombre || !nombreCartola) return false;
  const a = normalizeNombreEmpresa(empresaConfig.nombre);
  const b = normalizeNombreEmpresa(nombreCartola);
  if (!a || !b) return false;
  // Núcleo corto (≤3 chars) → match exacto. Si quitamos sufijos y queda muy poco
  // (ej. "TS" vs "TS"), aceptamos solo igualdad estricta para evitar falsos positivos.
  if (a.length <= 3 || b.length <= 3) return a === b;
  return a === b || a.includes(b) || b.includes(a);
}

function normalizeRut(rut) {
  if (!rut) return '';
  return String(rut).replace(/[.\-\s]/g, '').toUpperCase();
}

// Valida dígito verificador chileno (módulo 11). Acepta RUT en cualquier formato.
// Útil para descartar "RUTs" extraídos del fallback regex de glosa que en realidad
// son números de factura/referencia que casualmente tienen 7-9 dígitos + char final.
function validarDvRut(rut) {
  const clean = normalizeRut(rut);
  if (clean.length < 2) return false;
  const cuerpo = clean.slice(0, -1);
  const dv = clean.slice(-1);
  if (!/^\d+$/.test(cuerpo)) return false;
  let suma = 0, mult = 2;
  for (let i = cuerpo.length - 1; i >= 0; i--) {
    suma += parseInt(cuerpo[i]) * mult;
    mult = mult === 7 ? 2 : mult + 1;
  }
  const resto = 11 - (suma % 11);
  const dvCalc = resto === 11 ? '0' : resto === 10 ? 'K' : String(resto);
  return dv === dvCalc;
}

function formatRut(rut) {
  const clean = normalizeRut(rut);
  if (clean.length < 2) return rut;
  const body = clean.slice(0, -1);
  const dv = clean.slice(-1);
  const formatted = body.replace(/\B(?=(\d{3})+(?!\d))/g, '.');
  return formatted + '-' + dv;
}

function generateLoteId(empresaId) {
  const ts = Date.now().toString(36);
  const rnd = Math.random().toString(36).slice(2, 6);
  return `${empresaId}-${ts}-${rnd}`;
}

// Devuelve la fecha más reciente de un array de movimientos, formateada DD-MM-YYYY
function maxFechaLote(movs) {
  let max = null;
  for (const m of movs) {
    if (!m.fecha) continue;
    const f = String(m.fecha).trim();
    let d, match;
    if ((match = f.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})/)))
      d = new Date(`${match[3]}-${match[2].padStart(2,'0')}-${match[1].padStart(2,'0')}`);
    else if ((match = f.match(/^(\d{4})-(\d{2})-(\d{2})/)))
      d = new Date(`${match[1]}-${match[2]}-${match[3]}`);
    else if ((match = f.match(/^(\d{2})-(\d{2})-(\d{4})/)))
      d = new Date(`${match[3]}-${match[2]}-${match[1]}`);
    if (d && !isNaN(d.getTime()) && (!max || d > max)) max = d;
  }
  if (!max) return '';
  const dd = String(max.getDate()).padStart(2, '0');
  const mm = String(max.getMonth() + 1).padStart(2, '0');
  return `${dd}-${mm}-${max.getFullYear()}`;
}

// ── Auth Routes ──────────────────────────────────────────────────────────────
app.post('/api/auth/login', (req, res) => {
  const { username, password } = req.body;
  if (!username || !password) return res.status(400).json({ error: 'Faltan credenciales' });

  const users = getAppData('users');
  const user = users[username.toLowerCase()];
  if (!user) return res.status(401).json({ error: 'Credenciales inválidas' });

  const hash = sha256(password);
  if (hash !== user.passHash) return res.status(401).json({ error: 'Credenciales inválidas' });

  const payload = { username: username.toLowerCase(), role: user.role, empresa: user.empresa };
  const token = jwt.sign(payload, JWT_SECRET, { expiresIn: '4h' });

  const empresas = getAppData('empresas');
  const config = getAppData('config');

  res.json({
    token,
    user: { ...payload, nombre: user.nombre, initials: user.initials },
    empresas,
    config
  });
});

// ── Notification routes ──────────────────────────────────────────────────────
app.post('/api/notifications/login', requireAuth, (req, res) => {
  const { displayName } = req.body;
  db.prepare('INSERT INTO login_logs (username, display_name, empresa, timestamp_cl) VALUES (?,?,?,?)')
    .run(req.user.username, displayName || req.user.nombre, req.user.empresa, nowCL());
  res.json({ ok: true });
});

app.get('/api/notifications', requireAuth, requireAdmin, (req, res) => {
  const logs = db.prepare('SELECT * FROM login_logs ORDER BY id DESC LIMIT 100').all();
  const unread = db.prepare('SELECT COUNT(*) AS cnt FROM login_logs WHERE read_by_admin = 0').get().cnt;
  res.json({ logs, unread });
});

app.put('/api/notifications/read', requireAuth, requireAdmin, (req, res) => {
  db.prepare('UPDATE login_logs SET read_by_admin = 1 WHERE read_by_admin = 0').run();
  res.json({ ok: true });
});

// ── Data routes (app_data CRUD) ──────────────────────────────────────────────
app.get('/api/data', requireAuth, (req, res) => {
  const empresas = getAppData('empresas');
  const config = getAppData('config');
  if (req.user.role === 'admin') {
    const users = getAppData('users');
    return res.json({ users, empresas, config });
  }
  const myEmpresa = empresas[req.user.empresa] || null;
  res.json({ empresa: myEmpresa, empresaId: req.user.empresa, config });
});

app.put('/api/data', requireAuth, requireAdmin, (req, res) => {
  const { users, empresas, config } = req.body;
  db.transaction(() => {
    if (users) setAppData('users', users);
    if (empresas) setAppData('empresas', empresas);
    if (config) setAppData('config', config);
  })();
  res.json({ ok: true });
});

// ── Users management ─────────────────────────────────────────────────────────
app.get('/api/users', requireAuth, requireAdmin, (req, res) => {
  res.json(getAppData('users'));
});

app.put('/api/users', requireAuth, requireAdmin, (req, res) => {
  setAppData('users', req.body);
  res.json({ ok: true });
});

// ── Clientes (base de datos tributaria) ──────────────────────────────────────
app.get('/api/clientes', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  let rows;
  if (empresaId) {
    rows = db.prepare('SELECT * FROM clientes WHERE empresa_id = ? ORDER BY razon_social').all(empresaId);
  } else {
    rows = db.prepare('SELECT * FROM clientes ORDER BY empresa_id, razon_social').all();
  }
  res.json(rows);
});

// ¿Es un correo genérico de facturación de alguna de las empresas (facturas@*)?
// Se usa para que un genérico NUNCA quede marcado como email manual ni bloquee
// el reemplazo por el correo real que venga en el import de contactos.
function esEmailGenericoEmpresas(emailLower) {
  if (!emailLower) return false;
  try {
    const empresas = getAppData('empresas') || {};
    for (const e of Object.values(empresas)) {
      const g = String(e?.email_facturacion || '').trim().toLowerCase();
      if (g && g === emailLower) return true;
    }
  } catch (err) { /* conservador: no genérico */ }
  return false;
}

app.post('/api/clientes', requireAuth, (req, res) => {
  const c = req.body;
  const empresaId = req.user.role === 'admin' ? c.empresa_id : req.user.empresa;
  const now = nowCL();
  const rutNorm = normalizeRut(c.rut);
  // tipo_dte_forzado: NULL = según regla por RUT; válidos 33/34/39/41
  const tipoForzado = TIPOS_DTE_VALIDOS_FORZADO.includes(parseInt(c.tipo_dte_forzado)) ? parseInt(c.tipo_dte_forzado) : null;
  // Cliente creado a mano en el portal: si trae email, es un email MANUAL (prevalece sobre imports)
  // Un correo GENÉRICO (facturas@* de cualquier empresa) nunca se marca manual:
  // no es una corrección que proteger y el import debe poder reemplazarlo.
  const emailPostClean = String(c.email || '').trim().toLowerCase();
  const emailManualPost = (emailPostClean && !esEmailGenericoEmpresas(emailPostClean)) ? 1 : 0;
  const result = db.prepare(`
    INSERT INTO clientes (empresa_id, tipo, rut, rut_normalizado, razon_social, giro, direccion, comuna, ciudad, nombre, email, telefono, representante_legal, rut_representante, tipo_dte_forzado, email_manual, created_at, updated_at)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `).run(empresaId, c.tipo || 'empresa', c.rut, rutNorm, c.razon_social, c.giro, c.direccion, c.comuna, c.ciudad, c.nombre, c.email, c.telefono, c.representante_legal, c.rut_representante, tipoForzado, emailManualPost, now, now);
  res.json({ ok: true, id: result.lastInsertRowid });
});

app.put('/api/clientes/:id', requireAuth, (req, res) => {
  const c = req.body;
  const now = nowCL();
  const rutNorm = normalizeRut(c.rut);
  let movsSincronizados = 0;

  // Permiso: empresa sólo puede editar clientes de su propia empresa
  const target = db.prepare('SELECT empresa_id, email, email_manual FROM clientes WHERE id = ?').get(req.params.id);
  if (!target) return res.status(404).json({ error: 'Cliente no encontrado' });
  if (req.user.role !== 'admin' && target.empresa_id !== req.user.empresa) {
    return res.status(403).json({ error: 'Sin permiso para editar este cliente' });
  }

  db.transaction(() => {
    // Actualizar datos del cliente
    const tipoForzadoPut = TIPOS_DTE_VALIDOS_FORZADO.includes(parseInt(c.tipo_dte_forzado)) ? parseInt(c.tipo_dte_forzado) : null;
    // email_manual: marcar 1 solo si el operador CAMBIÓ el email (no por re-guardar el mismo);
    // si lo deja vacío, se limpia el flag; si no lo tocó, se conserva lo que había.
    const emailNuevoPut = String(c.email || '').trim();
    const emailPrevioPut = String(target.email || '').trim();
    const emailManualPut = (!emailNuevoPut || esEmailGenericoEmpresas(emailNuevoPut.toLowerCase())) ? 0
      : (emailNuevoPut.toLowerCase() !== emailPrevioPut.toLowerCase() ? 1 : (target.email_manual || 0));
    db.prepare(`
      UPDATE clientes SET tipo=?, rut=?, rut_normalizado=?, razon_social=?, giro=?, direccion=?, comuna=?, ciudad=?, nombre=?, email=?, telefono=?, representante_legal=?, rut_representante=?, tipo_dte_forzado=?, email_manual=?, updated_at=?
      WHERE id=?
    `).run(c.tipo, c.rut, rutNorm, c.razon_social, c.giro, c.direccion, c.comuna, c.ciudad, c.nombre, c.email, c.telefono, c.representante_legal, c.rut_representante, tipoForzadoPut, emailManualPut, now, req.params.id);
    // Sincronizar tipo_dte en movs AÚN NO facturados ni en lote del mismo RUT
    // (pendiente/listo solamente — no toca facturados ni lotes existentes)
    if (rutNorm) {
      const tipoResuelto = tipoForzadoPut != null
        ? tipoForzadoPut
        : getTipoDte(rutNorm, getAppData('empresas')?.[target.empresa_id]);
      const rT = db.prepare(`UPDATE movimientos SET tipo_dte = ?, updated_at = ?
        WHERE empresa_id = ? AND rut_normalizado = ? AND estado IN ('pendiente','listo') AND COALESCE(tipo_dte,0) != ?`)
        .run(tipoResuelto, now, target.empresa_id, rutNorm, tipoResuelto);
      if (rT.changes > 0) console.log(`[TIPO DTE FORZADO] Cliente ${req.params.id} (${rutNorm}): ${rT.changes} movs pendiente/listo → tipo ${tipoResuelto}`);
    }

    // Propagar datos del cliente a movimientos no facturados del mismo RUT en esta empresa.
    // razon_social/giro/direccion/comuna/ciudad: cliente es source of truth → sobreescribir
    // email_receptor: sólo si está vacío (preservar override per-mov)
    if (rutNorm) {
      // Para personas, usar nombre si razon_social vacío
      const nombreParaMov = (c.razon_social && c.razon_social.trim()) ? c.razon_social : (c.nombre || '');
      const r1 = db.prepare(`
        UPDATE movimientos
        SET razon_social = ?,
            giro      = COALESCE(NULLIF(?, ''), giro),
            direccion = COALESCE(NULLIF(?, ''), direccion),
            comuna    = COALESCE(NULLIF(?, ''), comuna),
            ciudad    = COALESCE(NULLIF(?, ''), ciudad),
            updated_at = ?
        WHERE empresa_id = ? AND rut_normalizado = ? AND estado IN ('pendiente','listo','en_lote','error')
      `).run(nombreParaMov, c.giro || '', c.direccion || '', c.comuna || '', c.ciudad || '', now, target.empresa_id, rutNorm);
      movsSincronizados = r1.changes;

      // Email sólo si vacío (preservar override) y si tenemos uno
      if (c.email && c.email.trim()) {
        const r2 = db.prepare(`
          UPDATE movimientos
          SET email_receptor = ?, updated_at = ?
          WHERE empresa_id = ? AND rut_normalizado = ? AND estado IN ('pendiente','listo','en_lote') AND (email_receptor IS NULL OR email_receptor = '')
        `).run(c.email.trim(), now, target.empresa_id, rutNorm);
        console.log(`[CLIENTES PUT] Email sincronizado en ${r2.changes} movimientos para RUT ${rutNorm}`);
      }
      console.log(`[CLIENTES PUT] id=${req.params.id} rut=${rutNorm} → ${movsSincronizados} movs (razón/giro/dir) sincronizados`);
    }
  })();

  res.json({ ok: true, movimientos_sincronizados: movsSincronizados });
});

// Edicion rapida: solo email, telefono, giro. Sincroniza email en movs
// pendientes/listos del mismo RUT. Permite role 'empresa' editar SU empresa.
app.patch('/api/clientes/:id/contacto', requireAuth, (req, res) => {
  const id = req.params.id;
  const { email = '', telefono = '', giro = '' } = req.body || {};
  const now = nowCL();

  const cliente = db.prepare('SELECT id, empresa_id, rut_normalizado, email, email_manual FROM clientes WHERE id = ?').get(id);
  if (!cliente) return res.status(404).json({ error: 'Cliente no encontrado' });
  if (req.user.role !== 'admin' && cliente.empresa_id !== req.user.empresa) {
    return res.status(403).json({ error: 'Sin permiso para editar este cliente' });
  }

  const emailClean = String(email).trim();
  let movsSync = 0;

  db.transaction(() => {
    // Si el operador puso un email distinto al genérico, desmarcar email_provisional
    const empresas = getAppData('empresas') || {};
    const emailGenerico = (empresas[cliente.empresa_id]?.email_facturacion || '').trim().toLowerCase();
    const esGenerico = emailClean.toLowerCase() === emailGenerico;
    const newProvisional = (emailClean && !esGenerico) ? 0 : (emailClean ? 1 : 0);

    // email_manual: la edición rápida es tipeo humano → si cambió el email, marcar manual;
    // vacío limpia el flag; sin cambio conserva el estado previo.
    const emailManualPatch = (!emailClean || esEmailGenericoEmpresas(emailClean.toLowerCase())) ? 0
      : (emailClean.toLowerCase() !== String(cliente.email || '').trim().toLowerCase() ? 1 : (cliente.email_manual || 0));
    db.prepare('UPDATE clientes SET email=?, telefono=?, giro=?, email_provisional=?, email_manual=?, updated_at=? WHERE id=?')
      .run(emailClean, String(telefono).trim(), String(giro).trim(), newProvisional, emailManualPatch, now, id);

    // Si hay email, sincronizar en movs pendientes/listos/en_lote del mismo RUT en esta empresa
    // y propagar también el flag email_provisional (si email es real, desmarcar)
    if (emailClean && cliente.rut_normalizado) {
      const r = db.prepare(`
        UPDATE movimientos SET email_receptor=?, email_provisional=?, updated_at=?
        WHERE empresa_id=? AND rut_normalizado=? AND estado IN ('pendiente','listo','en_lote')
      `).run(emailClean, newProvisional, now, cliente.empresa_id, cliente.rut_normalizado);
      movsSync = r.changes;
    }
  })();

  console.log(`[CLIENTES PATCH] id=${id} email=${emailClean} → ${movsSync} movs sincronizados`);
  res.json({ ok: true, movimientos_sincronizados: movsSync });
});

app.delete('/api/clientes/:id', requireAuth, requireAdmin, (req, res) => {
  db.prepare('DELETE FROM clientes WHERE id = ?').run(req.params.id);
  res.json({ ok: true });
});

// ── Email rápido: asignar email a un cliente por RUT (y sincronizar movimientos) ──
// Uso desde Binance: el operador copia el email del chat y lo asigna al RUT del cliente
app.post('/api/clientes/email-rapido', requireAuth, (req, res) => {
  const { rut, email } = req.body;
  if (!rut || !email) return res.status(400).json({ error: 'RUT y email son requeridos' });
  const rutNorm = normalizeRut(rut);
  const empresaId = filterByEmpresa(req);
  const now = nowCL();

  let clienteId = null;
  let accion = 'no_encontrado';
  let movsSincronizados = 0;

  db.transaction(() => {
    // Buscar cliente existente
    const cliente = empresaId
      ? db.prepare('SELECT * FROM clientes WHERE rut_normalizado = ? AND empresa_id = ?').get(rutNorm, empresaId)
      : db.prepare('SELECT * FROM clientes WHERE rut_normalizado = ?').get(rutNorm);

    if (cliente) {
      // Actualizar email del cliente existente (email-rápido = tipeo humano → manual,
      // salvo que sea un correo genérico facturas@*)
      const manualRapido = esEmailGenericoEmpresas(String(email).trim().toLowerCase()) ? 0 : 1;
      db.prepare('UPDATE clientes SET email = ?, email_manual = ?, updated_at = ? WHERE id = ?').run(email, manualRapido, now, cliente.id);
      clienteId = cliente.id;
      accion = 'actualizado';
    } else {
      // Crear cliente mínimo si no existe (se completará luego)
      const result = db.prepare(`
        INSERT INTO clientes (empresa_id, tipo, rut, rut_normalizado, email, email_manual, created_at, updated_at)
        VALUES (?, 'empresa', ?, ?, ?, 1, ?, ?)
      `).run(empresaId || 'mt', rut, rutNorm, email, now, now);
      clienteId = result.lastInsertRowid;
      accion = 'creado';
    }

    // Sincronizar email en todos los movimientos de ese RUT que estén pendientes/listos
    const empQuery = empresaId ? ' AND empresa_id = ?' : '';
    const empParams = empresaId ? [email, now, rutNorm, empresaId] : [email, now, rutNorm];
    const synced = db.prepare(`
      UPDATE movimientos
      SET email_receptor = ?, updated_at = ?
      WHERE rut_normalizado = ? AND estado IN ('pendiente', 'listo') ${empQuery}
    `).run(...empParams);
    movsSincronizados = synced.changes;
  })();

  console.log(`[EMAIL-RAPIDO] RUT ${rutNorm} → ${email} (${accion}) | ${movsSincronizados} movs sincronizados`);
  res.json({ ok: true, accion, clienteId, movsSincronizados });
});

// Bulk import clientes from uploaded Excel data
app.post('/api/clientes/import', requireAuth, (req, res) => {
  const { empresa_id, clientes: clientesList } = req.body;
  const empresaId = req.user.role === 'admin' ? empresa_id : req.user.empresa;
  const now = nowCL();
  let imported = 0, skipped = 0;

  const insertStmt = db.prepare(`
    INSERT OR IGNORE INTO clientes (empresa_id, tipo, rut, rut_normalizado, razon_social, giro, direccion, comuna, ciudad, nombre, email, telefono, representante_legal, rut_representante, created_at, updated_at)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `);

  const checkStmt = db.prepare('SELECT id FROM clientes WHERE rut_normalizado = ? AND empresa_id = ?');

  db.transaction(() => {
    for (const c of clientesList) {
      const rutNorm = normalizeRut(c.rut);
      if (!rutNorm) { skipped++; continue; }
      const exists = checkStmt.get(rutNorm, empresaId);
      if (exists) { skipped++; continue; }
      insertStmt.run(empresaId, c.tipo || 'empresa', c.rut, rutNorm, c.razon_social, c.giro, c.direccion, c.comuna, c.ciudad, c.nombre, c.email, c.telefono, c.representante_legal, c.rut_representante, now, now);
      imported++;
    }
  })();

  res.json({ ok: true, imported, skipped });
});

// Helper import-emails: limpiar un email que viene sucio del archivo.
// Casos reales (export contactos dic-2026): "a@x.cl / b@y.cl" (dos correos),
// "Inversiones JL.chile@gmail.com" (texto con espacios antes del correo).
// Retorna el primer email válido encontrado, o '' si no hay ninguno.
function limpiarEmailImport(raw) {
  const e = String(raw || '').trim();
  if (!e) return '';
  const partes = e.split(/[\/;,]+/).map(x => x.trim()).filter(Boolean);
  for (const p of partes) {
    const tokens = p.split(/\s+/).filter(t => t.includes('@'));
    const cand = (tokens.length ? tokens[tokens.length - 1] : p).replace(/^<|>$/g, '');
    if (/^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(cand)) return cand;
  }
  return '';
}

// Importar emails masivos desde Excel con propagación a RUT asociado.
// Política (dic 2026): el email del archivo actualiza la BD, EXCEPTO cuando el
// email del cliente fue ingresado/corregido A MANO en el portal (email_manual=1):
// lo manual siempre prevalece sobre el archivo. Sí pisa correos genéricos o
// importados anteriores. Si el cliente principal o el asociado no existen, los
// crea con datos básicos. Sincroniza email_receptor en movimientos
// pendientes/listos/en_lote del mismo RUT (limpiando email_provisional).
app.post('/api/clientes/import-emails', requireAuth, requireAdmin, (req, res) => {
  const filas = req.body?.filas || [];
  if (!Array.isArray(filas) || filas.length === 0) {
    return res.status(400).json({ error: 'filas requerido (array no vacío)' });
  }

  const now = nowCL();
  const stats = {
    total: filas.length,
    principal_actualizado: 0,
    principal_creado: 0,
    principal_sin_cambio: 0,
    principal_protegido_manual: 0,
    asociado_actualizado: 0,
    asociado_creado: 0,
    asociado_sin_cambio: 0,
    asociado_protegido_manual: 0,
    empresa_desconocida: 0,
    movs_sincronizados: 0,
    errores: []
  };
  const MAX_ERRORES = 200;
  const pushError = (obj) => { if (stats.errores.length < MAX_ERRORES) stats.errores.push(obj); };
  // Empresas válidas del portal: filas con otra empresa (p.ej. mz-inversiones del
  // export global) se reportan y se omiten — antes creaban clientes huérfanos.
  const empresasValidas = new Set(Object.keys(getAppData('empresas') || {}));

  const findCliente = db.prepare('SELECT id, email, email_manual FROM clientes WHERE empresa_id=? AND rut_normalizado=?');
  const updateEmail = db.prepare('UPDATE clientes SET email=?, email_provisional=0, email_manual=0, updated_at=? WHERE id=?');
  const insertCliente = db.prepare(`
    INSERT INTO clientes (empresa_id, tipo, rut, rut_normalizado, razon_social, giro, direccion, comuna, ciudad, nombre, email, telefono, representante_legal, rut_representante, created_at, updated_at)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `);
  const syncMovs = db.prepare(`
    UPDATE movimientos
    SET email_receptor = ?, email_provisional = 0, updated_at = ?
    WHERE empresa_id = ? AND rut_normalizado = ? AND estado IN ('pendiente','listo','en_lote')
  `);

  // Helper: aplicar email a un (empresa, rut) — UPDATE si existe, INSERT si no
  const aplicar = (empresaId, rutFmt, nombreFallback, email, tipo, fila) => {
    const rutNorm = normalizeRut(rutFmt);
    if (!rutNorm || !email || !empresaId) return null;

    const existing = findCliente.get(empresaId, rutNorm);
    if (existing) {
      const emailActual = (existing.email || '').trim();
      const emailNuevo = email.trim();
      if (emailActual.toLowerCase() === emailNuevo.toLowerCase()) {
        return 'sin_cambio';
      }
      // Email ingresado a mano en el portal → prevalece sobre el archivo.
      // (Solo si efectivamente hay un email guardado; un manual vacío no protege
      // nada, y un GENÉRICO facturas@* tampoco — aunque haya quedado marcado
      // manual por datos históricos, el correo real del archivo debe entrar.)
      if (existing.email_manual && emailActual && !esEmailGenericoEmpresas(emailActual.toLowerCase())) {
        return 'protegido_manual';
      }
      updateEmail.run(emailNuevo, now, existing.id);
      // Sincronizar también en movimientos
      const sync = syncMovs.run(emailNuevo, now, empresaId, rutNorm);
      stats.movs_sincronizados += sync.changes;
      return 'actualizado';
    } else {
      // No existe: crear cliente nuevo con datos básicos del Excel
      // tipo: normalizar a 'empresa'/'persona' (el export trae 'Empresa' con mayúscula)
      const tipoNorm = String(tipo || '').trim().toLowerCase();
      const tipoFinal = (tipoNorm === 'empresa' || tipoNorm === 'persona')
        ? tipoNorm
        : (parseInt(rutNorm.slice(0,-1)) >= 50000000 ? 'empresa' : 'persona');
      insertCliente.run(
        empresaId, tipoFinal,
        rutFmt, rutNorm,
        nombreFallback || '', '', '', '', '',
        nombreFallback || '', email.trim(), '', '', '',
        now, now
      );
      // Sincronizar también en movimientos
      const sync = syncMovs.run(email.trim(), now, empresaId, rutNorm);
      stats.movs_sincronizados += sync.changes;
      return 'creado';
    }
  };

  db.transaction(() => {
    for (let i = 0; i < filas.length; i++) {
      const f = filas[i] || {};
      try {
        const empresaId = String(f.empresa_id || '').trim();
        const rut = String(f.rut || '').trim();
        const nombre = String(f.nombre || '').trim();
        const emailRaw = String(f.email || '').trim();
        const asociadoRut = String(f.asociado_rut || '').trim();
        const asociadoNom = String(f.asociado_nombre || '').trim();
        const tipo = String(f.tipo || '').trim() || null;

        if (!empresaId || !rut || !emailRaw) {
          pushError({ fila: i + 2, error: 'empresa_id/rut/email vacío' });
          continue;
        }
        // Empresa que no existe en este portal (p.ej. mz-inversiones del export global) → omitir
        if (!empresasValidas.has(empresaId)) {
          stats.empresa_desconocida++;
          pushError({ fila: i + 2, error: `empresa desconocida en el portal: ${empresaId} (rut=${rut})` });
          continue;
        }
        // Limpiar email sucio ("a@x / b@y", texto con espacios, etc.)
        const email = limpiarEmailImport(emailRaw);
        if (!email) {
          pushError({ fila: i + 2, error: `email inválido: "${emailRaw.substring(0, 60)}" (rut=${rut})` });
          continue;
        }

        // 1. Cliente principal
        const r1 = aplicar(empresaId, rut, nombre, email, tipo, f);
        if (r1 === 'actualizado')   stats.principal_actualizado++;
        else if (r1 === 'creado')   stats.principal_creado++;
        else if (r1 === 'sin_cambio') stats.principal_sin_cambio++;
        else if (r1 === 'protegido_manual') stats.principal_protegido_manual++;
        else if (r1 === null) pushError({ fila: i + 2, error: `RUT inválido o vacío (rut=${rut}, empresa=${empresaId})` });

        // 2. Cliente asociado (mismo email)
        if (asociadoRut) {
          const r2 = aplicar(empresaId, asociadoRut, asociadoNom, email, null, f);
          if (r2 === 'actualizado')   stats.asociado_actualizado++;
          else if (r2 === 'creado')   stats.asociado_creado++;
          else if (r2 === 'sin_cambio') stats.asociado_sin_cambio++;
          else if (r2 === 'protegido_manual') stats.asociado_protegido_manual++;
        }
      } catch(e) {
        pushError({ fila: i + 2, error: e.message });
      }
    }
  })();

  console.log(`[IMPORT-EMAILS] ${JSON.stringify(stats)}`);
  res.json({ ok: true, stats });
});

// Search client by RUT
app.get('/api/clientes/buscar/:rut', requireAuth, (req, res) => {
  const rutNorm = normalizeRut(req.params.rut);
  const empresaId = filterByEmpresa(req);
  let row;
  if (empresaId) {
    row = db.prepare('SELECT * FROM clientes WHERE rut_normalizado = ? AND empresa_id = ?').get(rutNorm, empresaId);
  } else {
    row = db.prepare('SELECT * FROM clientes WHERE rut_normalizado = ?').get(rutNorm);
  }
  res.json(row || null);
});

// ── Movimientos (transferencias de cartola) ──────────────────────────────────
app.get('/api/movimientos', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  const { estado, fecha_desde, fecha_hasta, lote_id, tipo_dte, banco, limit: lim, offset: off, pag, orden, dir, search } = req.query;
  let sql = 'SELECT * FROM movimientos WHERE 1=1';
  const params = [];

  if (empresaId) { sql += ' AND empresa_id = ?'; params.push(empresaId); }
  if (estado) { sql += ' AND estado = ?'; params.push(estado); }
  if (tipo_dte) { sql += ' AND tipo_dte = ?'; params.push(parseInt(tipo_dte)); }
  if (banco) { sql += ' AND banco_cartola = ?'; params.push(banco); }
  if (fecha_desde) { sql += ' AND fecha >= ?'; params.push(fecha_desde); }
  if (fecha_hasta) { sql += ' AND fecha <= ?'; params.push(fecha_hasta); }
  if (lote_id) { sql += ' AND lote_id = ?'; params.push(lote_id); }
  // Búsqueda libre server-side: RUT (con o sin puntos), razon social, nombre origen, glosa, folio_dte, id_transferencia
  if (search && String(search).trim()) {
    const q = String(search).trim();
    const qNum = q.replace(/[.\-\s]/g, ''); // versión sin puntos/guiones para RUT normalizado
    sql += ` AND (
      rut LIKE ? OR rut_normalizado LIKE ?
      OR LOWER(razon_social) LIKE LOWER(?)
      OR LOWER(nombre_origen) LIKE LOWER(?)
      OR LOWER(glosa) LIKE LOWER(?)
      OR CAST(folio_dte AS TEXT) = ?
      OR id_transferencia LIKE ?
    )`;
    params.push(`%${q}%`, `%${qNum}%`, `%${q}%`, `%${q}%`, `%${q}%`, q, `%${q}%`);
  }

  // Columnas permitidas para ORDER BY (whitelist anti-injection)
  const COLS_FACT = { fecha: 'fecha', monto: 'monto', rut: 'rut', razon_social: 'razon_social', id: 'id' };
  const sortCol = COLS_FACT[orden] || 'fecha';
  const sortDir = dir === 'desc' ? 'DESC' : 'ASC';

  // Modo paginado: devuelve { movimientos, total, total_34, total_41 }
  if (pag === '1') {
    const countSql = sql.replace('SELECT * FROM movimientos WHERE 1=1', 'SELECT COUNT(*) as total FROM movimientos WHERE 1=1');
    const total = db.prepare(countSql).get(...params)?.total || 0;
    // Conteo por tipo DTE PENDIENTES (estado=listo, SIN filtro tipo_dte para mostrar ambos totales siempre)
    let typeSql = 'SELECT tipo_dte, COUNT(*) as cnt FROM movimientos WHERE 1=1';
    const typeParams = [];
    if (empresaId) { typeSql += ' AND empresa_id = ?'; typeParams.push(empresaId); }
    if (estado)    { typeSql += ' AND estado = ?';     typeParams.push(estado); }
    if (banco)     { typeSql += ' AND banco_cartola = ?'; typeParams.push(banco); }
    if (fecha_desde) { typeSql += ' AND fecha >= ?';   typeParams.push(fecha_desde); }
    if (fecha_hasta) { typeSql += ' AND fecha <= ?';   typeParams.push(fecha_hasta); }
    typeSql += ' GROUP BY tipo_dte';
    const dteCounts = db.prepare(typeSql).all(...typeParams);
    const total_34 = dteCounts.find(r => r.tipo_dte === 34)?.cnt || 0;
    const total_41 = dteCounts.find(r => r.tipo_dte === 41)?.cnt || 0;
    sql += ` ORDER BY ${sortCol} ${sortDir}, id ${sortDir}`;
    if (lim) { sql += ' LIMIT ?'; params.push(parseInt(lim)); }
    if (off) { sql += ' OFFSET ?'; params.push(parseInt(off)); }
    return res.json({ movimientos: db.prepare(sql).all(...params), total, total_34, total_41 });
  }

  // Modo legado: devuelve array directo (usado por exportar, reclasificar, etc.)
  sql += ' ORDER BY id DESC';
  if (lim) { sql += ' LIMIT ?'; params.push(parseInt(lim)); }
  if (off) { sql += ' OFFSET ?'; params.push(parseInt(off)); }
  res.json(db.prepare(sql).all(...params));
});

// ── Consulta avanzada de movimientos para auditoria (admin only) ─────────────
// Devuelve movimientos con filtros granulares + busqueda libre. Sin paginacion
// agresiva (limit configurable). Pensado para detectar problemas de parser, RUTs
// faltantes, emails ausentes, etc.
app.get('/api/movimientos/consulta', requireAuth, requireAdmin, (req, res) => {
  const {
    empresa_id, banco, estado, tipo_dte,
    fecha_desde, fecha_hasta, monto_min, monto_max,
    sin_rut, sin_email, search,
    orden, dir, limit
  } = req.query;

  let sql = 'SELECT * FROM movimientos WHERE 1=1';
  const params = [];

  if (empresa_id) { sql += ' AND empresa_id = ?'; params.push(empresa_id); }
  if (banco)      { sql += ' AND banco_cartola = ?'; params.push(banco); }
  if (estado)     { sql += ' AND estado = ?'; params.push(estado); }
  if (tipo_dte)   { sql += ' AND tipo_dte = ?'; params.push(parseInt(tipo_dte)); }
  if (fecha_desde){ sql += ' AND fecha >= ?'; params.push(fecha_desde); }
  if (fecha_hasta){ sql += ' AND fecha <= ?'; params.push(fecha_hasta); }
  if (monto_min)  { sql += ' AND monto >= ?'; params.push(parseFloat(monto_min)); }
  if (monto_max)  { sql += ' AND monto <= ?'; params.push(parseFloat(monto_max)); }
  if (sin_rut === '1')   { sql += ' AND (rut_normalizado IS NULL OR rut_normalizado = "")'; }
  if (sin_email === '1') { sql += ' AND (email_receptor IS NULL OR email_receptor = "")'; }
  // glosa_rut_puntos: aisla movimientos cuya glosa Santander viene en formato XX.XXX.XXX-X
  // (antes del fix parser quedaban sin RUT extraido). Util para auditar el bug abr 2026.
  if (req.query.glosa_rut_puntos === '1') {
    sql += " AND glosa GLOB '[0-9]*.[0-9][0-9][0-9].[0-9][0-9][0-9]-[0-9Kk]*'";
  }

  if (search) {
    const s = '%' + String(search).toLowerCase() + '%';
    sql += ` AND (
      LOWER(COALESCE(rut, '')) LIKE ?
      OR LOWER(COALESCE(rut_normalizado, '')) LIKE ?
      OR LOWER(COALESCE(razon_social, '')) LIKE ?
      OR LOWER(COALESCE(nombre_origen, '')) LIKE ?
      OR LOWER(COALESCE(glosa, '')) LIKE ?
      OR LOWER(COALESCE(folio_dte, '')) LIKE ?
      OR LOWER(COALESCE(id_transferencia, '')) LIKE ?
    )`;
    for (let i = 0; i < 7; i++) params.push(s);
  }

  // ORDER BY whitelist
  const COLS_OK = { fecha:'fecha', monto:'monto', rut:'rut', razon_social:'razon_social',
                    estado:'estado', banco_cartola:'banco_cartola', id:'id', empresa_id:'empresa_id' };
  const sortCol = COLS_OK[orden] || 'fecha';
  const sortDir = dir === 'asc' ? 'ASC' : 'DESC';
  sql += ` ORDER BY ${sortCol} ${sortDir}, id ${sortDir}`;

  const lim = Math.min(parseInt(limit) || 500, 5000);
  sql += ' LIMIT ?'; params.push(lim);

  const movs = db.prepare(sql).all(...params);

  // Enriquecer cada movimiento con flag cliente_en_bd (cross-empresa).
  // Util para que la UI sepa si mostrar o no el boton "Enriquecer SII".
  if (movs.length) {
    const ruts = [...new Set(movs.map(m => m.rut_normalizado).filter(r => r && r.trim()))];
    if (ruts.length) {
      const placeholders = ruts.map(() => '?').join(',');
      const enBD = db.prepare(`SELECT DISTINCT rut_normalizado FROM clientes WHERE rut_normalizado IN (${placeholders})`).all(...ruts);
      const setEnBD = new Set(enBD.map(r => r.rut_normalizado));
      for (const m of movs) {
        m.cliente_en_bd = m.rut_normalizado ? setEnBD.has(m.rut_normalizado) : false;
      }
    }
  }

  const totalCountSql = sql.replace('SELECT *', 'SELECT COUNT(*) as n').replace(/\s+ORDER BY[\s\S]*$/, '');
  const totalParams = params.slice(0, -1);
  const total = db.prepare(totalCountSql).get(...totalParams)?.n || 0;

  res.json({ movimientos: movs, total, devueltos: movs.length, limit: lim });
});

// ── Exportar resultado de consulta a CSV SimpleFactura (formato masivo) ──────
// Reutiliza buildSfCsv del flujo SF. Aplica los mismos filtros que /consulta
// + agrupa por empresa (cada empresa va con su config en el CSV).
app.get('/api/movimientos/consulta/exportar-csv', requireAuth, requireAdmin, (req, res) => {
  if (!XLSX_LIB) return res.status(500).json({ error: 'Modulo xlsx no disponible' });

  const {
    empresa_id, banco, estado, tipo_dte,
    fecha_desde, fecha_hasta, monto_min, monto_max,
    sin_rut, sin_email, search
  } = req.query;

  let sql = 'SELECT * FROM movimientos WHERE 1=1';
  const params = [];

  if (empresa_id) { sql += ' AND empresa_id = ?'; params.push(empresa_id); }
  if (banco)      { sql += ' AND banco_cartola = ?'; params.push(banco); }
  if (estado)     { sql += ' AND estado = ?'; params.push(estado); }
  if (tipo_dte)   { sql += ' AND tipo_dte = ?'; params.push(parseInt(tipo_dte)); }
  if (fecha_desde){ sql += ' AND fecha >= ?'; params.push(fecha_desde); }
  if (fecha_hasta){ sql += ' AND fecha <= ?'; params.push(fecha_hasta); }
  if (monto_min)  { sql += ' AND monto >= ?'; params.push(parseFloat(monto_min)); }
  if (monto_max)  { sql += ' AND monto <= ?'; params.push(parseFloat(monto_max)); }
  if (sin_rut === '1')   { sql += ' AND (rut_normalizado IS NULL OR rut_normalizado = "")'; }
  if (sin_email === '1') { sql += ' AND (email_receptor IS NULL OR email_receptor = "")'; }
  if (req.query.glosa_rut_puntos === '1') {
    sql += " AND glosa GLOB '[0-9]*.[0-9][0-9][0-9].[0-9][0-9][0-9]-[0-9Kk]*'";
  }
  if (search) {
    const s = '%' + String(search).toLowerCase() + '%';
    sql += ` AND (LOWER(COALESCE(rut,'')) LIKE ? OR LOWER(COALESCE(rut_normalizado,'')) LIKE ?
              OR LOWER(COALESCE(razon_social,'')) LIKE ? OR LOWER(COALESCE(nombre_origen,'')) LIKE ?
              OR LOWER(COALESCE(glosa,'')) LIKE ? OR LOWER(COALESCE(folio_dte,'')) LIKE ?
              OR LOWER(COALESCE(id_transferencia,'')) LIKE ?)`;
    for (let i = 0; i < 7; i++) params.push(s);
  }
  sql += ' ORDER BY empresa_id ASC, fecha ASC, id ASC';

  const movs = db.prepare(sql).all(...params);
  if (!movs.length) {
    return res.status(404).json({ error: 'Sin movimientos que cumplan los filtros' });
  }

  // Agrupar por empresa y armar un CSV SF por empresa, concatenados con un header de separacion
  const empresas = getAppData('empresas') || {};
  const grupos = {};
  for (const m of movs) {
    if (!grupos[m.empresa_id]) grupos[m.empresa_id] = [];
    grupos[m.empresa_id].push(m);
  }

  // Si hay una sola empresa, devolver el CSV puro (sin separadores)
  // Si hay multiples, concatenar con encabezado descriptivo en una linea de comentario
  const partes = [];
  for (const [empId, lista] of Object.entries(grupos)) {
    const emp = empresas[empId] || { nombre: empId, simplefactura: {} };
    if (Object.keys(grupos).length > 1) {
      partes.push(`# === ${emp.nombre || empId} (${lista.length} movs) ===`);
    }
    partes.push(buildSfCsv(lista, emp));
    partes.push(''); // linea en blanco entre grupos
  }
  const csvFinal = partes.join('\r\n');

  const fname = `consulta-movimientos-${new Date().toISOString().substring(0,10)}.csv`;
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="${fname}"`);
  // BOM para Excel
  res.send('\uFEFF' + csvFinal);
});

// ── Consulta SII via SimpleAPI ───────────────────────────────────────────────
// Reutiliza la integracion SimpleAPI ya existente (consultarRUTSimpleAPI +
// normalizarRespuestaSimpleAPI). Datos del SII son publicos: la API key
// solo identifica al cliente que consulta, no afecta el resultado.
// Para enriquecer clientes de cualquier empresa usamos la key de MT como
// fallback si la empresa actual no tiene SimpleAPI configurado.
function getSimpleApiKeyAnyEmpresa() {
  // Probar en orden: TG, MT (las que tienen SimpleAPI configurado).
  return getSimpleApiKey('tg-inversiones') || getSimpleApiKey('mt-inversiones') || null;
}

// Consulta SII via Haulmer: GET /v2/dte/taxpayer/{rut-con-DV}
// Devuelve datos COMPLETOS desde SII: razon social, giro, dirección, comuna,
// email, actividades económicas, sucursales. Funciona para CUALQUIER RUT
// registrado en SII (no requiere historial previo). Es lo que usa el complemento
// Google Sheets de OpenFactura para auto-completar.
async function consultarTaxpayerHaulmer(rutNorm, apiKey) {
  if (!apiKey || !rutNorm || rutNorm.length < 2) return null;
  // Endpoint requiere RUT con guión: ej "77859376-9"
  const rutWithDv = rutNorm.slice(0, -1) + '-' + rutNorm.slice(-1);
  try {
    const resp = await fetch(`https://api.haulmer.com/v2/dte/taxpayer/${rutWithDv}`, {
      method: 'GET',
      headers: { 'apikey': apiKey, 'Accept': 'application/json' },
      signal: AbortSignal.timeout(10000)
    });
    if (!resp.ok) {
      console.warn(`[HAULMER TAXPAYER] HTTP ${resp.status} RUT ${rutNorm}`);
      return null;
    }
    const data = await resp.json();
    if (!data?.razonSocial) {
      console.log(`[HAULMER TAXPAYER] Sin razonSocial para ${rutNorm}`);
      return null;
    }
    // Tomar actividad principal o la primera disponible
    const acts = Array.isArray(data.actividades) ? data.actividades : [];
    const actPrincipal = acts.find(a => a.actividadPrincipal) || acts[0] || {};
    const sucs = Array.isArray(data.sucursales) ? data.sucursales : [];
    const sucPrincipal = sucs[0] || {};
    return {
      razon_social: data.razonSocial || '',
      giro:        actPrincipal.actividadEconomica || actPrincipal.giro || '',
      acteco:      actPrincipal.codigoActividadEconomica || '',
      direccion:   data.direccion || sucPrincipal.direccion || '',
      comuna:      data.comuna || sucPrincipal.comuna || '',
      ciudad:      sucPrincipal.ciudad || '',
      email:       data.email || '',
      telefono:    data.telefono || sucPrincipal.telefono || '',
      actividades: acts.map(a => ({
        giro: a.actividadEconomica || a.giro,
        codigo: a.codigoActividadEconomica,
        principal: !!a.actividadPrincipal
      }))
    };
  } catch(e) {
    console.warn(`[HAULMER TAXPAYER] Error RUT ${rutNorm}: ${e.message}`);
    return null;
  }
}

// GET preview: consulta receptor en Haulmer (issued) para auto-completar razon
// social. Si Haulmer no tiene historial, devuelve estructura vacía pero ok.
// Bloquea si el RUT ya existe en alguna empresa de la base unificada.
app.get('/api/clientes/enriquecer-sii/:rut', requireAuth, async (req, res) => {
  const rutNorm = normalizeRut(req.params.rut);
  if (!rutNorm) return res.status(400).json({ error: 'RUT invalido' });

  const enBD = db.prepare('SELECT empresa_id, razon_social, email FROM clientes WHERE rut_normalizado = ?').all(rutNorm);
  if (enBD.length > 0) {
    return res.status(409).json({
      ok: false,
      error: 'Cliente ya existe en la base unificada',
      existe_en: enBD.map(c => c.empresa_id),
      sugerencia: 'Use Editar Cliente para modificar datos existentes (preserva email cargado manualmente)'
    });
  }

  const empresas = getAppData('empresas') || {};
  const haulmerKey = empresas['ts-capital']?.haulmer?.api_key;
  let datos = { razon_social: '', giro: '', direccion: '', comuna: '', ciudad: '', email: '' };
  let source = 'ninguno';
  let extra = {};

  if (haulmerKey) {
    const tp = await consultarTaxpayerHaulmer(rutNorm, haulmerKey);
    if (tp) {
      datos = {
        razon_social: tp.razon_social,
        giro:         tp.giro,
        direccion:    tp.direccion,
        comuna:       tp.comuna,
        ciudad:       tp.ciudad,
        email:        tp.email,
        telefono:     tp.telefono
      };
      source = 'haulmer_taxpayer';
      extra = { acteco: tp.acteco, actividades: tp.actividades };
    }
  }

  res.json({
    ok: true,
    rut_normalizado: rutNorm,
    rut_formato: formatRutDigits(rutNorm),
    datos,
    source,
    extra,
    sii_portal_url: `https://zeus.sii.cl/cvc_cgi/stc/getstc?RUT=${rutNorm.slice(0,-1)}&DV=${rutNorm.slice(-1)}&PRG=STC&OPC=NOR`,
    nota: source === 'haulmer_taxpayer'
      ? `Datos completos desde SII vía Haulmer.${datos.email ? '' : ' Email no disponible — completalo a mano si lo tenés.'}`
      : 'RUT no encontrado en SII (puede ser DV inválido o RUT no registrado). Abrí el portal SII para verificar.'
  });
});

// Endpoint simple: consulta SII via Haulmer sin validacion de cross-empresa.
// Usado por el modal Editar Cliente para enriquecer datos faltantes de un
// cliente que YA existe en la base.
app.get('/api/sii/taxpayer/:rut', requireAuth, async (req, res) => {
  const rutNorm = normalizeRut(req.params.rut);
  if (!rutNorm) return res.status(400).json({ error: 'RUT invalido' });

  const empresas = getAppData('empresas') || {};
  const haulmerKey = empresas['ts-capital']?.haulmer?.api_key;
  if (!haulmerKey) {
    return res.status(400).json({ ok: false, error: 'API Key Haulmer no configurada' });
  }

  const tp = await consultarTaxpayerHaulmer(rutNorm, haulmerKey);
  if (!tp) {
    return res.status(404).json({
      ok: false,
      error: 'RUT no encontrado en SII vía Haulmer',
      sii_portal_url: `https://zeus.sii.cl/cvc_cgi/stc/getstc?RUT=${rutNorm.slice(0,-1)}&DV=${rutNorm.slice(-1)}&PRG=STC&OPC=NOR`
    });
  }

  res.json({
    ok: true,
    rut_normalizado: rutNorm,
    rut_formato: formatRutDigits(rutNorm),
    datos: {
      razon_social: tp.razon_social,
      giro:         tp.giro,
      direccion:    tp.direccion,
      comuna:       tp.comuna,
      ciudad:       tp.ciudad,
      email:        tp.email,
      telefono:     tp.telefono
    },
    extra: { acteco: tp.acteco, actividades: tp.actividades }
  });
});

// ── Diagnóstico DTE Haulmer: emitidos TS con flag de email enviado al cliente ─
// Lee lotes_facturacion + response_api parseado para auditar si sendEmail.to
// se envió a cada cliente. Útil para detectar movimientos sin email_receptor
// que terminaron emitidos solo al correo de intercambio del SII (facturas@*).
app.get('/api/diagnostico/dte-haulmer', requireAuth, requireAdmin, (req, res) => {
  const dias = Math.min(parseInt(req.query.dias) || 30, 365);
  const limit = Math.min(parseInt(req.query.limit) || 500, 2000);
  const empresaFiltro = req.query.empresa_id || 'ts-capital';

  const cutoff = new Date(Date.now() - dias * 24 * 3600 * 1000).toISOString();
  const lotes = db.prepare(`
    SELECT lote_id, empresa_id, nombre, cantidad, monto_total, estado, metodo,
           response_api, created_at, updated_at
    FROM lotes_facturacion
    WHERE empresa_id = ? AND created_at >= ?
      AND estado IN ('emitido', 'parcial', 'facturado_manual')
    ORDER BY created_at DESC LIMIT ?
  `).all(empresaFiltro, cutoff, limit);

  const detalle = [];
  let conEmail = 0, sinEmail = 0, totalMovs = 0;

  for (const lote of lotes) {
    let resp;
    try { resp = JSON.parse(lote.response_api || '{}'); } catch(e) { resp = {}; }
    const resultados = Array.isArray(resp.resultados) ? resp.resultados : [];

    for (const r of resultados) {
      // Buscar el movimiento en BD para datos completos
      const mov = db.prepare(`
        SELECT id, fecha, rut, rut_normalizado, razon_social, nombre_origen,
               monto, tipo_dte, banco_cartola, folio_dte, email_receptor, estado
        FROM movimientos WHERE id = ?
      `).get(r.id);
      if (!mov) continue;

      const sendEmailTo = r.sendEmail_sent?.to || null;
      const tieneEmailEnviado = !!sendEmailTo;
      if (tieneEmailEnviado) conEmail++; else sinEmail++;
      totalMovs++;

      detalle.push({
        mov_id: mov.id,
        lote_id: lote.lote_id,
        fecha: mov.fecha,
        folio: r.folio || mov.folio_dte || null,
        tipo_dte: mov.tipo_dte,
        rut: mov.rut,
        rut_normalizado: mov.rut_normalizado,
        razon_social: mov.razon_social || mov.nombre_origen,
        monto: mov.monto,
        banco: mov.banco_cartola,
        email_receptor: mov.email_receptor || null,
        sendEmail_to: sendEmailTo,
        email_enviado_cliente: tieneEmailEnviado,
        status_emision: r.status || null,
        http_status: r.httpStatus || null
      });
    }
  }

  res.json({
    empresa: empresaFiltro,
    dias,
    cutoff_iso: cutoff,
    lotes_consultados: lotes.length,
    total_dte: totalMovs,
    con_email_cliente: conEmail,
    sin_email_cliente: sinEmail,
    detalle
  });
});

// Sugerencias de clientes con nombre similar (LIKE) en una empresa
app.get('/api/clientes/similar', requireAuth, (req, res) => {
  const nombre = String(req.query.nombre || '').trim();
  const empresaQuery = String(req.query.empresa_id || '').trim();
  // Operador solo puede buscar en su empresa; admin puede en cualquiera
  const empresa = req.user.role === 'admin' ? empresaQuery : req.user.empresa;
  if (!nombre || nombre.length < 2) return res.json({ clientes: [] });

  // Tokens del nombre buscado: dividir por espacios y buscar todos como LIKE
  const tokens = nombre.split(/\s+/).filter(t => t.length >= 2).slice(0, 4);
  if (!tokens.length) return res.json({ clientes: [] });

  const conds = tokens.map(() => `(LOWER(razon_social) LIKE ? OR LOWER(nombre) LIKE ?)`).join(' AND ');
  const params = [];
  for (const t of tokens) {
    const like = '%' + t.toLowerCase() + '%';
    params.push(like, like);
  }
  let sql = `SELECT id, empresa_id, rut, rut_normalizado, razon_social, giro, email, telefono, tipo
             FROM clientes WHERE ${conds}`;
  if (empresa) { sql += ' AND empresa_id = ?'; params.push(empresa); }
  sql += ' ORDER BY length(razon_social) ASC LIMIT 10';

  const clientes = db.prepare(sql).all(...params);
  res.json({ clientes });
});

// Asociar un movimiento a un cliente existente: actualiza rut, rut_normalizado,
// razon_social, giro, dirección, comuna, ciudad, email_receptor del movimiento
// con los datos del cliente. Útil cuando la glosa trajo datos erróneos.
app.patch('/api/movimientos/:id/asociar-cliente', requireAuth, (req, res) => {
  const movId = req.params.id;
  const { cliente_id, aplicar_a_mismo_rut } = req.body || {};
  if (!cliente_id) return res.status(400).json({ error: 'cliente_id requerido' });

  const cliente = db.prepare('SELECT * FROM clientes WHERE id = ?').get(cliente_id);
  if (!cliente) return res.status(404).json({ error: 'Cliente no encontrado' });

  const mov = db.prepare('SELECT * FROM movimientos WHERE id = ?').get(movId);
  if (!mov) return res.status(404).json({ error: 'Movimiento no encontrado' });

  // Validación de empresa para operadores
  if (req.user.role !== 'admin' && (mov.empresa_id !== req.user.empresa || cliente.empresa_id !== req.user.empresa)) {
    return res.status(403).json({ error: 'Sin permiso para asociar este movimiento' });
  }

  const now = nowCL();

  // Tipo DTE del cliente asociado: respeta tipo_dte_forzado, si no regla por RUT
  const empresasAsoc = getAppData('empresas') || {};
  const tipoDteAsoc = resolverTipoDte(mov.empresa_id, empresasAsoc[mov.empresa_id], cliente.rut_normalizado);

  // Aplicar a mov individual o a todos los movs del mismo rut original
  let movsAfectados = 1;
  db.transaction(() => {
    const upd = db.prepare(`
      UPDATE movimientos
      SET rut = ?, rut_normalizado = ?, razon_social = ?, giro = ?,
          direccion = ?, comuna = ?, ciudad = ?, email_receptor = ?,
          tipo_dte = COALESCE(?, tipo_dte),
          estado = CASE WHEN estado = 'pendiente' THEN 'listo' ELSE estado END,
          updated_at = ?
      WHERE id = ?
    `);
    upd.run(
      cliente.rut, cliente.rut_normalizado, cliente.razon_social,
      cliente.giro || '', cliente.direccion || '', cliente.comuna || '',
      cliente.ciudad || '', cliente.email || '',
      tipoDteAsoc,
      now, movId
    );

    if (aplicar_a_mismo_rut && mov.rut_normalizado) {
      // Aplicar a TODOS los movs con el RUT erróneo en la misma empresa
      const upd2 = db.prepare(`
        UPDATE movimientos
        SET rut = ?, rut_normalizado = ?, razon_social = ?, giro = ?,
            direccion = ?, comuna = ?, ciudad = ?, email_receptor = ?,
            tipo_dte = COALESCE(?, tipo_dte),
            estado = CASE WHEN estado = 'pendiente' THEN 'listo' ELSE estado END,
            updated_at = ?
        WHERE rut_normalizado = ? AND empresa_id = ? AND estado IN ('pendiente','listo','en_lote') AND id != ?
      `);
      const r = upd2.run(
        cliente.rut, cliente.rut_normalizado, cliente.razon_social,
        cliente.giro || '', cliente.direccion || '', cliente.comuna || '',
        cliente.ciudad || '', cliente.email || '',
        tipoDteAsoc,
        now, mov.rut_normalizado, mov.empresa_id, movId
      );
      movsAfectados += r.changes;
    }
  })();

  console.log(`[ASOCIAR] mov ${movId} → cliente ${cliente_id} (${cliente.razon_social}) | ${movsAfectados} movs afectados`);
  res.json({ ok: true, movimientos_afectados: movsAfectados, cliente: { id: cliente.id, rut: cliente.rut, razon_social: cliente.razon_social } });
});

// Endpoint: lista de RUTs en movimientos pendientes/listos que NO existen en
// la base unificada de clientes (cross-empresa). Útil para que el operador vea
// qué clientes nuevos requieren registro antes de facturar.
app.get('/api/movimientos/clientes-nuevos', requireAuth, requireAdmin, (req, res) => {
  const empresaFiltro = req.query.empresa_id;
  const tipoDteFiltro = req.query.tipo_dte;

  // Movimientos facturables (pendiente/listo) con RUT poblado
  let sql = `
    SELECT m.rut, m.rut_normalizado, m.razon_social, m.nombre_origen, m.glosa,
           m.empresa_id, m.banco_cartola, m.tipo_dte, m.estado,
           m.fecha, m.monto, m.id, m.email_receptor
    FROM movimientos m
    WHERE m.estado IN ('pendiente','listo')
      AND m.rut_normalizado IS NOT NULL AND m.rut_normalizado != ''
      AND NOT EXISTS (
        SELECT 1 FROM clientes c WHERE c.rut_normalizado = m.rut_normalizado
      )
  `;
  const params = [];
  if (empresaFiltro) { sql += ' AND m.empresa_id = ?'; params.push(empresaFiltro); }
  if (tipoDteFiltro) { sql += ' AND m.tipo_dte = ?'; params.push(parseInt(tipoDteFiltro)); }
  sql += ' ORDER BY m.fecha DESC, m.id DESC LIMIT 5000';

  const movs = db.prepare(sql).all(...params);

  // Agrupar por RUT
  const grupos = {};
  for (const m of movs) {
    const k = m.rut_normalizado;
    if (!grupos[k]) {
      grupos[k] = {
        rut: m.rut,
        rut_normalizado: k,
        razon_social_inferida: m.razon_social || m.nombre_origen || '',
        glosa_ejemplo: m.glosa || '',
        tipo_dte: m.tipo_dte,
        empresas: new Set(),
        bancos: new Set(),
        cantidad: 0,
        monto_total: 0,
        primera_fecha: m.fecha,
        ultima_fecha: m.fecha,
        movimientos: []
      };
    }
    const g = grupos[k];
    g.empresas.add(m.empresa_id);
    g.bancos.add(m.banco_cartola);
    g.cantidad++;
    g.monto_total += parseFloat(m.monto) || 0;
    if (m.fecha < g.primera_fecha) g.primera_fecha = m.fecha;
    if (m.fecha > g.ultima_fecha)  g.ultima_fecha = m.fecha;
    if (g.movimientos.length < 5) g.movimientos.push({ id: m.id, fecha: m.fecha, monto: m.monto, banco: m.banco_cartola, empresa: m.empresa_id, glosa: m.glosa });
  }

  const lista = Object.values(grupos).map(g => ({
    ...g,
    empresas: [...g.empresas],
    bancos: [...g.bancos]
  })).sort((a, b) => b.monto_total - a.monto_total);

  res.json({ total: lista.length, clientes: lista });
});

// POST aplicar: inserta el cliente en la empresa indicada y sincroniza
// movimientos pendientes/listos del mismo RUT con los datos SII.
// Mergea datos_extra del operador (ej: email cargado a mano) sobre los del SII.
app.post('/api/clientes/enriquecer-sii/:rut', requireAuth, async (req, res) => {
  const rutNorm = normalizeRut(req.params.rut);
  let { empresa_id, datos_extra = {} } = req.body || {};
  if (!rutNorm) return res.status(400).json({ error: 'RUT invalido' });

  // Si el usuario es operador (role 'empresa'), forzar empresa_id a la suya
  // (no puede crear clientes en otras empresas).
  if (req.user.role !== 'admin') {
    empresa_id = req.user.empresa;
  }
  if (!empresa_id) return res.status(400).json({ error: 'empresa_id requerido' });

  const yaEnEsta = db.prepare('SELECT id FROM clientes WHERE rut_normalizado = ? AND empresa_id = ?').get(rutNorm, empresa_id);
  if (yaEnEsta) return res.status(409).json({ error: 'Cliente ya existe en esta empresa' });

  const apiKey = getSimpleApiKeyAnyEmpresa();
  if (!apiKey) return res.status(400).json({ error: 'No hay API Key SimpleAPI configurada' });

  const rawData = await consultarRUTSimpleAPI(rutNorm, apiKey);
  if (!rawData) return res.status(404).json({ ok: false, error: 'RUT no encontrado en SII' });

  const sii = normalizarRespuestaSimpleAPI(rawData) || {};
  const final = {
    razon_social: datos_extra.razon_social || sii.razon_social || '',
    giro:         datos_extra.giro         || sii.giro         || '',
    direccion:    datos_extra.direccion    || sii.direccion    || '',
    comuna:       datos_extra.comuna       || sii.comuna       || '',
    ciudad:       datos_extra.ciudad       || sii.ciudad       || '',
    email:        (datos_extra.email || '').trim(),
    telefono:     (datos_extra.telefono || '').trim()
  };
  if (!final.razon_social) return res.status(422).json({ error: 'SII no devolvio razon_social' });

  const now = nowCL();
  const rutFmt = formatRutDigits(rutNorm) || rutNorm;
  let movsSync = 0;

  db.transaction(() => {
    db.prepare(`
      INSERT INTO clientes (empresa_id, tipo, rut, rut_normalizado, razon_social, giro, direccion, comuna, ciudad, nombre, email, telefono, representante_legal, rut_representante, created_at, updated_at)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    `).run(empresa_id, 'empresa', rutFmt, rutNorm,
           final.razon_social, final.giro, final.direccion, final.comuna, final.ciudad,
           final.razon_social, final.email, final.telefono, '', '', now, now);

    const upd = db.prepare(`
      UPDATE movimientos
      SET razon_social   = COALESCE(NULLIF(razon_social, ''), ?),
          giro           = COALESCE(NULLIF(giro, ''), ?),
          direccion      = COALESCE(NULLIF(direccion, ''), ?),
          comuna         = COALESCE(NULLIF(comuna, ''), ?),
          ciudad         = COALESCE(NULLIF(ciudad, ''), ?),
          email_receptor = COALESCE(NULLIF(email_receptor, ''), ?),
          estado         = CASE
                             WHEN estado = 'pendiente' AND ? != '' AND tipo_dte = 34 THEN 'listo'
                             WHEN estado = 'pendiente' AND tipo_dte = 41 THEN 'listo'
                             ELSE estado
                           END,
          updated_at     = ?
      WHERE rut_normalizado = ? AND empresa_id = ? AND estado IN ('pendiente','listo')
    `).run(final.razon_social, final.giro, final.direccion, final.comuna, final.ciudad,
           final.email, final.email, now, rutNorm, empresa_id);
    movsSync = upd.changes;
  })();

  console.log(`[SII-HAULMER] Cliente ${rutNorm} insertado en ${empresa_id}, ${movsSync} movs sincronizados`);
  res.json({ ok: true, cliente_creado: true, movimientos_sincronizados: movsSync, datos: final });
});

app.get('/api/movimientos/stats', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  let where = '1=1';
  const params = [];
  if (empresaId) { where += ' AND empresa_id = ?'; params.push(empresaId); }

  const total = db.prepare(`SELECT COUNT(*) as cnt FROM movimientos WHERE ${where}`).get(...params).cnt;
  const pendientes = db.prepare(`SELECT COUNT(*) as cnt FROM movimientos WHERE ${where} AND estado = 'pendiente'`).get(...params).cnt;
  const listos = db.prepare(`SELECT COUNT(*) as cnt FROM movimientos WHERE ${where} AND estado = 'listo'`).get(...params).cnt;
  const facturados = db.prepare(`SELECT COUNT(*) as cnt FROM movimientos WHERE ${where} AND estado = 'facturado'`).get(...params).cnt;
  const yaEmitidos = db.prepare(`SELECT COUNT(*) as cnt FROM movimientos WHERE ${where} AND estado = 'ya_emitido'`).get(...params).cnt;
  const montoTotal = db.prepare(`SELECT COALESCE(SUM(monto),0) as s FROM movimientos WHERE ${where}`).get(...params).s;
  const montoFacturado = db.prepare(`SELECT COALESCE(SUM(monto),0) as s FROM movimientos WHERE ${where} AND estado = 'facturado'`).get(...params).s;
  const montoPendiente = db.prepare(`SELECT COALESCE(SUM(monto),0) as s FROM movimientos WHERE ${where} AND estado IN ('pendiente','listo')`).get(...params).s;

  res.json({ total, pendientes, listos, facturados, yaEmitidos, montoTotal, montoFacturado, montoPendiente });
});

// Upload cartola and process
app.post('/api/movimientos/cargar-cartola', requireAuth, upload.single('cartola'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'No se subió archivo' });
    const empresaId = req.user.role === 'admin' ? (req.body.empresa_id || '') : req.user.empresa;
    if (!empresaId) return res.status(400).json({ error: 'Empresa no especificada' });
    const bancoCartola = (req.body.banco || '').toUpperCase();
    if (!bancoCartola) return res.status(400).json({ error: 'Banco no especificado' });

    // Return the raw file to be parsed on the frontend (SheetJS)
    // The frontend parses the Excel, sends structured data to /api/movimientos/procesar
    res.json({
      ok: true,
      message: 'Archivo recibido. El parsing se realiza en el frontend.',
      filename: req.file.originalname,
      size: req.file.size,
      buffer: req.file.buffer.toString('base64')
    });
  } catch (err) {
    console.error('[CARTOLA ERROR]', err);
    res.status(500).json({ error: 'Error al procesar cartola: ' + err.message });
  }
});

// Process parsed movements from frontend (modo legacy SheetJS browser)
app.post('/api/movimientos/procesar', requireAuth, (req, res) => {
  const { empresa_id, banco_cartola, movimientos: movs } = req.body;
  const empresaId = req.user.role === 'admin' ? empresa_id : req.user.empresa;
  if (!empresaId) return res.status(400).json({ error: 'Empresa no especificada' });
  // SEGURIDAD anti doble-facturación: este endpoint NO calcula dedup_key cross-format
  // (provisoria↔tradicional↔histórica). Si se acepta SANTANDER por aquí, una segunda
  // carga del mismo período por el flujo server-side podría insertar duplicados que
  // se facturarían dos veces. Forzamos uso del endpoint principal /cargar-y-procesar
  // que sí implementa dedup_key + checkDedup canónico.
  const bancoUp = String(banco_cartola || '').toUpperCase();
  if (bancoUp === 'SANTANDER') {
    return res.status(400).json({
      error: 'Cartola Santander debe subirse por el panel "⚡ Procesamiento Automático" (server-side parser). El modo manual está deshabilitado para Santander porque no calcula la clave de dedup cross-format (provisoria↔tradicional↔histórica) y podría duplicar facturas.'
    });
  }
  const now = nowCL();
  const config = getAppData('config');

  let nuevos = 0, duplicados = 0, errores = 0;
  const results = [];

  // Generate unique ID for this cartola upload batch
  const loteCargaId = `${empresaId}-${banco_cartola}-${Date.now()}`.toLowerCase().replace(/\s/g,'-');

  const cargadoPor = req.user.username || 'sistema';
  const checkDup = db.prepare('SELECT id, estado FROM movimientos WHERE id_compuesto = ? AND empresa_id = ?');
  const insertMov = db.prepare(`
    INSERT INTO movimientos (empresa_id, id_transferencia, fecha, monto, glosa, rut, rut_normalizado, nombre_origen, banco_origen, banco_cartola, cuenta_origen, id_compuesto, estado, tipo_dte, razon_social, giro, direccion, comuna, ciudad, email_receptor, nombre_item, descripcion_item, precio, monto_exento, monto_total, fecha_carga, created_at, updated_at, lote_carga_id, cargado_por)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `);

  // Load clientes for matching
  const clientesEmpresa = db.prepare("SELECT * FROM clientes WHERE empresa_id = ? AND tipo = 'empresa'").all(empresaId);
  const clientesPersona = db.prepare("SELECT * FROM clientes WHERE empresa_id = ? AND tipo = 'persona'").all(empresaId);
  const clienteMap = new Map();
  for (const c of [...clientesEmpresa, ...clientesPersona]) {
    if (c.rut_normalizado) clienteMap.set(c.rut_normalizado, c);
  }

  db.transaction(() => {
    for (const mov of movs) {
      try {
        const idTransf = String(mov.id_transferencia || '').trim();
        const idCompuesto = `${empresaId}_${idTransf}_${banco_cartola}`;

        // Check duplicate
        const existing = checkDup.get(idCompuesto, empresaId);
        if (existing) {
          duplicados++;
          results.push({ id_compuesto: idCompuesto, status: 'duplicado', existing_estado: existing.estado });
          continue;
        }

        const rutNorm = normalizeRut(mov.rut || '');
        let estado = 'pendiente';
        let tipoDte = null;
        let razonSocial = '', giro = '', direccion = '', comuna = '', ciudad = '', emailReceptor = '';

        // RUT o nombre excluido: empresas propias, representantes o personas internas
        if (esMovimientoInterno(rutNorm, mov.nombre_origen, empresaId)) {
          estado = 'interno';
        } else if (rutNorm) {
          // Determine DTE type by RUT using empresa config (tipo_dte_personas / tipo_dte_empresas)
          const empConf = getAppData('empresas')?.[empresaId];
          tipoDte = resolverTipoDte(empresaId, empConf, rutNorm);

          const cliente = clienteMap.get(rutNorm);
          if (cliente) {
            // Client found in DB: use full client data, mark as ready
            estado = 'listo';
            razonSocial = cliente.razon_social || '';
            giro = cliente.giro || '';
            direccion = cliente.direccion || '';
            comuna = cliente.comuna || '';
            ciudad = cliente.ciudad || '';
            emailReceptor = cliente.email || '';
          } else if (tipoDte === 41) {
            // Boleta sin cliente en BD: usar nombre de la cartola como identificador
            razonSocial = (mov.nombre_origen || '').substring(0, 100) || 'SIN NOMBRE';
            estado = 'listo';
          } else {
            // Factura/DTE que no sea boleta sin cliente en BD: usar nombre_origen como razon_social
            // El movimiento queda pendiente para revisión manual (completar datos)
            razonSocial = (mov.nombre_origen || '').substring(0, 100);
          }
        }

        const monto = parseFloat(mov.monto) || 0;
        const nombreItem = config.nombre_item_default || 'Venta paquete activo digital';
        const descripcionItem = `${config.descripcion_item_default || 'Venta paquete activo digital'} Banco ${banco_cartola}`;

        insertMov.run(
          empresaId, idTransf, mov.fecha || '', monto, mov.glosa || '',
          mov.rut ? formatRut(mov.rut) : '', rutNorm,
          mov.nombre_origen || '', mov.banco_origen || '', banco_cartola, mov.cuenta_origen || '',
          idCompuesto, estado, tipoDte,
          razonSocial, giro ? giro.substring(0, 80) : '', direccion ? direccion.substring(0, 100) : '',
          comuna, ciudad, emailReceptor,
          nombreItem, descripcionItem,
          monto, tipoDte ? monto : 0, monto,
          now, now, now, loteCargaId, cargadoPor
        );
        nuevos++;
        results.push({ id_compuesto: idCompuesto, status: estado, rut: rutNorm });
      } catch (err) {
        errores++;
        results.push({ id_transferencia: mov.id_transferencia, status: 'error', error: err.message });
      }
    }
  })();

  // Audit log: registrar carga aunque venga del modo legacy (SheetJS en browser).
  // Mismo formato que el endpoint server-side para que aparezca en el historial.
  try {
    const montoTotalCarga = (movs || []).reduce((s, m) => s + (parseFloat(m.monto) || 0), 0);
    db.prepare(`INSERT OR REPLACE INTO cartolas_cargas
      (lote_carga_id, empresa_id, banco_cartola, tipo_cartola, cargado_por,
       fecha_carga, filename, total_filas, nuevos, duplicados, promovidos, errores, monto_total)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(
        loteCargaId, empresaId, banco_cartola,
        'definitiva', cargadoPor, now, '',
        (movs || []).length, nuevos, duplicados, 0, errores, montoTotalCarga
      );
  } catch(auditErr) {
    console.error('[AUDIT cartolas_cargas legacy]', auditErr.message);
  }

  res.json({ ok: true, nuevos, duplicados, errores, total: movs.length, results });
});

// Update single movimiento (edit client data, estado, etc.)
// SEGURIDAD: users role=empresa solo pueden tocar movs de su propia empresa.
// Admin sin restricción.
app.put('/api/movimientos/:id', requireAuth, (req, res) => {
  const m = req.body;
  const now = nowCL();
  if (req.user.role !== 'admin') {
    const owner = db.prepare('SELECT empresa_id FROM movimientos WHERE id = ?').get(req.params.id);
    if (!owner) return res.status(404).json({ error: 'Movimiento no encontrado' });
    if (owner.empresa_id !== req.user.empresa) {
      return res.status(403).json({ error: 'Sin acceso a este movimiento' });
    }
  }
  db.prepare(`
    UPDATE movimientos SET rut=?, rut_normalizado=?, razon_social=?, giro=?, direccion=?, comuna=?, ciudad=?, email_receptor=?, tipo_dte=?, estado=?, nombre_item=?, descripcion_item=?, precio=?, monto_exento=?, monto_total=?, updated_at=?
    WHERE id=?
  `).run(m.rut, normalizeRut(m.rut), m.razon_social, m.giro, m.direccion, m.comuna, m.ciudad, m.email_receptor, m.tipo_dte, m.estado, m.nombre_item, m.descripcion_item, m.precio, m.monto_exento, m.monto_total, now, req.params.id);
  res.json({ ok: true });
});

// Bulk update estado
// SEGURIDAD: users role=empresa solo afectan movs de su propia empresa.
app.put('/api/movimientos/bulk-estado', requireAuth, (req, res) => {
  const { ids, estado } = req.body;
  const now = nowCL();
  const restrictEmpresa = req.user.role !== 'admin' ? req.user.empresa : null;
  let updated = 0;
  if (estado === 'facturado') {
    // Al marcar facturado, usar la fecha de la transferencia como fecha_facturacion
    const stmt = restrictEmpresa
      ? db.prepare('UPDATE movimientos SET estado = ?, fecha_facturacion = COALESCE(fecha, ?), updated_at = ? WHERE id = ? AND empresa_id = ?')
      : db.prepare('UPDATE movimientos SET estado = ?, fecha_facturacion = COALESCE(fecha, ?), updated_at = ? WHERE id = ?');
    db.transaction(() => {
      for (const id of ids) {
        const r = restrictEmpresa
          ? stmt.run(estado, now, now, id, restrictEmpresa)
          : stmt.run(estado, now, now, id);
        updated += r.changes;
      }
    })();
  } else {
    const stmt = restrictEmpresa
      ? db.prepare('UPDATE movimientos SET estado = ?, updated_at = ? WHERE id = ? AND empresa_id = ?')
      : db.prepare('UPDATE movimientos SET estado = ?, updated_at = ? WHERE id = ?');
    db.transaction(() => {
      for (const id of ids) {
        const r = restrictEmpresa
          ? stmt.run(estado, now, id, restrictEmpresa)
          : stmt.run(estado, now, id);
        updated += r.changes;
      }
    })();
  }
  res.json({ ok: true, updated, ignorados_otras_empresas: ids.length - updated });
});

// ── Historial de cargas de cartola ───────────────────────────────────────────
// Lee del audit log cartolas_cargas → muestra TODAS las cargas (incluso las que
// no insertaron movimientos nuevos, p.ej. histórica 100% dedup) y sin LIMIT 50.
// Admin sin empresa_id en query ve TODAS las empresas.
app.get('/api/cartolas/historial', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  let sql = `SELECT cc.lote_carga_id, cc.empresa_id, cc.banco_cartola, cc.tipo_cartola,
    cc.fecha_carga, cc.cargado_por, cc.filename,
    cc.total_filas, cc.nuevos, cc.duplicados, cc.promovidos, cc.errores, cc.monto_total,
    (SELECT COUNT(*) FROM movimientos m WHERE m.lote_carga_id = cc.lote_carga_id) as cantidad_actual,
    (SELECT COUNT(*) FROM movimientos m WHERE m.lote_carga_id = cc.lote_carga_id AND m.estado IN ('facturado','en_lote')) as cantidad_protegida
    FROM cartolas_cargas cc
    WHERE 1=1`;
  const params = [];
  if (empresaId) { sql += ' AND cc.empresa_id = ?'; params.push(empresaId); }
  // Filtros opcionales (futuro: paginación si hace falta)
  const lim = Math.min(parseInt(req.query.limit) || 500, 2000);
  // Orden cronológico real: fecha_carga es texto DD-MM-YYYY HH:MM:SS (formato es-CL)
  // sortear como TEXT ordena por día primero (mal). Extraer YYYY/MM/DD/tiempo para sortear bien.
  sql += ` ORDER BY
    SUBSTR(cc.fecha_carga, 7, 4) DESC,
    SUBSTR(cc.fecha_carga, 4, 2) DESC,
    SUBSTR(cc.fecha_carga, 1, 2) DESC,
    SUBSTR(cc.fecha_carga, 13) DESC
    LIMIT ${lim}`;
  const rows = db.prepare(sql).all(...params);
  // Compat con frontend existente: alias 'cantidad' = total_filas
  for (const r of rows) {
    if (r.cantidad == null) r.cantidad = r.total_filas;
  }
  res.json(rows);
});

app.delete('/api/cartolas/:lote_carga_id', requireAuth, (req, res) => {
  const { lote_carga_id } = req.params;
  const empresaId = filterByEmpresa(req);
  // Only allow deletion of movements not yet in a facturación lote
  let sql = "DELETE FROM movimientos WHERE lote_carga_id = ? AND estado NOT IN ('facturado','en_lote')";
  const params = [lote_carga_id];
  if (empresaId) { sql += ' AND empresa_id = ?'; params.push(empresaId); }
  const result = db.prepare(sql).run(...params);
  // Limpiar audit log SOLO si ya no quedan movs protegidos (facturado/en_lote)
  // asociados a esa carga → así la fila desaparece del historial.
  const quedanProtegidos = db.prepare(
    `SELECT COUNT(*) as c FROM movimientos WHERE lote_carga_id = ?`
  ).get(lote_carga_id).c;
  if (quedanProtegidos === 0) {
    let auditSql = 'DELETE FROM cartolas_cargas WHERE lote_carga_id = ?';
    const auditParams = [lote_carga_id];
    if (empresaId) { auditSql += ' AND empresa_id = ?'; auditParams.push(empresaId); }
    db.prepare(auditSql).run(...auditParams);
  }
  res.json({ ok: true, eliminados: result.changes, audit_eliminado: quedanProtegidos === 0 });
});

// ── Detectar duplicados cross-lote ───────────────────────────────────────────
// Para una carga (lote_carga_id), busca movimientos en OTRAS cargas de la misma
// empresa+banco que coincidan en (fecha, monto, rut_normalizado) — útil para
// auditar si una histórica re-cargó movs que ya estaban facturados en cargas
// anteriores y el dedup falló por dedup_key=NULL en filas viejas.
app.get('/api/cartolas/:lote_carga_id/duplicados-cross-lote', requireAuth, (req, res) => {
  const { lote_carga_id } = req.params;
  const empresaId = filterByEmpresa(req);
  // Resolver empresa+banco del lote
  const info = db.prepare(`SELECT empresa_id, banco_cartola FROM cartolas_cargas WHERE lote_carga_id = ?`).get(lote_carga_id);
  if (!info) return res.status(404).json({ error: 'Carga no encontrada' });
  if (empresaId && info.empresa_id !== empresaId) return res.status(403).json({ error: 'Sin acceso a esta empresa' });

  // Match: misma empresa+banco, otro lote_carga_id, misma fecha+monto+rut
  // (incluye match con rut_normalizado vacío, pero solo si fecha+monto coinciden)
  const matches = db.prepare(`
    SELECT
      a.id as id_a, a.fecha as fecha_a, a.monto as monto_a, a.rut_normalizado as rut_a,
      a.estado as estado_a, a.razon_social as razon_a, a.lote_carga_id as lote_a,
      b.id as id_b, b.lote_carga_id as lote_b, b.estado as estado_b,
      b.folio_dte as folio_b, b.fecha_facturacion as fecha_fact_b
    FROM movimientos a
    INNER JOIN movimientos b ON
      a.empresa_id = b.empresa_id
      AND a.banco_cartola = b.banco_cartola
      AND a.fecha = b.fecha
      AND a.monto = b.monto
      AND COALESCE(a.rut_normalizado,'') = COALESCE(b.rut_normalizado,'')
      AND a.id != b.id
      AND a.lote_carga_id != b.lote_carga_id
    WHERE a.lote_carga_id = ?
      AND a.empresa_id = ?
      AND a.banco_cartola = ?
    ORDER BY a.fecha DESC, a.monto DESC
  `).all(lote_carga_id, info.empresa_id, info.banco_cartola);

  // Agrupar por mov_a (un mov_a puede tener varios mov_b matcheando, pero raro)
  const grouped = new Map();
  for (const m of matches) {
    const key = m.id_a;
    if (!grouped.has(key)) {
      grouped.set(key, {
        id: m.id_a, fecha: m.fecha_a, monto: m.monto_a, rut: m.rut_a,
        estado: m.estado_a, razon_social: m.razon_a,
        matches: []
      });
    }
    grouped.get(key).matches.push({
      id: m.id_b, lote_carga_id: m.lote_b, estado: m.estado_b,
      folio_dte: m.folio_b, fecha_facturacion: m.fecha_fact_b
    });
  }
  const dupes = [...grouped.values()];

  // Resumen
  const totalEnLote = db.prepare(
    `SELECT COUNT(*) as c FROM movimientos WHERE lote_carga_id = ?`
  ).get(lote_carga_id).c;
  const matchedFacturados = dupes.filter(d =>
    d.matches.some(m => m.estado === 'facturado' || m.estado === 'en_lote')
  ).length;

  res.json({
    ok: true,
    lote_carga_id, empresa_id: info.empresa_id, banco_cartola: info.banco_cartola,
    total_en_lote: totalEnLote,
    movs_con_match_otro_lote: dupes.length,
    movs_que_duplican_un_facturado: matchedFacturados,
    detalle: dupes.slice(0, 200)  // limit response size
  });
});

// ── Diagnóstico: clientes/movs con razon_social = nombre de la propia empresa ─
// Detecta contaminación por bug BCI-Tbanc (anterior al fix): cuando un cliente
// externo quedó registrado con la razón social de la empresa receptora.
// Devuelve clientes sospechosos + conteo de movs por estado para cada uno.
app.get('/api/diagnostico/clientes-con-nombre-propio', requireAuth, requireAdmin, (req, res) => {
  const empresas = getAppData('empresas') || {};
  const result = [];
  const autofacturados = [];
  for (const [empresaId, conf] of Object.entries(empresas)) {
    if (req.query.empresa_id && req.query.empresa_id !== empresaId) continue;
    const rutPropio = normalizeRut(conf.rut || '');
    const clientes = db.prepare(
      `SELECT id, rut, rut_normalizado, razon_social, email FROM clientes WHERE empresa_id = ?`
    ).all(empresaId);
    for (const c of clientes) {
      if (!c.razon_social) continue;
      if (!nombreCoincideConEmpresa(conf, c.razon_social)) continue;

      const movs = db.prepare(`
        SELECT estado, COUNT(*) as cnt, COALESCE(SUM(monto),0) as monto
        FROM movimientos WHERE empresa_id = ? AND rut_normalizado = ?
        GROUP BY estado
      `).all(empresaId, c.rut_normalizado);
      const por_estado = {};
      let total_movs = 0, total_monto = 0;
      for (const m of movs) {
        por_estado[m.estado] = { cantidad: m.cnt, monto: m.monto };
        total_movs += m.cnt; total_monto += m.monto;
      }

      const row = {
        empresa_id: empresaId,
        cliente_id: c.id,
        rut: c.rut,
        rut_normalizado: c.rut_normalizado,
        razon_social_contaminada: c.razon_social,
        nombre_empresa: conf.nombre,
        email_actual: c.email || '',
        total_movs, total_monto, por_estado
      };

      // Caso especial: el cliente ES la propia empresa (RUT propio o socio interno).
      // No es contaminación — la razón social ESTÁ correcta. Pero exponemos en
      // sección aparte porque movs facturados con ese RUT son "auto-facturación"
      // (la empresa se emitió DTE a sí misma — anomalía histórica que debe revisarse).
      const esRutPropio = rutPropio && c.rut_normalizado === rutPropio;
      const esInterno = RUTS_INTERNOS.includes(c.rut_normalizado);
      if (esRutPropio || esInterno) {
        autofacturados.push({ ...row, motivo: esRutPropio ? 'rut_propio' : 'rut_interno' });
        continue;
      }

      result.push(row);
    }
  }
  res.json({
    ok: true,
    total: result.length,
    clientes: result.sort((a, b) => b.total_monto - a.total_monto),
    autofacturados_total: autofacturados.length,
    autofacturados: autofacturados.sort((a, b) => b.total_monto - a.total_monto)
  });
});

// Limpieza: poner razon_social = '' en clientes Y en sus movs no-facturados.
// Movs facturados quedan intactos (auditoría). El usuario debe editar manualmente
// cada cliente luego para asignarle el nombre real.
app.post('/api/diagnostico/clientes-con-nombre-propio/limpiar', requireAuth, requireAdmin, (req, res) => {
  const empresas = getAppData('empresas') || {};
  const empresaIdFilter = req.body?.empresa_id || null;
  const rutsFilter = Array.isArray(req.body?.ruts) && req.body.ruts.length
    ? new Set(req.body.ruts.map(r => normalizeRut(r)))
    : null;
  const now = nowCL();
  let clientesLimpiados = 0, movsLimpiados = 0;
  const detalle = [];

  db.transaction(() => {
    for (const [empresaId, conf] of Object.entries(empresas)) {
      if (empresaIdFilter && empresaIdFilter !== empresaId) continue;
      const rutPropio = normalizeRut(conf.rut || '');
      const clientes = db.prepare(
        `SELECT id, rut_normalizado, razon_social FROM clientes WHERE empresa_id = ?`
      ).all(empresaId);
      for (const c of clientes) {
        if (!c.razon_social) continue;
        if (!nombreCoincideConEmpresa(conf, c.razon_social)) continue;
        if (rutsFilter && !rutsFilter.has(c.rut_normalizado)) continue;
        // Nunca limpiar el RUT propio o socios internos — su razón social ESTÁ correcta
        if (rutPropio && c.rut_normalizado === rutPropio) continue;
        if (RUTS_INTERNOS.includes(c.rut_normalizado)) continue;
        // Limpiar cliente
        db.prepare(`UPDATE clientes SET razon_social = '', updated_at = ? WHERE id = ?`)
          .run(now, c.id);
        clientesLimpiados++;
        // Limpiar movs no-facturados del mismo RUT en esa empresa
        const r = db.prepare(`
          UPDATE movimientos SET razon_social = '', updated_at = ?
          WHERE empresa_id = ? AND rut_normalizado = ? AND estado NOT IN ('facturado','en_lote')
        `).run(now, empresaId, c.rut_normalizado);
        movsLimpiados += r.changes;
        detalle.push({ empresa_id: empresaId, rut: c.rut_normalizado, movs_limpiados: r.changes });
      }
    }
  })();

  res.json({ ok: true, clientes_limpiados: clientesLimpiados, movs_limpiados: movsLimpiados, detalle });
});

// Helper: determinar tipo_dte según RUT y config de empresa
// Default: 34 (Factura Exenta) para TODOS — tipo 41 solo si está explícitamente configurado
// (SF requiere que el tipo 41 tenga plantilla activa configurada — si no existe usar 34)
function getTipoDte(rutNormalizado, empresaConfig) {
  if (!rutNormalizado) return 34;
  const rutNum = parseInt(rutNormalizado.slice(0, -1));
  const sf = empresaConfig?.simplefactura || {};
  if (rutNum >= 76000000) {
    // Empresa/Persona jurídica → Factura Exenta (34) por defecto
    return parseInt(sf.tipo_dte_empresas) || 34;
  } else {
    // Persona natural → default 41 (Boleta Exenta), configurable por empresa
    // IMPORTANTE: TG usa DTE 41, MT puede usar DTE 34 — configurar en cada empresa
    return parseInt(sf.tipo_dte_personas) || 41;
  }
}

// ── Excepción por cliente: tipo_dte_forzado manda sobre la regla por rango ───
// Busca el cliente (empresa_id, rut_normalizado); si tiene tipo_dte_forzado
// válido lo usa y loguea. Si no, cae a getTipoDte (regla actual).
function resolverTipoDte(empresaId, empresaConfig, rutNormalizado) {
  if (empresaId && rutNormalizado) {
    try {
      const row = db.prepare('SELECT tipo_dte_forzado FROM clientes WHERE empresa_id = ? AND rut_normalizado = ? AND tipo_dte_forzado IS NOT NULL').get(empresaId, rutNormalizado);
      const forzado = row ? parseInt(row.tipo_dte_forzado) : NaN;
      if (TIPOS_DTE_VALIDOS_FORZADO.includes(forzado)) {
        console.log(`[TIPO DTE FORZADO] ${empresaId} RUT ${rutNormalizado} → ${forzado} (excepción por cliente, prioridad sobre regla por RUT)`);
        return forzado;
      }
    } catch(e) { /* columna puede no existir en BD antigua — cae a la regla */ }
  }
  return getTipoDte(rutNormalizado, empresaConfig);
}

// ── Re-classify all pending movements (manual trigger) ───────────────────────
app.post('/api/movimientos/reclasificar', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  const empresas = getAppData('empresas') || {};
  // Incluir 'en_lote' para poder reclasificar movimientos en lotes con error
  // FIX: excluir 'interno' — antes se reclasificaban socios excluidos de vuelta a 'listo'
  let sql = "SELECT id, empresa_id, rut_normalizado, nombre_origen, estado FROM movimientos WHERE estado NOT IN ('facturado','interno')";
  const params = [];
  if (empresaId) { sql += ' AND empresa_id = ?'; params.push(empresaId); }
  const movs = db.prepare(sql).all(...params);
  const now = nowCL();
  let fixed = 0;
  db.transaction(() => {
    for (const m of movs) {
      if (!m.rut_normalizado) continue;
      // RUT de socio/empresa propia → forzar 'interno', nunca promover a facturable
      const exclEmp = (empresas[m.empresa_id]?.ruts_excluidos) || [];
      if (RUTS_INTERNOS.includes(m.rut_normalizado) || esRutOtc(m.rut_normalizado) || exclEmp.includes(m.rut_normalizado) || esNombreInterno(m.nombre_origen) || esNombreOtc(m.nombre_origen)) {
        db.prepare("UPDATE movimientos SET estado='interno', updated_at=? WHERE id=?").run(now, m.id);
        continue;
      }
      const empConfig = empresas[m.empresa_id];
      const correcto = resolverTipoDte(m.empresa_id, empConfig, m.rut_normalizado);
      // Solo promover boletas (41) a 'listo'. Para facturas (34) conservar estado actual:
      // bajar de 'listo' a 'pendiente' ocultaría documentos ya listos para emitir.
      const nuevoEstado = correcto === 41 ? 'listo' : m.estado;
      db.prepare('UPDATE movimientos SET tipo_dte=?, estado=?, updated_at=? WHERE id=?')
        .run(correcto, nuevoEstado, now, m.id);
      fixed++;
    }
  })();
  res.json({ ok: true, reclasificados: fixed });
});

// ── Facturación (crear lote + enviar a SimpleFactura) ────────────────────────
// ── Lock anti doble-emisión ───────────────────────────────────────────────────
// Set en memoria con los lote_id que se están emitiendo AHORA. Node es
// single-thread: el chequeo + add ocurre sincrónicamente antes de cualquier await,
// así que dos requests concurrentes (doble-click) no pueden pasar ambos. El lock se
// libera automáticamente al terminar la respuesta (finish/close) por cualquier vía.
const LOTES_EMITIENDO = new Set();
function lockEmision(loteId, res) {
  if (LOTES_EMITIENDO.has(loteId)) return false;        // ya hay una emisión en curso
  LOTES_EMITIENDO.add(loteId);
  const liberar = () => LOTES_EMITIENDO.delete(loteId);
  res.on('finish', liberar);
  res.on('close', liberar);
  return true;
}

// ── Forzar fecha de emisión + glosa de detalle (solo admin) ──────────────────
// Caso de uso (ago 2026): boletas de MT del 29..31-jul cargadas tarde deben
// emitirse con FchEmis 01-08-2026 y detalle "Boleta pendiente transferencia a
// Banco Santander (Transf. DD-MM-YYYY)". Afecta SOLO movimientos aún no
// facturados (pendiente/listo, sin lote) de UNA empresa y un rango de fechas.
// Body: { empresa_id, desde, hasta, fecha_emision, descripcion, preview, revertir }
//   - preview=true  → solo cuenta/lista, no modifica nada
//   - revertir=true → limpia fecha_emision_forzada y restaura descripcion_item
//                     al default de la empresa
app.post('/api/facturacion/forzar-fecha-emision', requireAuth, requireAdmin, (req, res) => {
  const { empresa_id, desde, hasta, fecha_emision, descripcion, preview, revertir } = req.body || {};
  const isoRe = /^\d{4}-\d{2}-\d{2}$/;
  if (!empresa_id) return res.status(400).json({ ok: false, error: 'empresa_id requerido' });
  if (!isoRe.test(desde || '') || !isoRe.test(hasta || '')) return res.status(400).json({ ok: false, error: 'desde/hasta deben ser YYYY-MM-DD' });
  if (!revertir && !isoRe.test(fecha_emision || '')) return res.status(400).json({ ok: false, error: 'fecha_emision debe ser YYYY-MM-DD' });

  const movs = db.prepare(`
    SELECT id, fecha, monto_total, rut_normalizado, razon_social, tipo_dte, estado, descripcion_item, fecha_emision_forzada
    FROM movimientos
    WHERE empresa_id = ? AND estado IN ('pendiente','listo')
      AND (lote_id IS NULL OR lote_id = '')
      AND substr(fecha,1,10) >= ? AND substr(fecha,1,10) <= ?
    ORDER BY fecha, id
  `).all(empresa_id, desde, hasta);

  const base = String(descripcion || 'Boleta pendiente transferencia a Banco Santander').trim();
  const now = nowCL();
  const plan = movs.map(m => ({
    id: m.id, fecha: m.fecha, monto_total: m.monto_total, rut: m.rut_normalizado,
    razon_social: m.razon_social, tipo_dte: m.tipo_dte, estado: m.estado,
    descripcion_actual: m.descripcion_item || '',
    descripcion_nueva: revertir ? '' : `${base} (Transf. ${fechaParaSF(m.fecha)})`,
    fecha_emision_actual: m.fecha_emision_forzada || '',
    fecha_emision_nueva: revertir ? '' : fecha_emision
  }));

  if (preview) return res.json({ ok: true, preview: true, total: plan.length, movimientos: plan });

  let cambiados = 0;
  if (revertir) {
    const empConf = getAppData('empresas')?.[empresa_id] || {};
    const descDefault = empConf.descripcion_item_default || null;
    const upd = db.prepare('UPDATE movimientos SET fecha_emision_forzada = NULL, descripcion_item = ?, updated_at = ? WHERE id = ?');
    const tx = db.transaction(() => { for (const p of plan) cambiados += upd.run(descDefault, now, p.id).changes; });
    tx();
  } else {
    const upd = db.prepare('UPDATE movimientos SET fecha_emision_forzada = ?, descripcion_item = ?, updated_at = ? WHERE id = ?');
    const tx = db.transaction(() => { for (const p of plan) cambiados += upd.run(fecha_emision, p.descripcion_nueva, now, p.id).changes; });
    tx();
  }
  console.log(`[FORZAR FECHA] ${req.user.username} empresa=${empresa_id} ${desde}..${hasta} → ${revertir ? 'REVERTIR' : 'FchEmis ' + fecha_emision} (${cambiados} movs)`);
  res.json({ ok: true, total: cambiados, revertir: !!revertir });
});

app.post('/api/facturacion/crear-lote', requireAuth, (req, res) => {
  const { empresa_id, movimiento_ids, tipo_dte } = req.body;
  const empresaId = req.user.role === 'admin' ? empresa_id : req.user.empresa;
  if (checkEmpresaAdminOnly(req, res, empresaId)) return;
  const now = nowCL();
  const loteId = generateLoteId(empresaId);

  // Get movimientos — dos modos:
  // 1. Por IDs específicos (selección manual o por página)
  // 2. Por tipo_dte (todos los 'listo' de ese tipo en la empresa)
  let movs;
  if (tipo_dte && !movimiento_ids?.length) {
    // Modo tipo: traer TODOS los movimientos listo del tipo dado para esta empresa
    if (!empresaId) return res.status(400).json({ error: 'Empresa no especificada' });
    movs = db.prepare(
      `SELECT * FROM movimientos WHERE empresa_id = ? AND estado = 'listo' AND tipo_dte = ? ORDER BY fecha ASC, id ASC`
    ).all(empresaId, parseInt(tipo_dte));
  } else {
    const placeholders = (movimiento_ids || []).map(() => '?').join(',');
    if (!placeholders) return res.status(400).json({ error: 'Sin movimientos ni tipo_dte' });
    // SEGURIDAD: filtrar por empresa_id para impedir armar lote con movs cross-empresa.
    // Admin sin empresaId definido sigue restringido a la empresa que mandó en el body.
    if (!empresaId) return res.status(400).json({ error: 'Empresa no especificada' });
    movs = db.prepare(
      `SELECT * FROM movimientos WHERE id IN (${placeholders}) AND estado = 'listo' AND empresa_id = ? ORDER BY fecha ASC, id ASC`
    ).all(...movimiento_ids, empresaId);
  }

  if (movs.length === 0) return res.status(400).json({ error: 'No hay movimientos listos para facturar' });

  // ÚLTIMA LÍNEA DE DEFENSA: nunca armar lote con RUTs de socios/empresas propias.
  // Si alguno se coló hasta 'listo' (bug histórico del reclasificador), se marca
  // 'interno' aquí y NO entra al lote.
  const excluidos = movs.filter(m => esMovimientoInterno(m.rut_normalizado, m.nombre_origen, m.empresa_id));
  if (excluidos.length) {
    const idsExcl = new Set(excluidos.map(m => m.id));
    const updInt = db.prepare("UPDATE movimientos SET estado='interno', lote_id=NULL, updated_at=? WHERE id=?");
    for (const m of excluidos) updInt.run(now, m.id);
    console.warn(`[CREAR-LOTE] ${excluidos.length} movs con RUT interno excluidos del lote: ${excluidos.map(m => `#${m.id} ${m.rut || m.rut_normalizado}`).join(', ')}`);
    movs = movs.filter(m => !idsExcl.has(m.id));
    if (movs.length === 0) return res.status(400).json({ error: `Todos los movimientos seleccionados tienen RUT interno (socios/empresas propias) — fueron marcados como 'interno' y no se facturarán` });
  }

  const montoTotal = movs.reduce((s, m) => s + (m.monto_total || 0), 0);
  const ultimaFecha = maxFechaLote(movs);
  const nombre = `Lote ${ultimaFecha} ${movs.length} DTE`.trim();

  db.transaction(() => {
    // Create lote con nombre descriptivo
    db.prepare('INSERT INTO lotes_facturacion (lote_id, empresa_id, nombre, cantidad, monto_total, estado, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)')
      .run(loteId, empresaId, nombre, movs.length, montoTotal, 'pendiente', now, now);
    // Update movimientos
    const updStmt = db.prepare("UPDATE movimientos SET lote_id = ?, estado = 'en_lote', updated_at = ? WHERE id = ?");
    for (const m of movs) updStmt.run(loteId, now, m.id);
  })();

  res.json({
    ok: true, lote_id: loteId, nombre, cantidad: movs.length, monto_total: montoTotal,
    ...(excluidos.length ? { excluidos_internos: excluidos.length, aviso: `${excluidos.length} movimiento(s) con RUT interno (socios) fueron excluidos del lote y marcados como 'interno'` } : {})
  });
});

// Marcar movimientos como facturados manualmente (sin emitir vía API)
// Crea un lote registral "Marcado facturado manual" y pasa los movimientos a estado 'facturado'
app.post('/api/facturacion/marcar-manual', requireAuth, (req, res) => {
  const { empresa_id, movimiento_ids } = req.body;
  if (!Array.isArray(movimiento_ids) || !movimiento_ids.length)
    return res.status(400).json({ error: 'Sin movimientos' });
  const empresaId = req.user.role === 'admin' ? empresa_id : req.user.empresa;
  if (!empresaId) return res.status(400).json({ error: 'Empresa no especificada' });

  const now = nowCL();
  const loteId = generateLoteId(empresaId);
  const nombre = 'Marcado facturado manual';

  const placeholders = movimiento_ids.map(() => '?').join(',');
  // SEGURIDAD: filtrar por empresa_id para impedir marcar manual movs de otra empresa.
  const movs = db.prepare(
    `SELECT * FROM movimientos WHERE id IN (${placeholders}) AND estado = 'listo' AND empresa_id = ?`
  ).all(...movimiento_ids, empresaId);

  if (!movs.length) return res.status(400).json({ error: 'No hay movimientos listos para marcar' });

  const montoTotal = movs.reduce((s, m) => s + (m.monto_total || 0), 0);

  db.transaction(() => {
    db.prepare(
      'INSERT INTO lotes_facturacion (lote_id, empresa_id, nombre, cantidad, monto_total, estado, metodo, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)'
    ).run(loteId, empresaId, nombre, movs.length, montoTotal, 'facturado_manual', 'manual', now, now);

    const updStmt = db.prepare(
      "UPDATE movimientos SET lote_id = ?, estado = 'facturado', fecha_facturacion = ?, updated_at = ? WHERE id = ?"
    );
    for (const m of movs) updStmt.run(loteId, m.fecha || now, now, m.id);
  })();

  res.json({ ok: true, lote_id: loteId, nombre, cantidad: movs.length });
});

// Get lotes
app.get('/api/facturacion/lotes', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  let sql = 'SELECT * FROM lotes_facturacion';
  const params = [];
  if (empresaId) { sql += ' WHERE empresa_id = ?'; params.push(empresaId); }
  sql += ' ORDER BY id DESC';
  res.json(db.prepare(sql).all(...params));
});

// Eliminar lote (solo admin) — devuelve movimientos a estado 'listo'
app.delete('/api/facturacion/lotes/:lote_id', requireAuth, (req, res) => {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo administradores pueden eliminar lotes' });
  const loteId = req.params.lote_id;
  const lote = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  if (!lote) return res.status(404).json({ error: 'Lote no encontrado' });
  if (lote.estado === 'emitido') return res.status(400).json({ error: 'No se puede eliminar un lote ya emitido' });
  const now = nowCL();
  db.transaction(() => {
    db.prepare(`UPDATE movimientos SET estado = 'listo', lote_id = NULL, updated_at = ? WHERE lote_id = ?`).run(now, loteId);
    db.prepare(`DELETE FROM lotes_facturacion WHERE lote_id = ?`).run(loteId);
  })();
  console.log(`[LOTE DELETE] Lote ${loteId} eliminado por ${req.user.username}`);
  res.json({ ok: true, mensaje: `Lote eliminado. Los movimientos volvieron a estado "listo".` });
});

// Detalle de movimientos de un lote
app.get('/api/facturacion/lotes/:lote_id/movimientos', requireAuth, (req, res) => {
  // SEGURIDAD: validar que el lote pertenezca a la empresa del usuario (rol empresa).
  // lote_ids siguen formato enumerable empresaId-tsBase36-rnd → sin este check un
  // usuario rol=empresa podría leer movs (RUT, email, montos) de otra empresa.
  if (req.user.role !== 'admin') {
    const lote = db.prepare('SELECT empresa_id FROM lotes_facturacion WHERE lote_id = ?').get(req.params.lote_id);
    if (!lote) return res.status(404).json({ error: 'Lote no encontrado' });
    if (lote.empresa_id !== req.user.empresa) {
      return res.status(403).json({ error: 'Sin acceso a este lote' });
    }
  }
  const movs = db.prepare(
    `SELECT id, fecha, monto, monto_total, rut, razon_social, nombre_origen, tipo_dte,
            estado, banco_cartola, email_receptor, giro, direccion, comuna, ciudad,
            id_transferencia, id_compuesto, folio_dte, fecha_facturacion
     FROM movimientos WHERE lote_id = ? ORDER BY fecha ASC, id ASC`
  ).all(req.params.lote_id);
  res.json(movs);
});

// ── Preview de agrupación de boletas por RUT de un lote ──────────────────────
// Muestra cuántos DTE se emitirían con la agrupación activa (antes de emitir).
app.get('/api/facturacion/lotes/:lote_id/preview-agrupacion', requireAuth, async (req, res) => {
  const loteId = req.params.lote_id;
  const lote = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  if (!lote) return res.status(404).json({ error: 'Lote no encontrado' });
  // SEGURIDAD: rol empresa solo puede ver lotes de su propia empresa
  if (req.user.role !== 'admin' && lote.empresa_id !== req.user.empresa) {
    return res.status(403).json({ error: 'Sin acceso a este lote' });
  }
  const empresas = getAppData('empresas');
  const empresa = empresas[lote.empresa_id];
  if (!empresa) return res.status(404).json({ error: 'Empresa no encontrada' });

  const movs = db.prepare(
    `SELECT * FROM movimientos WHERE lote_id = ? AND estado IN ('en_lote','error','listo') ORDER BY fecha ASC, id ASC`
  ).all(loteId);
  if (!movs.length) return res.json({ ok: true, total_movimientos: 0, total_dte: 0, ahorro: 0, grupos: [] });

  await getUFCLP(todayCL()); // poblar caché UF del día (tiene fallback interno)
  const umbralCLP = umbralAgrupacionSyncCLP();
  const grupos = agruparMovsParaSF(movs, empresa, umbralCLP);
  const agruparActivo = empresa?.simplefactura?.agrupar_boletas !== false;
  const agruparFactDiaActivo = empresa?.proveedor_dte === 'haulmer'
    ? empresa?.haulmer?.agrupar_facturas_mismo_dia === true
    : empresa?.simplefactura?.agrupar_facturas_mismo_dia === true;

  res.json({
    ok: true,
    agrupar_activo: agruparActivo,
    agrupar_facturas_mismo_dia: agruparFactDiaActivo,
    total_movimientos: movs.length,
    total_dte: grupos.length,
    ahorro: movs.length - grupos.length,
    umbral_135uf_clp: umbralCLP,
    grupos: grupos.map(g => ({
      tipo_dte: g.tipoDte,
      rut: g.movs[0].rut || g.movs[0].rut_normalizado || '',
      razon_social: g.movs[0].razon_social || g.movs[0].nombre_origen || '',
      n_movs: g.movs.length,
      monto_total: g.monto_total,
      fechas: g.movs.map(m => m.fecha),
      mov_ids: g.movs.map(m => m.id)
    }))
  });
});

// Quitar un movimiento específico del lote (admin) — lo devuelve a estado 'listo'
// Útil cuando un documento tiene error OF-10 u otro y se quiere procesar por separado.
app.post('/api/facturacion/lotes/:lote_id/quitar-movimiento', requireAuth, (req, res) => {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo administradores' });
  const loteId   = req.params.lote_id;
  const movId    = parseInt(req.body.movimiento_id);
  if (!movId) return res.status(400).json({ error: 'movimiento_id requerido' });

  const lote = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  if (!lote) return res.status(404).json({ error: 'Lote no encontrado' });
  if (lote.estado === 'emitido') return res.status(400).json({ error: 'No se puede modificar un lote emitido' });

  const mov = db.prepare("SELECT * FROM movimientos WHERE id = ? AND lote_id = ?").get(movId, loteId);
  if (!mov) return res.status(404).json({ error: 'Movimiento no encontrado en este lote' });
  if (mov.estado === 'facturado') return res.status(400).json({ error: 'El movimiento ya está facturado' });

  const now = nowCL();
  db.transaction(() => {
    // Devolver movimiento a estado listo, desligarlo del lote
    db.prepare("UPDATE movimientos SET estado='listo', lote_id=NULL, updated_at=? WHERE id=?").run(now, movId);
    // Recalcular totales del lote
    const nuevaCantidad = Math.max(0, (lote.cantidad || 1) - 1);
    const nuevoMonto    = Math.max(0, (lote.monto_total || 0) - (mov.monto_total || mov.monto || 0));
    db.prepare("UPDATE lotes_facturacion SET cantidad=?, monto_total=?, updated_at=? WHERE lote_id=?")
      .run(nuevaCantidad, nuevoMonto, now, loteId);
  })();
  console.log(`[LOTE] Movimiento ${movId} quitado de lote ${loteId} por ${req.user.username}`);
  res.json({ ok: true, mensaje: 'Movimiento quitado del lote. Vuelve a "listo" en Facturación.' });
});

// ── SimpleFactura helpers ─────────────────────────────────────────────────────
// API pública documentada: https://documentacion.simplefactura.cl/
const SF_API  = 'https://api.simplefactura.cl';
// API backend (endpoints internos que no están en la doc pública pero aún funcionan)
const SF_BASE = 'https://backend.simplefactura.cl/api';

// Construye un cuerpo multipart/form-data manualmente como Buffer (más confiable
// que el FormData nativo de Node.js que puede fallar con Blob en fetch)
function buildMultipartBody(fileBuffer, fieldName, filename, mimeType, extraFields = {}) {
  const boundary = 'FacturaBoundary' + Date.now().toString(16) + Math.random().toString(16).slice(2, 10);
  const CRLF = '\r\n';
  const parts = [];

  // Campos de texto adicionales (p. ej. solicitudString)
  for (const [name, value] of Object.entries(extraFields)) {
    parts.push(Buffer.from(`--${boundary}${CRLF}Content-Disposition: form-data; name="${name}"${CRLF}${CRLF}${value}${CRLF}`, 'utf8'));
  }

  // Archivo
  const fileHeader = `--${boundary}${CRLF}Content-Disposition: form-data; name="${fieldName}"; filename="${filename}"${CRLF}Content-Type: ${mimeType}${CRLF}${CRLF}`;
  parts.push(Buffer.from(fileHeader, 'utf8'));
  parts.push(fileBuffer);
  parts.push(Buffer.from(`${CRLF}--${boundary}--${CRLF}`, 'utf8'));

  const body = Buffer.concat(parts);
  return { body, contentType: `multipart/form-data; boundary=${boundary}` };
}

// Decodifica el payload de un JWT de SimpleFactura (sin verificar firma)
function sfDecodeJwt(token) {
  try {
    return JSON.parse(Buffer.from(token.split('.')[1], 'base64').toString('utf8'));
  } catch(e) { return {}; }
}

// Cache de tokens por empresa (email → { token, expiresAt })
const sfTokenCache = {};

function sfTokenFromCache(email) {
  const cached = sfTokenCache[email];
  if (!cached) return null;
  // JWT exp claim: decode payload to check expiry (subtract 5 min margin)
  try {
    const payload = JSON.parse(Buffer.from(cached.token.split('.')[1], 'base64').toString());
    if (payload.exp && Date.now() / 1000 < payload.exp - 300) return cached.token;
  } catch(e) {
    // If can't decode, use time-based cache (23h)
    if (Date.now() < cached.expiresAt) return cached.token;
  }
  delete sfTokenCache[email];
  return null;
}

// Obtener token SF: prioridad → api_token directo → login email/password
// Si api_token está configurado se usa como Bearer directamente (APIs con clave estática).
// Si no, se hace login con email+password para obtener JWT temporal.
async function sfGetToken(email, password, apiToken) {
  // 0. Si hay API token estático, usarlo directamente como Bearer
  if (apiToken && apiToken.length > 10) {
    console.log(`[SF TOKEN] Usando API token estático para ${email}`);
    return apiToken;
  }

  // 1. Return cached token if still valid (login previo)
  const cached = sfTokenFromCache(email);
  if (cached) {
    console.log(`[SF TOKEN] Usando token en caché para ${email}`);
    return cached;
  }

  // 2. Fresh login — usar API pública documentada: POST /token con {email, password}
  const doLogin = async () => {
    console.log(`[SF LOGIN] POST ${SF_API}/token para ${email}`);
    const r = await fetch(`${SF_API}/token`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email, password })
    });
    const raw = await r.text();
    console.log(`[SF LOGIN] HTTP ${r.status} → ${raw.substring(0, 400)}`);
    let data;
    try { data = JSON.parse(raw); } catch(e) { throw new Error(`Login respuesta no-JSON (HTTP ${r.status}): ${raw.substring(0, 200)}`); }
    return { ok: r.ok, data, status: r.status };
  };

  let { ok, data, status } = await doLogin();

  // La API pública /token no tiene el problema de "sesión activa" del backend viejo,
  // pero manejamos errores generales de todas formas
  if (!ok && JSON.stringify(data || '').toLowerCase().includes('activa')) {
    console.log('[SF LOGIN] Sesión activa detectada, reintentando en 3s...');
    await new Promise(r => setTimeout(r, 3000));
    ({ ok, data, status } = await doLogin());
  }

  // La API pública devuelve accessToken (camelCase); manejar variantes por si acaso
  const accessToken = data?.accessToken || data?.access_token || data?.token;
  if (!accessToken) {
    const errors = data?.errors;
    const errDetail = Array.isArray(errors) ? errors.join('. ') : (typeof errors === 'object' ? JSON.stringify(errors) : errors);
    const errMsg = errDetail || data?.message || data?.data || JSON.stringify(data);
    throw new Error(`Login fallido (HTTP ${status}): ${errMsg}`);
  }

  // Guardar en caché (token dura 24h según docs, cacheamos 23h)
  sfTokenCache[email] = { token: accessToken, expiresAt: Date.now() + 23 * 60 * 60 * 1000 };
  console.log(`[SF TOKEN] Nuevo token guardado en caché para ${email} (${accessToken.substring(0,20)}...)`);
  return accessToken;
}

// Mantener compatibilidad con código existente
async function sfLogin(email, password) {
  return sfGetToken(email, password);
}

// Obtener sucursalId + emisorId desde SimpleFactura
// rutEmisorSF: RUT del emisor SF (ej. "77859376-9") — clave para cuentas multi-RUT
// manualSucursalId / manualEmisorId: IDs manuales configurados en la UI (bypass del lookup automático)
// Retorna { sucursalId, emisorId } y actualiza sfTokenCache[email]
async function sfGetSucursalId(email, password, nombreSucursal, rutEmisorSF, manualSucursalId, manualEmisorId) {
  // ── Atajo: IDs manuales configurados → usarlos directamente sin llamar a la API ──────────
  if (manualSucursalId && manualEmisorId) {
    console.log(`[SF SUCURSAL] ✓ Usando IDs manuales configurados: sucursalId=${manualSucursalId.substring(0,8)}..., emisorId=${manualEmisorId.substring(0,8)}...`);
    const token = sfTokenCache[email]?.token || await sfGetToken(email, password);
    if (sfTokenCache[email]) {
      sfTokenCache[email].sucursalId = manualSucursalId;
      sfTokenCache[email].emisorId   = manualEmisorId;
    }
    return manualSucursalId;
  }

  const token = sfTokenCache[email]?.token || await sfGetToken(email, password);

  // ── Paso 0: Extraer emisorId directamente desde los claims del JWT ──────────
  // Para cuentas directas (no-reseller) el JWT lleva el emisorId del dueño de la cuenta.
  const jwtClaims = sfDecodeJwt(token);
  // SF puede usar distintos nombres de campo según la versión de la API
  // IMPORTANTE: SF usa "nameid" (claim estándar .NET) como el EmisorId del emisor autenticado
  const jwtEmisorId = jwtClaims?.EmisorId || jwtClaims?.emisorId
    || jwtClaims?.Emisor_Id || jwtClaims?.emisor_id
    || jwtClaims?.IdEmisor  || jwtClaims?.id_emisor
    || jwtClaims?.nameid    || null;  // <-- nameid es el emisorId en JWT de SimpleFactura
  console.log(`[SF JWT] claims keys: ${Object.keys(jwtClaims).join(', ')}`);
  console.log(`[SF JWT] nameid: ${jwtClaims?.nameid}, jwtEmisorId resuelto: ${jwtEmisorId}`);

  try {
    // ── Paso 1: Intentar obtener las sucursales del emisor del JWT primero ─────
    // Esto es clave para cuentas directas donde el dueño NO aparece en la lista general.
    let lista = [];

    if (jwtEmisorId) {
      const respJwt = await fetch(`${SF_BASE}/Sucursal/list/filter?EmisorId=${jwtEmisorId}`, {
        method: 'GET',
        headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json' }
      });
      if (respJwt.ok) {
        const rawJwt = await respJwt.text();
        const bodyJwt = JSON.parse(rawJwt);
        const listaJwt = Array.isArray(bodyJwt) ? bodyJwt : (Array.isArray(bodyJwt?.data) ? bodyJwt.data : []);
        if (listaJwt.length > 0) {
          console.log(`[SF SUCURSAL] ${listaJwt.length} sucursales del emisor JWT (EmisorId=${jwtEmisorId.substring(0,8)}...):`);
          listaJwt.forEach(s => console.log(`  "${s.nombre||s.Nombre}" | rutEmisor: ${s.rutEmisor||s.RutEmisor||''} | sucursalId: ${(s.sucursalId||s.SucursalId||'').substring(0,8)}...`));
          lista = listaJwt;
        }
      }
    }

    // ── Paso 2: Si no encontramos nada con el JWT, buscar en la lista general ──
    if (lista.length === 0) {
      const resp = await fetch(`${SF_BASE}/Sucursal/list/filter`, {
        method: 'GET',
        headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json' }
      });
      const raw = await resp.text();
      if (!resp.ok) throw new Error(`HTTP ${resp.status}: ${raw.substring(0, 200)}`);
      const body = JSON.parse(raw);
      lista = Array.isArray(body) ? body : (Array.isArray(body?.data) ? body.data : []);
      console.log(`[SF SUCURSAL] ${lista.length} sucursales en lista general:`);
      lista.forEach(s => console.log(`  "${s.nombre||s.Nombre}" | emisor: "${s.emisorNombre||s.EmisorNombre||''}" | rutEmisor: ${s.rutEmisor||s.RutEmisor||''} | emisorId: ${(s.emisorId||s.EmisorId||'').substring(0,8)}... | sucursalId: ${(s.sucursalId||s.SucursalId||'').substring(0,8)}...`));
    }

    let match = null;

    // 1. Match por RUT del emisor SF (campo rut_emisor_sf en config)
    if (rutEmisorSF) {
      const rutLimpio = rutEmisorSF.replace(/[.\-]/g, '').toLowerCase();
      match = lista.find(s => {
        const rut = ((s.rutEmisor || s.RutEmisor || '').toString()).replace(/[.\-]/g, '').toLowerCase();
        const nombre = (s.emisorNombre || s.EmisorNombre || '').toLowerCase();
        return rut === rutLimpio || nombre.replace(/[.\-\s]/g,'').toLowerCase().includes(rutLimpio);
      });
      if (match) console.log(`[SF SUCURSAL] ✓ Match por RUT "${rutEmisorSF}" → emisor "${match.emisorNombre||match.EmisorNombre}"`);
    }

    // 2. Match por emisorId del JWT en la lista general (para cuentas directas)
    if (!match && jwtEmisorId) {
      match = lista.find(s => (s.emisorId || s.EmisorId || '') === jwtEmisorId);
      if (match) console.log(`[SF SUCURSAL] ✓ Match por JWT emisorId en lista general`);
    }

    // 3. Match por nombre de sucursal
    if (!match && nombreSucursal) {
      const nombreBuscar = nombreSucursal.toLowerCase().trim();
      match = lista.find(s => (s.nombre || s.Nombre || '').toLowerCase().trim() === nombreBuscar);
      if (match) console.log(`[SF SUCURSAL] ✓ Match por nombre sucursal "${nombreSucursal}"`);
    }

    // 4. Fallback: primera activa
    if (!match) {
      match = lista.find(s => s.activa !== false) || lista[0] || null;
      if (match) console.log(`[SF SUCURSAL] ⚠ Fallback a primera sucursal: "${match.nombre||match.Nombre}" (emisor: "${match.emisorNombre||match.EmisorNombre}")`);
    }

    if (!match && !jwtEmisorId) throw new Error('No se encontraron sucursales en SimpleFactura');

    const uuid = match
      ? (match.sucursalId || match.SucursalId)
      : null;

    // Prioridad emisorId: 1) desde match en lista, 2) desde JWT claims
    const emisorId = (match ? (match.emisorId || match.EmisorId || null) : null) || jwtEmisorId || null;
    console.log(`[SF SUCURSAL] → sucursalId: ${uuid}, emisorId: ${emisorId} (fuente: ${match ? 'lista' : 'JWT'})`);

    // Actualizar cache con los valores correctos para este emisor
    if (sfTokenCache[email]) {
      sfTokenCache[email].sucursalId = uuid;
      sfTokenCache[email].emisorId   = emisorId;
    }

    return uuid;
  } catch (err) {
    console.error('[SF SUCURSAL] Error al obtener sucursalId:', err.message);
    return null;
  }
}

// ── CSV helper (formato oficial SimpleFactura, semicolon-separated con BOM) ───
// Formato oficial SF: exactamente 39 columnas — NO agregar columnas extra aquí
// Formato CSV de ejemplo descargado desde app.simplefactura.cl → Ventas → Factura Masiva → Ejemplos CSV
// 39 columnas oficiales + 3 columnas de tracking interno (ID Transferencia, Cartola, Id Compuesto)
const SF_CSV_HEADERS = [
  'Id','TipoDte','FmaPago','FechaEmision','Vencimiento','RutRecep','GiroRecep','Contacto','CorreoRecep',
  'DirRecep','CmnaRecep','CiudadRecep','RazonSocialRecep','DirDest','CmnaDest','CiudadDest',
  'ReferenciaTpoDocRef','ReferenciaFolioRef','ReferenciaFchRef','ReferenciaRazonRef','ReferenciaCodigo',
  'CodigoProducto','NombreProducto','DescripcionProducto','CantidadProducto','PrecioProducto',
  'UnidadMedidaProducto','DescuentoProducto','RecargoProducto','RebajaAvaluo','IndicadorExento',
  'TotalProducto','GlosaDR','TpoMov','TpoValor','ValorDR','ValorOtrMnda','IndExeDR','Correo',
  'ID Transferencia','Cartola','Id Compuesto'
];

function rutParaSF(rut) {
  // Formato SimpleFactura CSV: sin puntos, con guión (ej: 77653656-3).
  // Acepta cualquier input: con/sin puntos, con/sin guión, con espacios, mayúsculas.
  // Si viene ya normalizado (solo dígitos+K), inserta el guión antes del DV.
  if (!rut) return '';
  const clean = String(rut).replace(/[.\s]/g, '').toUpperCase();
  if (!clean) return '';
  if (clean.includes('-')) return clean; // ya tiene guión
  // Sin guión → último char es DV, lo separamos
  if (clean.length < 2) return clean;
  return clean.slice(0, -1) + '-' + clean.slice(-1);
}

// Formato RUT con puntos para Credenciales (registro interno SimpleFactura: "77.859.376-9")
function rutConPuntos(rut) {
  if (!rut) return '';
  const clean = rut.replace(/\./g, ''); // asegurar sin puntos primero
  const dash = clean.lastIndexOf('-');
  if (dash < 0) return rut; // sin guión, devolver tal cual
  const num = clean.substring(0, dash);
  const dv  = clean.substring(dash + 1);
  // insertar punto cada 3 dígitos desde la derecha
  const formatted = num.replace(/\B(?=(\d{3})+(?!\d))/g, '.');
  return `${formatted}-${dv}`;
}

// Fecha ISO con la que se EMITE el DTE de un movimiento: la forzada si existe,
// si no la fecha del movimiento bancario.
function fechaEmisionMov(m) {
  const f = String(m?.fecha_emision_forzada || '').trim();
  return /^\d{4}-\d{2}-\d{2}$/.test(f) ? f : (m?.fecha || '');
}

function fechaParaSF(fechaISO) {
  // DB guarda YYYY-MM-DD, SimpleFactura espera DD-MM-YYYY
  if (!fechaISO) return todayCL().split('-').reverse().join('-');
  const parts = fechaISO.split('-');
  if (parts.length === 3) return `${parts[2]}-${parts[1]}-${parts[0]}`;
  return fechaISO; // si ya está en otro formato, devolver tal cual
}

function escaparCsvSF(val) {
  // Eliminar CR/LF que rompen filas CSV (e.g. emails con newline al final)
  const s = String(val ?? '').replace(/[\r\n\t]/g, ' ').trim();
  // Envolver en comillas si contiene punto y coma o comillas
  if (s.includes(';') || s.includes('"')) return `"${s.replace(/"/g, '""')}"`;
  return s;
}

// ── AGRUPACIÓN DE BOLETAS POR RUT ─────────────────────────────────────────────
// Junta los movimientos de boleta (39/41) de un mismo RUT en UN solo DTE
// multi-ítem (cada movimiento = 1 línea de detalle con su fecha). Reduce la
// cantidad de documentos emitidos (plan SF 2000 DTE/mes por empresa).
// Reglas:
//   - Solo boletas (39/41). Facturas (33/34) siguen 1 movimiento = 1 DTE.
//   - Solo movimientos del MISMO mes calendario (YYYY-MM de m.fecha).
//   - Guarda Ley 21.713: si al sumar un mov el grupo superaría 135 UF, se
//     cierra el grupo y se abre otro para el mismo RUT (se parte en 2 boletas).
//   - Configurable por empresa: simplefactura.agrupar_boletas (default: ON).
// Devuelve: [{ tipoDte, movs: [...], monto_total }] en orden de aparición.
// Orden cronológico de emisión (20-ago-2026): los movimientos se procesan de la
// fecha de transferencia más antigua a la más nueva, y los DTE resultantes se
// emiten en ese mismo orden. Así los folios (correlativos) que asigna SF/Haulmer
// quedan alineados con la fecha: un cliente nunca ve un folio mayor en una
// transferencia más antigua que en una más reciente. Aplica a TODAS las empresas
// porque todos los caminos de emisión/preview/CSV pasan por agruparMovsParaSF.
function ordenarMovsCronologico(movs) {
  return [...movs].sort((a, b) => {
    const fa = String(fechaEmisionMov(a) || ''), fb = String(fechaEmisionMov(b) || '');
    if (fa !== fb) return fa < fb ? -1 : 1;
    const ta = String(a.fecha || ''), tb = String(b.fecha || '');
    if (ta !== tb) return ta < tb ? -1 : 1;
    return (a.id || 0) - (b.id || 0);
  });
}

function fechaDocGrupo(g) {
  return g.movs.reduce((mx, m) => { const f = String(fechaEmisionMov(m) || ''); return f > mx ? f : mx; }, '');
}

function agruparMovsParaSF(movsIn, empresa, umbralCLP) {
  const sf = empresa?.simplefactura || {};
  const agruparOn = sf.agrupar_boletas !== false && sf.agrupar_boletas !== 'false';
  const grupos = [];
  const abiertos = new Map(); // clave tipoDte|rut|mes -> grupo abierto
  // (20-ago-2026) Agrupación de FACTURAS EXENTAS (34) del MISMO DÍA para empresas
  // con Open Factura (Haulmer). Opt-in: empresa.haulmer.agrupar_facturas_mismo_dia.
  // Independiente de la agrupación de boletas: no altera el comportamiento anterior
  // cuando el flag está apagado (default) ni para empresas SimpleFactura.
  // Extensión: también disponible para empresas SimpleFactura vía
  // empresa.simplefactura.agrupar_facturas_mismo_dia (default OFF). El CSV masivo
  // SF ya soporta documentos multi-línea (mismo Id), igual que las boletas agrupadas.
  const esHaulmer = empresa?.proveedor_dte === 'haulmer';
  const hm = empresa?.haulmer || {};
  const flagFactDia = esHaulmer ? hm.agrupar_facturas_mismo_dia : sf.agrupar_facturas_mismo_dia;
  const agruparFactDia = (flagFactDia === true || flagFactDia === 'true');
  const abiertosFactDia = new Map(); // clave 34|rut|YYYY-MM-DD -> grupo
  const movs = ordenarMovsCronologico(movsIn);
  for (const m of movs) {
    const tipoDte  = resolverTipoDte(m.empresa_id, empresa, m.rut_normalizado);
    const esBoleta = (tipoDte === 39 || tipoDte === 41);
    const rut      = String(m.rut_normalizado || '').trim();
    const mes      = String(m.fecha || '').substring(0, 7); // YYYY-MM
    const monto    = Number(m.monto_total) || 0;
    if (agruparFactDia && tipoDte === 34 && rut) {
      const dia = String(m.fecha || '').substring(0, 10); // YYYY-MM-DD
      if (dia.length === 10) {
        const claveDia = `34|${rut}|${dia}`;
        let gd = abiertosFactDia.get(claveDia);
        if (!gd) {
          gd = { tipoDte, movs: [], monto_total: 0, mismo_dia: true };
          grupos.push(gd);
          abiertosFactDia.set(claveDia, gd);
        }
        gd.movs.push(m);
        gd.monto_total += monto;
        continue;
      }
    }
    if (!agruparOn || !esBoleta || !rut || mes.length < 7) {
      grupos.push({ tipoDte, movs: [m], monto_total: monto });
      continue;
    }
    const clave = `${tipoDte}|${rut}|${mes}`;
    let g = abiertos.get(clave);
    // Ley 21.713: no dejar que un grupo supere 135 UF al agregar este mov
    if (g && umbralCLP > 0 && (g.monto_total + monto) > umbralCLP) {
      abiertos.delete(clave);
      g = null;
    }
    if (!g) {
      g = { tipoDte, movs: [], monto_total: 0 };
      grupos.push(g);
      abiertos.set(clave, g);
    }
    g.movs.push(m);
    g.monto_total += monto;
  }
  // Ordenar los DTE por su fecha de documento (última transf. del grupo) ascendente;
  // empate → por id del primer movimiento. Sort de JS es estable.
  grupos.sort((a, b) => {
    const fa = fechaDocGrupo(a), fb = fechaDocGrupo(b);
    if (fa !== fb) return fa < fb ? -1 : 1;
    return (a.movs[0].id || 0) - (b.movs[0].id || 0);
  });
  return grupos;
}

// Umbral 135 UF en CLP sin llamada de red (usa caché de getUFCLP si existe).
// El endpoint de emisión llama antes a getUFCLP(todayCL()) para poblar la caché.
function umbralAgrupacionSyncCLP() {
  const hoy = todayCL().substring(0, 10);
  const uf = _ufCache[hoy] || 38500; // fallback conservador
  return Math.round(UMBRAL_LEY_21713_UF * uf);
}

// ── Texto estándar del ítem DTE (definición Hernán, sep-2026 v2) ─────────────
// Línea 1 (nombre):       "Paquete Activo Digital"
// Línea 2 (descripción):  "Venta Activo Digital Stablecoin (USDT), transferencia a Banco SANTANDER (Transf. DD-MM-YYYY)"
// Objetivo: que el contribuyente reconozca su transferencia y no crea que se
// le está cobrando otro servicio.
// - El banco sale de la cartola del movimiento (SANTANDER, BCI, ESTADO, CHILE...);
//   se evita duplicar la palabra Banco ('BANCO ESTADO' → 'Banco ESTADO').
// - La fecha es SIEMPRE la fecha REAL de la transferencia (m.fecha), también en
//   boletas de 1 solo movimiento y aunque el DTE se emita con fecha forzada.
// - Este texto MANDA sobre nombre_item/descripcion_item guardados en el mov y
//   sobre los defaults de config: es el estándar único para todos los DTE.
// - itemDteTextoCorto: variante ≤80 chars para campos de una sola línea (CSV
//   Haulmer manual) — acorta la fecha y, si aún excede, quita "transferencia a".
function bancoItemDte(m) {
  const bancoRaw = String(m?.banco_cartola || m?.banco_origen || '').trim();
  return bancoRaw.replace(/^BANCO\s+/i, '').toUpperCase();
}
function itemDteNombre(m) {
  return 'Paquete Activo Digital';
}
function fechaItemDte(m) {
  const f = String(m?.fecha || '').trim();
  return /^\d{4}-\d{2}-\d{2}/.test(f) ? fechaParaSF(f.substring(0, 10)) : '';
}
// ── Operacion C2C en la glosa: consulta al TERMINAL el N de operacion por documento ──
// Al emitir, por cada grupo (folio) pregunta al terminal la orden C2C inequivoca que
// corresponde al TOTAL del documento (cubre pago 1:1 y pago dividido). Best-effort: si el
// terminal no responde o el cruce no es inequivoco, el documento se emite sin operacion.
async function _stampOrdenEnGrupos(grupos, empresaId) {
  try {
    const key = process.env.TERMINAL_INTEGRATION_KEY || '';
    if (!key || !empresaId || !Array.isArray(grupos) || !grupos.length) return;
    const base = (process.env.TERMINAL_BASE || 'https://terminal.tscapitalchile.app').replace(/\/+$/, '');
    for (const g of grupos) {
      try {
        const m0 = (g.movs && g.movs[0]) || {};
        const monto = Math.round(Number(g.monto_total) || (g.movs || []).reduce((s, m) => s + (Number(m.monto_total) || 0), 0) || 0);
        const fecha = String((g.movs || []).reduce((mx, m) => { const f = String(m.fecha || '').substring(0, 10); return f > mx ? f : mx; }, '') || '').substring(0, 10);
        const rut = String(m0.rut_normalizado || m0.rut || '').trim();
        const nombre = String(m0.razon_social || m0.nombre_origen || '').trim();
        if (!monto || !/^\d{4}-\d{2}-\d{2}$/.test(fecha)) continue;
        const qs = 'empresa_id=' + encodeURIComponent(empresaId) + '&monto=' + monto + '&fecha=' + encodeURIComponent(fecha) + '&rut=' + encodeURIComponent(rut) + '&nombre=' + encodeURIComponent(nombre);
        const r = await fetch(base + '/api/c2c/orden-por-pago?' + qs, { headers: { 'x-integration-key': key }, signal: AbortSignal.timeout(8000) });
        if (!r.ok) continue;
        const j = await r.json();
        if (j && j.ok && j.orderNo) {
          const op = String(j.orderNo);
          for (const m of (g.movs || [])) { m._orden_no = op; try { if (m.id) db.prepare("UPDATE movimientos SET orden_no=? WHERE id=?").run(op, m.id); } catch (_) {} }
        }
      } catch (e) { /* best-effort por grupo */ }
    }
  } catch (e) { /* best-effort */ }
}
function itemDteTexto(m) {
  const banco = bancoItemDte(m);
  const base = banco
    ? `Venta Activo Digital Stablecoin (USDT), transferencia a Banco ${banco}`
    : 'Venta Activo Digital Stablecoin (USDT), transferencia a Banco';
  const fechaTx = fechaItemDte(m);
  const conFecha = fechaTx ? `${base} (Transf. ${fechaTx})` : base;
  const op = String((m && (m._orden_no || m.orden_no)) || '').trim();
  return op ? `${conFecha} · Operación ${op}` : conFecha;
}
function itemDteTextoCorto(m, maxLen = 80) {
  const op = String((m && (m._orden_no || m.orden_no)) || '').trim();
  const full = itemDteTexto(m);
  if (full.length <= maxLen) return full;
  const banco = bancoItemDte(m);
  const fechaTx = fechaItemDte(m);
  if (op) {
    const cOp = `Activo Digital USDT${fechaTx ? ` (${fechaTx})` : ''} · Op. ${op}`;
    if (cOp.length <= maxLen) return cOp;
    return (`Op. ${op}`).substring(0, maxLen);
  }
  const compacto = `Venta Activo Digital Stablecoin (USDT), transferencia a Banco ${banco}${fechaTx ? ` (${fechaTx})` : ''}`;
  if (compacto.length <= maxLen) return compacto;
  const minimo = `Venta Activo Digital Stablecoin (USDT), Banco ${banco}${fechaTx ? ` (${fechaTx})` : ''}`;
  return minimo.substring(0, maxLen);
}

// Genera las filas CSV desde grupos: filas con el MISMO Id = mismo DTE con
// varias líneas de detalle (formato masivo SF). Los campos de encabezado del
// documento (fechas, receptor) se repiten idénticos en cada fila del grupo.
function buildSfCsvRowsAgrupado(grupos, empresa) {
  const rows = [];
  grupos.forEach((g, gi) => {
    const id = gi + 1;
    const m0 = g.movs[0];
    // Fecha del documento: la ÚLTIMA fecha de movimiento del grupo (1 mov = su fecha).
    // Si el movimiento tiene fecha_emision_forzada, ésta manda sobre m.fecha.
    const fechaDocISO = g.movs.reduce((mx, m) => { const f = fechaEmisionMov(m); return (f && f > mx) ? f : mx; }, fechaEmisionMov(m0));
    const fechaDoc = fechaParaSF(fechaDocISO);
    // Solo enviar email cuando el cliente tenga correo propio en BD.
    // Sin fallback al email_facturacion del emisor para evitar que SF te mande
    // el DTE a TI en lugar de al cliente real.
    const correoRecep = (g.movs.find(m => m.email_receptor) || {}).email_receptor || '';
    // Campos del receptor — basados en el formato oficial de los CSVs de ejemplo
    // GiroRecep, CiudadRecep pueden ir vacíos (SF los acepta); sólo RazonSocial y DirRecep requieren valor
    const razonSocial = (m0.razon_social || m0.nombre_origen || '').substring(0, 100);
    const giro        = (m0.giro || '').substring(0, 80);
    const direccion   = (m0.direccion || 'NO INFORMADO').substring(0, 100);
    const comuna      = m0.comuna || '';
    const ciudad      = m0.ciudad || '';
    const multi       = g.movs.length > 1;

    for (const m of g.movs) {
      // Texto estándar del ítem: "Activo Digital, transferencia a Banco X (Transf. DD-MM-YYYY)".
      // Siempre con la fecha REAL de la transferencia (m.fecha) — también en boletas de
      // 1 movimiento y cuando el DTE se emite con fecha forzada. Ignora deliberadamente
      // nombre_item/descripcion_item guardados (texto antiguo "Venta paquete...").
      const descripcion = itemDteTexto(m).substring(0, 1000);
      rows.push([
        id,                       // Id: mismo Id = mismo documento (multi-detalle)
        g.tipoDte,
        1,                        // FmaPago: contado
        fechaDoc,                 // FechaEmision DD-MM-YYYY (única por documento)
        fechaDoc,                 // Vencimiento (igual a emisión)
        rutParaSF(m0.rut_normalizado || m0.rut),  // RutRecep desde normalizado (siempre limpio) o fallback
        giro,
        'NO INFORMADO',           // Contacto
        correoRecep,              // CorreoRecep
        direccion,
        comuna,
        ciudad,
        razonSocial,
        '', '', '',               // DirDest, CmnaDest, CiudadDest
        '', '', '', '', '',       // Referencias (vacías)
        '',                       // CodigoProducto
        itemDteNombre(m).substring(0, 80),
        descripcion,
        1,                        // CantidadProducto
        m.monto_total || 0,       // PrecioProducto
        'UNID',
        0, 0, 0,                  // Descuento, Recargo, RebajaAvaluo
        1,                        // IndicadorExento=1 (tipos 34 y 41 son AMBOS exentos)
        m.monto_total || 0,       // TotalProducto
        '', '', '', '', '', '',   // GlosaDR, TpoMov, TpoValor, ValorDR, ValorOtrMnda, IndExeDR
        correoRecep,              // Correo (col 39)
        m.id_transferencia || '', // ID Transferencia (col 40 — tracking)
        m.banco_cartola || '',    // Cartola (col 41 — tracking)
        m.id_compuesto || ''      // Id Compuesto (col 42 — tracking)
      ]);
    }
  });
  return rows;
}

// Wrapper retro-compatible: agrupa internamente, así TODOS los caminos
// (emisión API, preview CSV, exports manuales) generan el mismo CSV agrupado.
function buildSfCsvRows(movs, empresa) {
  return buildSfCsvRowsAgrupado(agruparMovsParaSF(movs, empresa, umbralAgrupacionSyncCLP()), empresa);
}

function buildSfCsvContentAgrupado(grupos, empresa) {
  let csv = SF_CSV_HEADERS.join(';') + '\n';
  for (const row of buildSfCsvRowsAgrupado(grupos, empresa)) {
    csv += row.map(escaparCsvSF).join(';') + '\n';
  }
  return '\uFEFF' + csv; // BOM UTF-8 para compatibilidad Excel/SimpleFactura
}

function buildSfCsvContent(movs, empresa) {
  return buildSfCsvContentAgrupado(agruparMovsParaSF(movs, empresa, umbralAgrupacionSyncCLP()), empresa);
}

// Alias para compatibilidad con el endpoint de emisión vía API
function buildSfCsv(movs, empresa) {
  return buildSfCsvContent(movs, empresa);
}

// ══════════════════════════════════════════════════════════════════════════════
// MÓDULO: OPEN FACTURA (HAULMER) — TS CAPITAL
// API Key: configurada en empresa.haulmer.api_key
// Docs: https://docs.haulmer.com/
// ══════════════════════════════════════════════════════════════════════════════

// Haulmer CSV format (semicolon-separated, 2-row header, no BOM needed)
// Formato exacto obtenido de archivos CSV de TS Capital: Boletas 1 - Febrero 2026 TS.csv
const HAULMER_CSV_ROW1  = 'generales;;;;;receptor;;;;;detalles;;;totales;;;';
const HAULMER_CSV_ROW2  = [
  'Tipo de documento (*)',
  'Fecha de emisión (*)',
  'Tipo de venta (*)',
  'Forma de pago (*)',
  'Tipo de servicio (*)',
  'RUT Receptor (*)',
  'Razón Social (*)',
  'Giro (*)',
  'Dirección (*)',
  'Comuna (*)',
  'Nombre de Item (*)',
  'Cantidad (*)',
  'Precio (*)',
  'Monto Neto (*)',
  'Monto Exento (*)',
  'Monto IVA (*)',
  'Monto Total (*)'
].join(';');

function escaparCsvHaulmer(val) {
  // Eliminar CR/LF que rompen filas CSV
  const s = String(val ?? '').replace(/[\r\n\t]/g, ' ').trim();
  // Envolver en comillas si contiene punto y coma o comillas
  if (s.includes(';') || s.includes('"')) return `"${s.replace(/"/g, '""')}"`;
  return s;
}

// Formato fecha DD-MM-YYYY para exportación Excel
// Acepta: YYYY-MM-DD, YYYY-MM-DDTHH:MM:SS, DD/MM/YYYY, DD-MM-YYYY, DD/MM/YYYY HH:MM
function formatoFechaDDMMYYYY(fecha) {
  if (!fecha) return '';
  const s = String(fecha).trim().split('T')[0].split(' ')[0]; // quitar hora si hay
  // YYYY-MM-DD
  if (/^\d{4}-\d{2}-\d{2}$/.test(s)) {
    const [y, m, d] = s.split('-');
    return `${d}-${m}-${y}`;
  }
  // DD/MM/YYYY
  if (/^\d{1,2}\/\d{1,2}\/\d{4}$/.test(s)) {
    const [d, m, y] = s.split('/');
    return `${d.padStart(2,'0')}-${m.padStart(2,'0')}-${y}`;
  }
  // DD-MM-YYYY (ya está en el formato correcto)
  if (/^\d{1,2}-\d{1,2}-\d{4}$/.test(s)) {
    const [d, m, y] = s.split('-');
    return `${d.padStart(2,'0')}-${m.padStart(2,'0')}-${y}`;
  }
  return s; // fallback
}

// Formato fecha para Haulmer: YYYY-MM-DD
function fechaParaHaulmer(fechaISO) {
  if (!fechaISO) return new Date().toISOString().slice(0,10);
  // Si viene DD/MM/YYYY
  if (/^\d{1,2}\/\d{1,2}\/\d{4}/.test(String(fechaISO))) {
    const [d,m,y] = String(fechaISO).split('/');
    return `${y}-${m.padStart(2,'0')}-${d.padStart(2,'0')}`;
  }
  return String(fechaISO).slice(0,10);
}

function buildHaulmerCsvContent(movs, empresa) {
  const email = empresa.email_facturacion || 'facturas@tscapitalchile.cl';
  const nombreItem = empresa.nombre_item_default || 'Venta Activo Digital. Transferencia a Banco';
  let csv = HAULMER_CSV_ROW1 + '\n' + HAULMER_CSV_ROW2 + '\n';
  for (const m of movs) {
    const tipoDte = resolverTipoDte(m.empresa_id, empresa, m.rut_normalizado);
    const fecha   = fechaParaHaulmer(m.fecha);
    const rut     = m.rut ? m.rut : '';   // con puntos y guión
    const razon   = (m.razon_social || m.nombre_origen || '').substring(0, 100);
    const giro    = (m.giro || 'NO INFORMADA').substring(0, 80);
    const dir     = (m.direccion || 'NO INFORMADA').substring(0, 100);
    const comuna  = m.comuna || 'NO INFORMADA';
    const monto   = Math.round(m.monto_total || m.monto || 0);
    // Texto estándar del ítem (con fecha real de la transferencia) — ver itemDteTexto
    const itemNombre = itemDteTextoCorto(m, 80);

    const row = [
      tipoDte,                    // 34 o 41
      fecha,                      // YYYY-MM-DD
      ' Ventas del Giro',
      ' Contado',
      '',                         // Tipo de servicio (vacío para TS Capital)
      rut,
      razon,
      giro,
      dir,
      comuna,
      itemNombre,                 // Nombre de Item
      1,                          // Cantidad
      monto,                      // Precio
      0,                          // Monto Neto
      monto,                      // Monto Exento
      0,                          // Monto IVA
      monto                       // Monto Total
    ];
    csv += row.map(escaparCsvHaulmer).join(';') + '\n';
  }
  // BOM UTF-8 para compatibilidad Excel
  return '\uFEFF' + csv;
}

// ── Exportar CSV formato Haulmer para un lote ─────────────────────────────────
app.get('/api/facturacion/exportar-haulmer-csv/:lote_id', requireAuth, (req, res) => {
  const loteId = req.params.lote_id;
  const movs = db.prepare('SELECT * FROM movimientos WHERE lote_id = ?').all(loteId);
  if (!movs.length) return res.status(404).json({ error: 'Lote sin movimientos' });

  const empresas = getAppData('empresas');
  const lote     = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  const empresa  = empresas[lote?.empresa_id] || {};

  const csv = buildHaulmerCsvContent(movs, empresa);
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="Haulmer_${lote?.empresa_id}_${loteId}.csv"`);
  res.send(csv);
});

// ── Exportar CSV Haulmer para selección manual (sin lote) ─────────────────────
app.post('/api/facturacion/exportar-haulmer-seleccion', requireAuth, (req, res) => {
  const { movimiento_ids, empresa_id } = req.body;
  const empresaId = req.user.role === 'admin' ? empresa_id : req.user.empresa;
  if (!movimiento_ids?.length) return res.status(400).json({ error: 'Sin movimientos seleccionados' });

  const placeholders = movimiento_ids.map(() => '?').join(',');
  const movs = db.prepare(`SELECT * FROM movimientos WHERE id IN (${placeholders})`).all(...movimiento_ids);
  const empresa = getAppData('empresas')?.[empresaId] || {};

  const csv = buildHaulmerCsvContent(movs, empresa);
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="Haulmer_${empresaId}_seleccion.csv"`);
  res.send(csv);
});

// ── Emitir DTE vía Open Factura (Haulmer) API ────────────────────────────────
// Haulmer acepta JSON individual o CSV masivo. Usamos JSON masivo (array de DTEs).
// Endpoint: POST https://api.haulmer.com/v2/dte/document
// Auth header: apikey: <api_key>

// ── Helper UF para Ley 21.713 (boletas > 135 UF requieren MedioPago + correo/tel) ──
// Fuente: mindicador.cl (gratis, sin auth). Cache por dia en memoria.
const _ufCache = {};
async function getUFCLP(fechaYYYYMMDD) {
  if (!fechaYYYYMMDD || fechaYYYYMMDD.length < 10) return 38500; // fallback abril 2026
  const key = fechaYYYYMMDD.substring(0, 10);
  if (_ufCache[key]) return _ufCache[key];
  try {
    const [y, m, d] = key.split('-');
    const url = `https://mindicador.cl/api/uf/${d}-${m}-${y}`;
    const resp = await fetch(url, { signal: AbortSignal.timeout(5000) });
    const json = await resp.json();
    const valor = json?.serie?.[0]?.valor;
    if (valor && valor > 1000) {
      _ufCache[key] = valor;
      return valor;
    }
  } catch(e) {
    console.warn(`[UF] Error fetch ${fechaYYYYMMDD}: ${e.message} - usando fallback`);
  }
  return 38500; // fallback razonable abril 2026
}

const UMBRAL_LEY_21713_UF = 135; // Boletas con monto > 135 UF requieren campos extra

app.post('/api/facturacion/emitir-haulmer/:lote_id', requireAuth, async (req, res) => {
  const loteId  = req.params.lote_id;
  if (!lockEmision(loteId, res)) {
    return res.status(409).json({ ok: false, error: 'Este lote ya se está emitiendo. Espera a que termine el proceso actual antes de reintentar.' });
  }
  const lote    = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  if (!lote) return res.status(404).json({ error: 'Lote no encontrado' });
  if (checkEmpresaAdminOnly(req, res, lote.empresa_id)) return;

  const empresas = getAppData('empresas');
  const empresa  = empresas[lote.empresa_id] || {};
  const hConf    = empresa.haulmer || {};
  const apiKey   = hConf.api_key || '';
  if (!apiKey) return res.status(400).json({ error: 'API Key de Open Factura (Haulmer) no configurada' });

  // Resetear movimientos en error antes de reintentar
  const now = nowCL();
  db.prepare("UPDATE movimientos SET estado='en_lote', updated_at=? WHERE lote_id=? AND estado IN ('error','listo')").run(now, loteId);
  const movs = db.prepare("SELECT * FROM movimientos WHERE lote_id=? AND estado='en_lote'").all(loteId);
  if (!movs.length) return res.status(400).json({ error: 'No hay movimientos en este lote' });

  // Construir payload JSON para Haulmer API v2
  // Formato: { response: [...], dte: { Encabezado: {...}, Detalle: [...] } }
  // Docs: docsapi-openfactura.haulmer.com
  const rutEmisor  = (empresa.rut || '77.506.343-2').replace(/\./g, ''); // sin puntos, con guión
  const giroEmisor = empresa.giro || 'FONDOS Y SOCIEDADES DE INVERSION Y ENTIDADES FINANCIERAS SIMILARES';
  const emailFact  = empresa.email_facturacion || 'facturas@tscapitalchile.cl';
  const nombreItem = empresa.nombre_item_default || 'Venta Activo Digital';
  const dirOrigen  = empresa.direccion || 'MANQUEHUE NORTE 151 OF 1205 PS 12';
  const cmnaOrigen = empresa.comuna || 'Las Condes';
  const ciudadOrigen = empresa.ciudad || 'SANTIAGO';
  const rznSocEmisor = empresa.nombre || 'TS Capital SPA';

  const HAULMER_API_URL = 'https://api.haulmer.com/v2/dte/document';

  // ── AGRUPACIÓN POR RUT (misma lógica que SimpleFactura) ─────────────────────
  // Un DTE por grupo; cada movimiento del grupo = una línea de Detalle con su fecha.
  await getUFCLP(todayCL()); // poblar caché UF para el umbral de agrupación
  const umbralAgrup = umbralAgrupacionSyncCLP();
  const grupos = agruparMovsParaSF(movs, empresa, umbralAgrup);
  try { await _stampOrdenEnGrupos(grupos, lote.empresa_id); } catch (e) {}
  const gruposMulti = grupos.filter(g => g.movs.length > 1).length;
  console.log(`[HAULMER AGRUPACION] ${movs.length} movimientos → ${grupos.length} DTE (${gruposMulti} agrupados, umbral 135UF=$${umbralAgrup.toLocaleString('es-CL')})`);

  let emitidos = 0, erroresEmision = 0, docsEmitidos = 0;
  const resultados = [];

  try {
    for (const g of grupos) {
      const m       = g.movs[0]; // mov representativo del grupo: RUT/receptor/dirección
      const multi   = g.movs.length > 1;
      const tipoDte = g.tipoDte;
      // Fecha del documento: la última fecha de movimiento del grupo (1 mov = su fecha)
      // (fecha_emision_forzada manda sobre x.fecha si está seteada)
      const fechaDocISO = g.movs.reduce((mx, x) => { const f = fechaEmisionMov(x); return (f && f > mx) ? f : mx; }, fechaEmisionMov(m));
      const fecha   = fechaParaHaulmer(fechaDocISO);
      const monto   = Math.round(g.movs.reduce((s, x) => s + (x.monto_total || x.monto || 0), 0));
      // Correo del grupo: primer movimiento que tenga email propio
      const emailGrupo = ((g.movs.find(x => x.email_receptor && x.email_receptor.trim()) || {}).email_receptor || '').trim();

      // Payload Haulmer v2 — orden de campos sigue esquema SII estricto
      // Boletas (39/41): DTE_v10 + EnvioBOLETA_v11.xsd → NO tiene FmaPago
      // Facturas (33/34): DTE_v10.xsd → tiene FmaPago
      // Tipo afecto (33 Factura, 39 Boleta afecta): monto incluye IVA 19% → desglosar.
      // Tipo exento (34 Factura Exenta, 41 Boleta Exenta): monto íntegro a MntExe.
      const esBoleta = (tipoDte === 39 || tipoDte === 41);
      const esAfecto = (tipoDte === 33 || tipoDte === 39);

      // ── Ley 21.713: validacion previa para boletas > 135 UF ──────────────────
      // Si supera el umbral y falta RUT real o email del cliente, NO se emite —
      // se deja en estado 'pendiente_manual' para que el operador la haga desde
      // el portal de Haulmer (decision de politica abr 2026).
      let superaUmbral135UF = false;
      if (esBoleta) {
        // Nota: la agrupación ya parte los grupos antes de superar 135 UF, así que
        // aquí solo caen movimientos INDIVIDUALES cuyo monto propio supera el umbral.
        const uf = await getUFCLP((fechaDocISO || '').substring(0, 10));
        const umbralCLP = Math.round(UMBRAL_LEY_21713_UF * uf);
        superaUmbral135UF = monto > umbralCLP;
        if (superaUmbral135UF) {
          const rutDigits = (m.rut || '').replace(/[.\-]/g, '');
          const rutValido = rutDigits && !/^6+6[kK0-9]?$/.test(rutDigits);
          const tieneEmail = !!emailGrupo;
          if (!rutValido || !tieneEmail) {
            const motivo = !rutValido
              ? `Boleta > 135 UF (Ley 21.713) requiere RUT real del cliente. RUT actual: "${m.rut || 'vacio'}"`
              : `Boleta > 135 UF (Ley 21.713) requiere correo del cliente para emision automatica`;
            const updPM = db.prepare("UPDATE movimientos SET estado='pendiente_manual', updated_at=? WHERE id=?");
            for (const x of g.movs) {
              updPM.run(now, x.id);
              console.log(`[HAULMER] mov ${x.id} → pendiente_manual: ${motivo}`);
              resultados.push({
                id: x.id, status: 'pendiente_manual', motivo,
                monto, umbral_clp: umbralCLP, uf_dia: uf
              });
            }
            continue; // saltar emision para este grupo
          }
        }
      }

      const idDoc = { TipoDTE: tipoDte, FchEmis: fecha };
      if (esBoleta) {
        idDoc.IndServicio = 3;   // 3 = Ventas y Servicios
        // MedioPago siempre presente para boletas — TS Capital recibe via transferencia.
        // Obligatorio cuando monto > 135 UF (Ley 21.713 / Resolucion Exenta SII N°44).
        // Codigos OFICIALES SII (Formato Boletas Electronicas v4.2, campo 10 Encabezado):
        //   1=Efectivo 2=Pago electronico 3=Transferencia electronica 4=Cheque 5=Otro
        // FIX 30-jul-2026: antes se enviaba 4 creyendo que era transferencia y las
        // boletas salian impresas como "Cheque". Transferencia = 3.
        idDoc.MedioPago = 3;
      } else {
        idDoc.IndServicio = 3;
        idDoc.FmaPago = 1;       // 1 = Contado (solo facturas)
      }

      // Emisor y Receptor tienen campos diferentes para Boletas vs Facturas
      // Boletas (EnvioBOLETA_v11.xsd): RznSocEmisor, GiroEmisor, CdgSIISucur, DirOrigen...
      // Facturas (DTE_v10.xsd): RznSoc, GiroEmis, CorreoEmisor, Acteco, DirOrigen...
      const emisor = esBoleta ? {
        RUTEmisor:    rutEmisor,
        RznSocEmisor: rznSocEmisor,
        GiroEmisor:   giroEmisor,
        DirOrigen:    dirOrigen,
        CmnaOrigen:   cmnaOrigen,
        CiudadOrigen: ciudadOrigen
      } : {
        RUTEmisor:    rutEmisor,
        RznSoc:       rznSocEmisor,
        GiroEmis:     giroEmisor,
        CorreoEmisor: emailFact,
        Acteco:       empresa.acteco || 643000,
        DirOrigen:    dirOrigen,
        CmnaOrigen:   cmnaOrigen,
        CiudadOrigen: ciudadOrigen
      };

      // Receptor Boleta: RUTRecep, RznSocRecep, [CorreoRecep si > 135 UF], DirRecep, CmnaRecep, CiudadRecep
      // Receptor Factura: RUTRecep, RznSocRecep, GiroRecep, CorreoRecep, DirRecep, CmnaRecep, CiudadRecep
      // RUTRecep: derivar SIEMPRE desde rut_normalizado (digit+K). Si solo está m.rut
      // con formato variable (puntos, espacios, sin guión), rutParaSF lo normaliza
      // y asegura formato 'XXXXXXXX-K' que cumple el XSD del SII.
      const rutRecep = rutParaSF(m.rut_normalizado || m.rut);
      const receptor = esBoleta ? {
        RUTRecep:    rutRecep,
        RznSocRecep: (m.razon_social || m.nombre_origen || '').substring(0, 100),
        // CorreoRecep en posicion XSD correcta (entre RznSocRecep y DirRecep) cuando supera 135 UF
        ...(superaUmbral135UF && emailGrupo ? { CorreoRecep: emailGrupo } : {}),
        DirRecep:    (m.direccion || 'NO INFORMADA').substring(0, 100),
        CmnaRecep:   m.comuna || 'NO INFORMADA',
        CiudadRecep: m.ciudad || ciudadOrigen
      } : {
        RUTRecep:    rutRecep,
        RznSocRecep: (m.razon_social || m.nombre_origen || '').substring(0, 100),
        GiroRecep:   (m.giro || 'NO INFORMADA').substring(0, 80),
        // Solo poblar CorreoRecep si el cliente tiene correo propio.
        // Sin fallback al emisor para evitar que el DTE le llegue a TS en lugar del cliente.
        CorreoRecep: emailGrupo || '',
        DirRecep:    (m.direccion || 'NO INFORMADA').substring(0, 100),
        CmnaRecep:   m.comuna || 'NO INFORMADA',
        CiudadRecep: m.ciudad || ciudadOrigen
      };

      // Detalle: UNA línea por movimiento del grupo, con el texto estándar en
      // dos partes: NmbItem "Paquete Activo Digital" + DscItem con la descripción
      // completa "Venta Activo Digital Stablecoin (USDT), transferencia a Banco X
      // (Transf. DD-MM-YYYY)" — siempre con la fecha REAL de la transferencia.
      // Ignora nombre_item guardado y nombre_item_default (texto antiguo).
      const detalles = g.movs.map((x, idx) => {
        const montoMov = Math.round(x.monto_total || x.monto || 0);
        const nombre = itemDteNombre(x).substring(0, 80);
        const descItem = itemDteTexto(x).substring(0, 1000);
        return esAfecto
          ? {
              NroLinDet: idx + 1,
              NmbItem:   nombre,
              DscItem:   descItem,
              QtyItem:   1,
              PrcItem:   Math.round(montoMov / 1.19),
              MontoItem: Math.round(montoMov / 1.19)
            }
          : {
              NroLinDet: idx + 1,
              NmbItem:   nombre,
              DscItem:   descItem,
              QtyItem:   1,
              PrcItem:   montoMov,
              MontoItem: montoMov,
              IndExe:    1
            };
      });

      // Totales: si tipo es AFECTO (33/39) → neto + IVA 19%. Si EXENTO (34/41) → todo MntExe.
      // Monto stored ya incluye IVA cuando aplica (transferencia recibida total).
      // Afecto: MntNeto = SUMA de los netos por línea (consistencia con Detalle al centavo).
      const totales = esAfecto
        ? (() => {
            const neto = detalles.reduce((s, d) => s + d.MontoItem, 0);
            const iva  = monto - neto;
            return { MntNeto: neto, TasaIVA: 19, IVA: iva, MntTotal: monto };
          })()
        : { MntExe: monto, MntTotal: monto };

      const payload = {
        response: ['FOLIO'],
        dte: {
          Encabezado: {
            IdDoc: idDoc,
            Emisor: emisor,
            Receptor: receptor,
            Totales: totales
          },
          Detalle: detalles
        }
      };

      // Activar envio automatico de email al receptor cuando tenga correo propio.
      // IMPORTANTE: sendEmail es OBJETO con campos {to, CC, BCC} segun doc oficial
      // (https://docsapi-openfactura.haulmer.com/ -> "Indicacion de email").
      // El correo es ADICIONAL al envio al "correo de intercambio" del SII; receptores
      // sin contrato de intercambio (ej: personas naturales) solo reciben con sendEmail.
      // Aplica para boletas (39/41) y facturas (33/34).
      if (emailGrupo) {
        payload.sendEmail = { to: emailGrupo };
        console.log(`[HAULMER] sendEmail.to=${emailGrupo} para ${multi ? `grupo de ${g.movs.length} movs` : `mov ${m.id}`}`);
      }

      // Idempotency-Key DETERMINISTA por (lote, mov/grupo): si por cualquier motivo se
      // reenvía el mismo documento, Haulmer reconoce la clave y NO emite un duplicado.
      // Grupos de 1 mov conservan el formato histórico `-mov-` (compatible con
      // reintentos de lotes previos a la agrupación).
      const idempKey = multi
        ? `${loteId}-grp-${g.movs[0].id}-${g.movs[g.movs.length - 1].id}-${g.movs.length}`
        : `${loteId}-mov-${m.id}`;

      try {
        const resp = await fetch(HAULMER_API_URL, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'apikey': apiKey,
            'Idempotency-Key': idempKey
          },
          body: JSON.stringify(payload),
          signal: AbortSignal.timeout(15000)
        });
        const raw = await resp.text();
        let data;
        try { data = JSON.parse(raw); } catch(e) { data = { raw }; }
        console.log(`[HAULMER] DTE ${tipoDte} ${multi ? `grupo ${g.movs.length} movs (${g.movs.map(x=>x.id).join(',')})` : `mov ${m.id}`} → HTTP ${resp.status}: ${raw.substring(0,200)}`);

        if (resp.ok && !data?.error) {
          // Guardar el folio que Haulmer retorna (payload pide response:['FOLIO']).
          // Todos los movimientos del grupo comparten el MISMO folio (1 DTE).
          const folioHaulmer = data?.FOLIO ?? data?.folio ?? data?.Folio ?? null;
          const updFact = db.prepare("UPDATE movimientos SET estado='facturado', folio_dte=COALESCE(?, folio_dte), fecha_facturacion=?, updated_at=? WHERE id=?");
          for (const x of g.movs) {
            updFact.run(folioHaulmer != null ? String(folioHaulmer) : null, now, now, x.id);
            // Metadata compacta para /api/debug/haulmer y backfill (una entrada por mov).
            resultados.push({
              id: x.id, status: 'emitido',
              folio: folioHaulmer,
              grupo_movs: g.movs.length,
              sendEmail_sent: payload.sendEmail || null,
              email_receptor: x.email_receptor || null,
              resp: raw.substring(0,200)
            });
          }
          emitidos += g.movs.length;
          docsEmitidos++;
        } else {
          const updErr = db.prepare("UPDATE movimientos SET estado='error', updated_at=? WHERE id=?");
          for (const x of g.movs) {
            updErr.run(now, x.id);
            resultados.push({
              id: x.id, status: 'error', httpStatus: resp.status,
              grupo_movs: g.movs.length,
              sendEmail_sent: payload.sendEmail || null,
              email_receptor: x.email_receptor || null,
              resp: raw.substring(0,200)
            });
          }
          erroresEmision += g.movs.length;
        }
      } catch(dteErr) {
        console.error(`[HAULMER] Error ${multi ? `grupo (${g.movs.map(x=>x.id).join(',')})` : `mov ${m.id}`}:`, dteErr.message);
        const updErr2 = db.prepare("UPDATE movimientos SET estado='error', updated_at=? WHERE id=?");
        for (const x of g.movs) {
          updErr2.run(now, x.id);
          resultados.push({ id: x.id, status: 'error', error: dteErr.message, grupo_movs: g.movs.length, sendEmail_sent: payload.sendEmail || null });
        }
        erroresEmision += g.movs.length;
      }
    }

    const loteEstado = emitidos === movs.length ? 'emitido' : (emitidos > 0 ? 'parcial' : 'error');
    const mensaje = `Haulmer: ${emitidos} movimientos emitidos en ${docsEmitidos} DTE${gruposMulti ? ` (${gruposMulti} boletas agrupadas por RUT)` : ''}, ${erroresEmision} errores de ${movs.length} movimientos`;
    db.prepare("UPDATE lotes_facturacion SET estado=?, response_api=?, updated_at=? WHERE lote_id=?")
      .run(loteEstado, JSON.stringify({ mensaje, emitidos, erroresEmision, documentos: docsEmitidos, boletas_agrupadas: gruposMulti, resultados: resultados.slice(0,50) }), now, loteId);

    res.json({ ok: emitidos > 0, emitidos, errores: erroresEmision, total: movs.length, mensaje, resultados: resultados.slice(0,50) });
  } catch (err) {
    console.error('[HAULMER FATAL]', err);
    db.prepare("UPDATE lotes_facturacion SET estado='error', response_api=?, updated_at=? WHERE lote_id=?")
      .run(JSON.stringify({ error: err.message }), now, loteId);
    res.status(500).json({ error: 'Error al emitir con Open Factura: ' + err.message });
  }
});

// ── Debug Haulmer: ver ultimo payload + response del lote (admin only) ───────
app.get('/api/debug/haulmer/:lote_id', requireAuth, requireAdmin, (req, res) => {
  const loteId = req.params.lote_id;
  const lote = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  if (!lote) return res.status(404).json({ error: 'Lote no encontrado' });
  let parsed = null;
  try { parsed = JSON.parse(lote.response_api || '{}'); } catch(e) { parsed = { raw: lote.response_api, parseError: e.message }; }
  res.json({
    lote_id: loteId,
    empresa_id: lote.empresa_id,
    estado: lote.estado,
    metodo: lote.metodo,
    cantidad: lote.cantidad,
    monto_total: lote.monto_total,
    response_api: parsed
  });
});

// ── Test conexión Haulmer ─────────────────────────────────────────────────────
app.get('/api/facturacion/test-haulmer/:empresa_id', requireAuth, async (req, res) => {
  const empresas = getAppData('empresas');
  const empresa = empresas[req.params.empresa_id];
  const hConf = empresa?.haulmer || {};
  if (!hConf.api_key) return res.status(400).json({ error: 'API Key de Haulmer no configurada' });

  try {
    // Haulmer no tiene un endpoint de "ping" oficial, pero un GET al endpoint de documentos
    // con la API key devuelve un error controlado si la key es válida vs 401 si no lo es
    const resp = await fetch('https://api.haulmer.com/v2/dte/document', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'apikey': hConf.api_key
      },
      body: JSON.stringify({}), // payload vacío — esperamos error de validación, no 401
      signal: AbortSignal.timeout(10000)
    });
    const raw = await resp.text();
    console.log(`[HAULMER TEST] HTTP ${resp.status}: ${raw.substring(0,300)}`);

    if (resp.status === 401 || resp.status === 403) {
      return res.json({ ok: false, error: 'API Key inválida o sin permisos (HTTP ' + resp.status + ')' });
    }
    // Cualquier otro status (400, 422, etc) indica que la key es válida pero el payload está vacío
    res.json({ ok: true, mensaje: 'API Key válida — conexión OK', httpStatus: resp.status });
  } catch (err) {
    console.error('[HAULMER TEST ERROR]', err.message);
    res.json({ ok: false, error: 'Error de conexión: ' + err.message });
  }
});

// ── Ver/Descargar PDF del DTE emitido (nov 2026) ──────────────────────────────
// GET /api/dte/pdf/:mov_id → proxy al proveedor según empresa:
//   • SimpleFactura: POST https://api.simplefactura.cl/dte/pdf (Bearer token)
//     body: { credenciales:{rutEmisor, nombreSucursal}, dteReferenciadoExterno:{folio, codigoTipoDte, ambiente} }
//     Respuesta 200 = PDF binario (igual que el SDK oficial, FacturaService.obtener_pdf).
//   • Haulmer/OpenFactura: GET https://api.haulmer.com/v2/dte/document/{rut}/{tipo}/{folio}/pdf (header apikey)
//     Respuesta puede ser PDF binario o JSON con el PDF en base64 según versión del API.
// El PDF se devuelve inline (Content-Disposition) para que el navegador lo abra en pestaña nueva.
const dtePdfEsBinarioPdf = (buf) => buf && buf.length > 5 && buf.slice(0, 5).toString('latin1') === '%PDF-';

// ═══════════════════════════════════════════════════════════════════════════
// INTEGRACIÓN TERMINAL C2C — imágenes de DTE para adjuntar en el chat de Binance
// Opción A: la emisión sigue igual (cartola → DTE). El terminal consulta los DTE
// ya facturados, los cruza con la orden C2C (RUT+monto+fecha) y envía la imagen.
// Auth máquina-a-máquina con clave compartida (env TERMINAL_INTEGRATION_KEY).
// ═══════════════════════════════════════════════════════════════════════════
function requireIntegrationKey(req, res, next) {
  const k = process.env.TERMINAL_INTEGRATION_KEY || '';
  if (!k) return res.status(503).json({ error: 'Integracion no configurada (falta TERMINAL_INTEGRATION_KEY)' });
  const got = String(req.headers['x-integration-key'] || '');
  if (!got || got !== k) return res.status(401).json({ error: 'Integration key invalida' });
  next();
}
// Descarga el PDF del DTE desde el proveedor (Haulmer). SimpleFactura: pendiente.
async function _c2cPdfBuf(mov) {
  const empresas = getAppData('empresas');
  const empresa = empresas[mov.empresa_id];
  if (!empresa) throw new Error('Empresa no encontrada');
  const folio = parseInt(String(mov.folio_dte).trim());
  const tipoDte = parseInt(mov.tipo_dte) || 39;
  if (!folio) throw new Error('Folio no numerico: ' + mov.folio_dte);
  const hConf = empresa.haulmer || {};
  if (empresa.proveedor_dte === 'haulmer' || hConf.api_key) {
    if (!hConf.api_key) throw new Error('Sin API key Haulmer para ' + mov.empresa_id);
    const rutEmisor = (empresa.rut || '').replace(/\./g, '');
    const url = `https://api.haulmer.com/v2/dte/document/${encodeURIComponent(rutEmisor)}/${tipoDte}/${folio}/pdf`;
    const r = await fetch(url, { headers: { 'apikey': hConf.api_key, 'Accept': 'application/pdf, application/json' }, signal: AbortSignal.timeout(30000) });
    const buf = Buffer.from(await r.arrayBuffer());
    if (!r.ok) throw new Error('Haulmer HTTP ' + r.status + ': ' + buf.toString('utf8').substring(0, 200));
    if (dtePdfEsBinarioPdf(buf)) return buf;
    let j; try { j = JSON.parse(buf.toString('utf8')); } catch (e) { throw new Error('Haulmer respuesta inesperada'); }
    const b64 = j.pdf || j.PDF || j.file || (j.data && (j.data.pdf || (typeof j.data === 'string' ? j.data : null))) || null;
    if (!b64) throw new Error('Haulmer sin PDF en JSON');
    const pb = Buffer.from(String(b64), 'base64');
    if (!dtePdfEsBinarioPdf(pb)) throw new Error('Haulmer base64 no es PDF');
    return pb;
  }
  // [C2CIMG] SimpleFactura (Vanher y otras) — misma logica que /api/dte/pdf/
  const sfConf = empresa.simplefactura || {};
  if (!sfConf.rut_emisor || (!sfConf.username && !sfConf.api_token)) {
    throw new Error('Proveedor DTE no soportado: faltan credenciales SimpleFactura para ' + mov.empresa_id);
  }
  const _sfEmail = sfConf.username || 'api-token';
  const _sfTok = await sfGetToken(_sfEmail, sfConf.password, sfConf.api_token || null);
  const _sfPedir = async (ambiente) => {
    const body = { credenciales: { rutEmisor: rutParaSF(sfConf.rut_emisor || empresa.rut || ''), nombreSucursal: (sfConf.nombre_sucursal || 'Casa Matriz').trim() }, dteReferenciadoExterno: { folio, codigoTipoDte: tipoDte, ambiente } };
    const r = await fetch(`${SF_API}/dte/pdf`, { method: 'POST', headers: { 'Authorization': `Bearer ${_sfTok}`, 'Content-Type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(30000) });
    return { status: r.status, buf: Buffer.from(await r.arrayBuffer()) };
  };
  let _sfResp = await _sfPedir(0);
  if (_sfResp.status !== 200 || !dtePdfEsBinarioPdf(_sfResp.buf)) {
    const _r1 = await _sfPedir(1);
    if (_r1.status === 200 && dtePdfEsBinarioPdf(_r1.buf)) _sfResp = _r1;
  }
  if (_sfResp.status !== 200 || !dtePdfEsBinarioPdf(_sfResp.buf)) throw new Error('SimpleFactura HTTP ' + _sfResp.status + ': ' + (_sfResp.buf.toString('utf8').substring(0, 200) || '(vacio)'));
  return _sfResp.buf;
}
// Convierte la 1a pagina del PDF a JPG con pdftoppm (poppler-utils, instalado en Docker).
async function _pdfBufToJpg(pdfBuf) {
  const os = require('os'), fs = require('fs'), path = require('path');
  const { execFile } = require('child_process');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dte-'));
  const pdfPath = path.join(dir, 'in.pdf');
  const outPrefix = path.join(dir, 'out');
  fs.writeFileSync(pdfPath, pdfBuf);
  try {
    await new Promise((resolve, reject) => execFile('pdftoppm', ['-jpeg', '-r', '150', '-f', '1', '-l', '1', pdfPath, outPrefix], (err) => err ? reject(err) : resolve()));
    const files = fs.readdirSync(dir).filter(f => f.startsWith('out') && f.toLowerCase().endsWith('.jpg'));
    if (!files.length) throw new Error('pdftoppm no genero imagen');
    return fs.readFileSync(path.join(dir, files[0]));
  } finally { try { fs.rmSync(dir, { recursive: true, force: true }); } catch (e) {} }
}
// GET lista de DTE facturados recientes (para cruzar con ordenes C2C en el terminal)
app.get('/api/facturacion/c2c/dtes', requireIntegrationKey, (req, res) => {
  try {
    const empresa = String(req.query.empresa_id || '').trim();
    const desde = String(req.query.desde || '').trim();
    // Las fechas en movimientos pueden venir en DD-MM-YYYY (cartola CL) o YYYY-MM-DD.
    // Normalizamos a YYYY-MM-DD para filtrar, ordenar y devolver de forma consistente.
    // Para CRUZAR con la orden C2C se usa la fecha del MOVIMIENTO bancario (fecha real
    // del abono), NO la fecha de emision (fecha_facturacion, que se fuerza a fin de mes).
    const F = "COALESCE(NULLIF(TRIM(fecha),''), fecha_facturacion, '')";
    const NORM = "CASE WHEN " + F + " LIKE '__-__-____' THEN substr(" + F + ",7,4)||'-'||substr(" + F + ",4,2)||'-'||substr(" + F + ",1,2) ELSE substr(" + F + ",1,10) END";
    let sql = "SELECT id, empresa_id, folio_dte, tipo_dte, rut, rut_normalizado, razon_social, nombre_origen, email_receptor, monto, monto_total, (" + NORM + ") AS fnorm FROM movimientos WHERE estado='facturado' AND folio_dte IS NOT NULL AND TRIM(folio_dte)<>''";
    const args = [];
    if (empresa) { sql += ' AND empresa_id=?'; args.push(empresa); }
    if (/^\d{4}-\d{2}-\d{2}$/.test(desde)) { sql += " AND (" + NORM + ") >= ?"; args.push(desde); }
    sql += " ORDER BY (" + NORM + ") DESC, id DESC LIMIT 2000";
    const rows = db.prepare(sql).all(...args);
    res.json({ ok: true, dtes: rows.map(r => ({ movId: r.id, empresa_id: r.empresa_id, folio: r.folio_dte, tipoDte: r.tipo_dte, rut: r.rut, rutNorm: r.rut_normalizado, razonSocial: r.razon_social || r.nombre_origen || '', email: r.email_receptor || '', montoCLP: Math.round(r.monto_total || r.monto || 0), fecha: r.fnorm || '' })) });
  } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
});
// GET imagen JPG del DTE (render del PDF). Se usa para adjuntar en el chat.
app.get('/api/facturacion/c2c/dte-imagen/:mov_id', requireIntegrationKey, async (req, res) => {
  try {
    const mov = db.prepare('SELECT * FROM movimientos WHERE id=?').get(parseInt(req.params.mov_id));
    if (!mov) return res.status(404).json({ error: 'Movimiento no encontrado' });
    if (!mov.folio_dte) return res.status(400).json({ error: 'Movimiento sin folio DTE' });
    const pdf = await _c2cPdfBuf(mov);
    const jpg = await _pdfBufToJpg(pdf);
    res.setHeader('Content-Type', 'image/jpeg');
    res.setHeader('Cache-Control', 'private, max-age=86400');
    res.end(jpg);
  } catch (e) { res.status(502).json({ error: (e && e.message) || String(e) }); }
});

app.get('/api/dte/pdf/:mov_id', requireAuth, async (req, res) => {
  const movId = parseInt(req.params.mov_id);
  if (!movId) return res.status(400).json({ error: 'ID de movimiento inválido' });

  const mov = db.prepare('SELECT * FROM movimientos WHERE id = ?').get(movId);
  if (!mov) return res.status(404).json({ error: 'Movimiento no encontrado' });
  if (req.user.role !== 'admin' && mov.empresa_id !== req.user.empresa) {
    return res.status(403).json({ error: 'Sin permiso para ver DTEs de esta empresa' });
  }
  if (!mov.folio_dte) return res.status(400).json({ error: 'Este movimiento no tiene folio DTE asociado' });

  const folio   = parseInt(String(mov.folio_dte).trim());
  const tipoDte = parseInt(mov.tipo_dte) || 39;
  if (!folio) return res.status(400).json({ error: `Folio DTE no numérico: ${mov.folio_dte}` });

  const empresas = getAppData('empresas');
  const empresa  = empresas[mov.empresa_id];
  if (!empresa) return res.status(404).json({ error: 'Empresa no encontrada' });

  const nombreArchivo = `DTE_${tipoDte}_folio_${folio}_${mov.empresa_id}.pdf`;

  try {
    let pdfBuf = null;

    if (empresa.proveedor_dte === 'haulmer') {
      // ── Haulmer / OpenFactura ──────────────────────────────────────────────
      const hConf = empresa.haulmer || {};
      if (!hConf.api_key) throw new Error('API Key de Haulmer no configurada para esta empresa');
      const rutEmisor = (empresa.rut || '').replace(/\./g, ''); // sin puntos, con guión
      const url = `https://api.haulmer.com/v2/dte/document/${encodeURIComponent(rutEmisor)}/${tipoDte}/${folio}/pdf`;
      console.log(`[DTE PDF] Haulmer GET ${url}`);
      const r = await fetch(url, {
        headers: { 'apikey': hConf.api_key, 'Accept': 'application/pdf, application/json' },
        signal: AbortSignal.timeout(30000)
      });
      const buf = Buffer.from(await r.arrayBuffer());
      if (!r.ok) throw new Error(`Haulmer HTTP ${r.status}: ${buf.toString('utf8').substring(0, 300)}`);
      if (dtePdfEsBinarioPdf(buf)) {
        pdfBuf = buf;
      } else {
        // Algunas respuestas vienen como JSON con el PDF en base64
        let j; try { j = JSON.parse(buf.toString('utf8')); } catch (e) {
          throw new Error(`Haulmer respuesta inesperada (ni PDF ni JSON): ${buf.toString('utf8').substring(0, 200)}`);
        }
        const b64 = j.pdf || j.PDF || j.file || (j.data && (j.data.pdf || (typeof j.data === 'string' ? j.data : null))) || null;
        if (!b64) throw new Error(`Haulmer sin PDF en respuesta JSON: ${JSON.stringify(j).substring(0, 200)}`);
        pdfBuf = Buffer.from(String(b64), 'base64');
        if (!dtePdfEsBinarioPdf(pdfBuf)) throw new Error('Haulmer: el campo base64 no contiene un PDF válido');
      }
    } else {
      // ── SimpleFactura ──────────────────────────────────────────────────────
      const sfConf = empresa.simplefactura || {};
      if (!sfConf.rut_emisor || (!sfConf.username && !sfConf.api_token)) {
        throw new Error('Credenciales SimpleFactura no configuradas para esta empresa');
      }
      const email = sfConf.username || 'api-token';
      const token = await sfGetToken(email, sfConf.password, sfConf.api_token || null);

      const pedirPdf = async (ambiente) => {
        const body = {
          credenciales: {
            rutEmisor: rutParaSF(sfConf.rut_emisor || empresa.rut || ''),
            nombreSucursal: (sfConf.nombre_sucursal || 'Casa Matriz').trim()
          },
          dteReferenciadoExterno: { folio, codigoTipoDte: tipoDte, ambiente }
        };
        console.log(`[DTE PDF] SF POST ${SF_API}/dte/pdf folio=${folio} tipo=${tipoDte} ambiente=${ambiente}`);
        const r = await fetch(`${SF_API}/dte/pdf`, {
          method: 'POST',
          headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json' },
          body: JSON.stringify(body),
          signal: AbortSignal.timeout(30000)
        });
        return { status: r.status, buf: Buffer.from(await r.arrayBuffer()) };
      };

      // El parámetro "ambiente" no está claro en la doc pública (el SDK oficial usa
      // 0=Certificación/1=Producción, pero documentsIssued en este mismo código
      // funciona en producción con 0). Probamos 0 y si no devuelve PDF, 1.
      let resp = await pedirPdf(0);
      if (resp.status !== 200 || !dtePdfEsBinarioPdf(resp.buf)) {
        const resp1 = await pedirPdf(1);
        if (resp1.status === 200 && dtePdfEsBinarioPdf(resp1.buf)) resp = resp1;
      }
      if (resp.status !== 200 || !dtePdfEsBinarioPdf(resp.buf)) {
        const txt = resp.buf.toString('utf8').substring(0, 300);
        throw new Error(`SimpleFactura HTTP ${resp.status}: ${txt || '(respuesta vacía)'}`);
      }
      pdfBuf = resp.buf;
    }

    console.log(`[DTE PDF] ✓ mov=${movId} folio=${folio} tipo=${tipoDte} empresa=${mov.empresa_id} (${pdfBuf.length} bytes)`);
    res.setHeader('Content-Type', 'application/pdf');
    res.setHeader('Content-Disposition', `inline; filename="${nombreArchivo}"`);
    res.send(pdfBuf);
  } catch (err) {
    console.error(`[DTE PDF ERROR] mov=${movId} folio=${folio}:`, err.message);
    res.status(502).json({ error: 'No se pudo obtener el PDF del proveedor', detalle: err.message });
  }
});

// ── Debug: descargar el CSV que se enviaría a SF sin emitirlo ─────────────────
app.get('/api/facturacion/preview-csv/:lote_id', requireAuth, (req, res) => {
  const loteId = req.params.lote_id;
  const lote = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  if (!lote) return res.status(404).json({ error: 'Lote no encontrado' });
  const empresas = getAppData('empresas');
  const empresa = empresas[lote.empresa_id];
  if (!empresa) return res.status(404).json({ error: 'Empresa no encontrada' });
  const movs = db.prepare(`SELECT * FROM movimientos WHERE lote_id = ? AND estado IN ('en_lote','error')`).all(loteId);
  if (!movs.length) return res.status(400).json({ error: 'Sin movimientos en lote' });
  const csv = buildSfCsvContent(movs, empresa);
  const rows = buildSfCsvRows(movs, empresa);
  console.log(`[CSV PREVIEW] lote=${loteId} cols_header=${SF_CSV_HEADERS.length} cols_row=${rows[0]?.length} movs=${movs.length}`);
  console.log(`[CSV PREVIEW] Primera fila: ${JSON.stringify(rows[0])}`);
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="${loteId}.csv"`);
  res.send(csv);
});

// Emit via SimpleFactura API (CSV upload)
app.post('/api/facturacion/emitir/:lote_id', requireAuth, async (req, res) => {
  const loteId = req.params.lote_id;
  if (!lockEmision(loteId, res)) {
    return res.status(409).json({ ok: false, error: 'Este lote ya se está emitiendo. Espera a que termine el proceso actual antes de reintentar.' });
  }
  const lote = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  if (!lote) return res.status(404).json({ error: 'Lote no encontrado' });
  if (checkEmpresaAdminOnly(req, res, lote.empresa_id)) return;

  const empresas = getAppData('empresas');
  const empresa = empresas[lote.empresa_id];
  const sfConf = empresa?.simplefactura || {};
  if (!sfConf.api_token && (!sfConf.username || !sfConf.password)) {
    return res.status(400).json({ error: 'Credenciales de SimpleFactura no configuradas (necesita Token API o email/contraseña)' });
  }

  // Al re-intentar, los movimientos pueden estar en estado 'error' → resetearlos a 'en_lote'
  const nowReset = nowCL();
  const resetResult = db.prepare("UPDATE movimientos SET estado='en_lote', updated_at=? WHERE lote_id=? AND estado IN ('error','listo')").run(nowReset, loteId);
  if (resetResult.changes > 0) console.log(`[EMITIR] ${resetResult.changes} movimientos reseteados a 'en_lote' para reintento`);

  const movs = db.prepare("SELECT * FROM movimientos WHERE lote_id = ? AND estado = 'en_lote'").all(loteId);
  if (movs.length === 0) return res.status(400).json({ error: 'No hay movimientos en este lote (verifique que el lote tenga movimientos asignados)' });

  const now = nowCL();
  const sfConfig = empresa.simplefactura;

  try {
    // 1. Obtener token SF (API token estático tiene prioridad sobre login)
    const token = await sfGetToken(sfConfig.username, sfConfig.password, sfConfig.api_token || null);
    console.log(`[SF] Token obtenido para ${lote.empresa_id} (método: ${sfConfig.api_token ? 'API token' : 'login'})`);

    // 2. Agrupar boletas por RUT (mismo mes) y generar CSV en formato SimpleFactura
    //    Poblar caché UF del día para el umbral Ley 21.713 (getUFCLP tiene fallback interno)
    await getUFCLP(todayCL());
    const umbralCLP = umbralAgrupacionSyncCLP();
    const grupos = agruparMovsParaSF(movs, empresa, umbralCLP);
    try { await _stampOrdenEnGrupos(grupos, lote.empresa_id); } catch (e) {}
    const gruposMulti = grupos.filter(g => g.movs.length > 1).length;
    console.log(`[SF AGRUPACION] ${movs.length} movimientos → ${grupos.length} DTE (${gruposMulti} agrupados, umbral 135UF=$${umbralCLP.toLocaleString('es-CL')})`);
    const csvContent = buildSfCsvContentAgrupado(grupos, empresa);
    const csvFilename = `Facturacion_${lote.empresa_id}_${loteId}.csv`;
    const csvBuffer = Buffer.from(csvContent, 'utf8');

    // 3. Subir CSV — API pública documentada: POST https://api.simplefactura.cl/massiveInvoice
    //    Docs: https://documentacion.simplefactura.cl/#aa06de6b-dd1d-4b63-812e-e08f703c9c58
    //    Form fields: "data" (JSON con rutEmisor+nombreSucursal) + "input" (archivo CSV)
    const SF_UPLOAD_URL = `${SF_API}/massiveInvoice`;

    const nombreSucursal = (sfConfig.nombre_sucursal || 'Casa Matriz').trim();
    const rutEmisor      = rutParaSF(sfConfig.rut_emisor || empresa.rut || '');

    // Construir campo "data" según documentación oficial SF
    const dataJson = JSON.stringify({
      rutEmisor: rutEmisor,
      nombreSucursal: nombreSucursal
    });
    console.log(`[SF UPLOAD] URL: ${SF_UPLOAD_URL}`);
    console.log(`[SF UPLOAD] data: ${dataJson}`);
    console.log(`[SF UPLOAD] CSV: ${csvFilename} (${csvBuffer.length} bytes, ${movs.length} movimientos)`);

    let lastDataJson = dataJson;
    const doUpload = async (tok) => {
      // Campos multipart: "data" = JSON credenciales, "input" = archivo CSV
      const { body: mpBody, contentType: mpCT } = buildMultipartBody(
        csvBuffer, 'input', csvFilename, 'text/csv', { data: dataJson }
      );
      return fetch(SF_UPLOAD_URL, {
        method: 'POST',
        headers: { 'Authorization': `Bearer ${tok}`, 'Content-Type': mpCT },
        body: mpBody
      });
    };

    let uploadResp = await doUpload(token);

    // Si 401, el token puede haber expirado → refrescar y reintentar una vez
    if (uploadResp.status === 401) {
      console.log('[SF UPLOAD] Token rechazado (401) — refrescando y reintentando...');
      delete sfTokenCache[sfConfig.username];
      const newToken = await sfGetToken(sfConfig.username, sfConfig.password, sfConfig.api_token || null);
      uploadResp = await doUpload(newToken);
    }

    const rawText = await uploadResp.text();
    console.log(`[SF UPLOAD] HTTP ${uploadResp.status} → ${rawText.substring(0, 800)}`);
    let data;
    try { data = JSON.parse(rawText); } catch(e) { data = { raw: rawText, httpStatus: uploadResp.status }; }

    // Respuesta esperada SF: { status:200, data:[{idCsv,folio}…], errors:[{idCsv,…}|"texto"]|null }
    // Parsear por idCsv para diferenciar emitidos vs rechazados (idCsv = posición 1..N en CSV).
    // movs[idCsv-1] da el mov correspondiente.
    const dataArr   = Array.isArray(data?.data)   ? data.data   : [];
    const errorsArr = Array.isArray(data?.errors) ? data.errors : [];
    const tieneErroresLegacy = data?.data?.tieneErrores === true;

    // Map idCsv → folio (éxitos por línea)
    const folioPorIdCsv = new Map();
    for (const d of dataArr) {
      const idCsv = parseInt(d?.idCsv);
      if (idCsv && d?.folio) folioPorIdCsv.set(idCsv, String(d.folio));
    }
    // Map idCsv → mensaje de error por línea (cuando SF lo entrega estructurado)
    const errorPorIdCsv = new Map();
    const erroresSinIdCsv = [];
    for (const e of errorsArr) {
      if (e && typeof e === 'object' && e.idCsv) {
        errorPorIdCsv.set(parseInt(e.idCsv), e.error || e.message || JSON.stringify(e));
      } else if (e != null) {
        erroresSinIdCsv.push(typeof e === 'object' ? JSON.stringify(e) : String(e));
      }
    }

    // Clasificar por DOCUMENTO (grupo). idCsv corresponde al Id del CSV = índice
    // de grupo (1..grupos.length). Todos los movs de un grupo comparten folio.
    // MODO DEFENSIVO: si SF devolviera idCsv por FILA (no agrupó — ids > n° de
    // grupos), mapeamos por posición de fila para no asignar folios cruzados.
    const filasMovs = grupos.flatMap(g => g.movs); // orden exacto de filas del CSV
    const idsRespondidos = [...folioPorIdCsv.keys(), ...errorPorIdCsv.keys()];
    const maxIdRespondido = idsRespondidos.length ? Math.max(...idsRespondidos) : 0;
    const modoFila = maxIdRespondido > grupos.length; // SF trató cada fila como doc aparte
    if (modoFila) console.warn(`[SF AGRUPACION] ⚠️ SF respondió ${maxIdRespondido} ids para ${grupos.length} grupos — parece que NO agrupó las filas por Id. Mapeando folios por fila.`);

    const movsEmitidos = [], movsConError = [];
    if (folioPorIdCsv.size > 0 || errorPorIdCsv.size > 0) {
      if (modoFila) {
        for (let i = 0; i < filasMovs.length; i++) {
          const idCsv = i + 1;
          const folio = folioPorIdCsv.get(idCsv);
          const errLinea = errorPorIdCsv.get(idCsv);
          if (folio) movsEmitidos.push({ mov: filasMovs[i], folio });
          else if (errLinea) movsConError.push({ mov: filasMovs[i], err: errLinea });
          else movsConError.push({ mov: filasMovs[i], err: 'No retornado por SF' });
        }
      } else {
        for (let gi = 0; gi < grupos.length; gi++) {
          const idCsv = gi + 1;
          const folio = folioPorIdCsv.get(idCsv);
          const errLinea = errorPorIdCsv.get(idCsv);
          for (const m of grupos[gi].movs) {
            if (folio) movsEmitidos.push({ mov: m, folio });
            else if (errLinea) movsConError.push({ mov: m, err: errLinea });
            else movsConError.push({ mov: m, err: 'No retornado por SF' });
          }
        }
      }
    }
    // Si SF no entregó ni data[] ni errors[] estructurados → caemos al fallback más abajo

    // Si SF NO entregó arrays estructurados pero HTTP fue OK, mantener compat: todo emitido.
    if (folioPorIdCsv.size === 0 && errorPorIdCsv.size === 0) {
      if (uploadResp.ok && !tieneErroresLegacy && erroresSinIdCsv.length === 0) {
        for (const m of movs) movsEmitidos.push({ mov: m, folio: null });
      } else {
        // HTTP no-OK o errores genéricos → todo error
        for (const m of movs) movsConError.push({ mov: m, err: erroresSinIdCsv.join(' | ') || `HTTP ${uploadResp.status}` });
      }
    }

    // Estado del lote
    let loteEstado;
    if (movsEmitidos.length > 0 && movsConError.length === 0)      loteEstado = 'emitido';
    else if (movsEmitidos.length > 0 && movsConError.length > 0)   loteEstado = 'emitido_parcial';
    else                                                            loteEstado = 'error';

    // Mensaje legible (folios únicos = documentos; con agrupación varios movs comparten folio)
    const foliosUnicos = [...new Set(movsEmitidos.map(x => x.folio).filter(Boolean))];
    let mensaje;
    if (loteEstado === 'emitido') {
      const nDocs = foliosUnicos.length || grupos.length;
      mensaje = `Procesado: ${nDocs} DTE emitidos (${movsEmitidos.length} movimientos${gruposMulti ? `, ${gruposMulti} boletas agrupadas por RUT` : ''})`;
      if (foliosUnicos.length) mensaje += ` | Folios: ${foliosUnicos.join(', ')}`;
    } else if (loteEstado === 'emitido_parcial') {
      mensaje = `⚠️ Emisión parcial: ${movsEmitidos.length} movs OK, ${movsConError.length} con error.` +
        (foliosUnicos.length ? ` Folios OK: ${foliosUnicos.join(', ')}.` : '') +
        (movsConError.length ? ` Errores: ${movsConError.slice(0,5).map(x=>`#${x.mov.id}:${x.err}`).join(' | ')}` : '');
    } else {
      const errBody = (erroresSinIdCsv.length ? erroresSinIdCsv.join('. ') : '')
        || (movsConError.length ? movsConError.slice(0,5).map(x=>`#${x.mov.id}:${x.err}`).join(' | ') : '')
        || data?.message || data?.title || JSON.stringify(data);
      mensaje = `HTTP ${uploadResp.status}: ${errBody} [data enviada: ${lastDataJson}]`;
    }

    // 4. Aplicar resultado por mov:
    //    - emitidos → estado=facturado + folio_dte + fecha_facturacion
    //    - con error → estado='error' (queda visible y reintenta desde UI)
    db.transaction(() => {
      const stmtFact = db.prepare(
        "UPDATE movimientos SET estado='facturado', folio_dte=COALESCE(?, folio_dte), fecha_facturacion=?, updated_at=? WHERE id=?"
      );
      for (const { mov, folio } of movsEmitidos) stmtFact.run(folio || null, now, now, mov.id);

      const stmtErr = db.prepare(
        "UPDATE movimientos SET estado='error', updated_at=? WHERE id=?"
      );
      for (const { mov } of movsConError) stmtErr.run(now, mov.id);
    })();

    db.prepare('UPDATE lotes_facturacion SET estado = ?, response_api = ?, updated_at = ? WHERE lote_id = ?')
      .run(loteEstado, JSON.stringify({
        httpStatus: uploadResp.status, message: mensaje,
        emitidos: movsEmitidos.length, con_error: movsConError.length,
        documentos: grupos.length, movimientos: movs.length,
        boletas_agrupadas: gruposMulti, folios: foliosUnicos,
        data: data?.data, errors: data?.errors
      }), now, loteId);

    res.json({
      ok: loteEstado === 'emitido',
      estado: loteEstado,
      mensaje, httpStatus: uploadResp.status,
      emitidos: movsEmitidos.length, con_error: movsConError.length
    });
  } catch (err) {
    console.error('[SIMPLEFACTURA ERROR]', err);
    db.prepare('UPDATE lotes_facturacion SET estado = ?, response_api = ?, updated_at = ? WHERE lote_id = ?')
      .run('error', JSON.stringify({ error: err.message }), now, loteId);
    res.status(500).json({ error: 'Error al conectar con SimpleFactura: ' + err.message });
  }
});

// ════════════════════════════════════════════════════════════════════════════
// NOTAS DE CRÉDITO MASIVAS — anular DTE emitidos por duplicado (SimpleFactura)
// Flujo: detectar-duplicados (consulta SF) → revisión humana → emitir (NC tipo 61)
// ════════════════════════════════════════════════════════════════════════════

// Normaliza fechas a YYYY-MM-DD (acepta DD-MM-YYYY, ISO, etc.)
function fechaYMD(s) {
  if (!s) return '';
  const str = String(s).trim();
  const iso = str.slice(0, 10);
  if (/^\d{4}-\d{2}-\d{2}$/.test(iso)) return iso;                  // ya YYYY-MM-DD
  const m = str.match(/^(\d{2})[-/](\d{2})[-/](\d{4})/);           // DD-MM-YYYY
  if (m) return `${m[3]}-${m[2]}-${m[1]}`;
  return iso;
}
// YYYY-MM-DD (o lo que sea) → DD-MM-YYYY para el CSV de SF
function fechaSfDDMMYYYY(s) {
  const ymd = fechaYMD(s);
  const p = ymd.split('-');
  return p.length === 3 ? `${p[2]}-${p[1]}-${p[0]}` : ymd;
}
function addDaysYMD(ymd, days) {
  const d = new Date(ymd + 'T12:00:00Z');
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
}

// Normaliza un documento de /documentsIssued a un shape común, tolerando los
// distintos nombres de campo que SF puede usar según versión/endpoint.
function normalizeIssuedDoc(d) {
  if (!d || typeof d !== 'object') return null;
  const pick = (...keys) => {
    for (const k of keys) {
      const v = d[k];
      if (v !== undefined && v !== null && v !== '') return v;
    }
    return undefined;
  };
  const tipoRaw = pick('tipoDte', 'tipoDTE', 'tipo', 'codigoTipoDte', 'tipoDocumento', 'TipoDTE', 'TipoDte', 'codTipoDte');
  const tipo = parseInt(tipoRaw);
  const folio = String(pick('folio', 'Folio', 'folioDte', 'numeroFolio', 'nroFolio') ?? '').trim();
  let rut = pick('rutReceptor', 'rutRecep', 'RUTRecep', 'rut', 'rutReceptorDte', 'receptorRut');
  if (rut && typeof rut === 'object') rut = rut.rut || rut.rutReceptor || '';
  let razon = pick('razonSocialReceptor', 'razonReceptor', 'nombreReceptor', 'razonSocial', 'RznSocRecep', 'nombreRazonSocialReceptor');
  if (razon && typeof razon === 'object') razon = razon.razonSocial || razon.nombre || '';
  const montoRaw = pick('montoTotal', 'total', 'mntTotal', 'monto', 'MntTotal', 'totalDte', 'valorTotal', 'montoTotalDte');
  const fecha = pick('fechaEmision', 'fecha', 'fchEmis', 'FchEmis', 'fechaDte', 'fechaEmis');
  return {
    tipo: isNaN(tipo) ? null : tipo,
    folio,
    rut: rut ? String(rut).replace(/[.\s]/g, '').toUpperCase() : '',
    razon: typeof razon === 'string' ? razon : '',
    monto: (montoRaw != null && montoRaw !== '') ? Math.round(Number(montoRaw)) : null,
    fecha: fechaYMD(fecha)
  };
}

// Trae la lista COMPLETA de DTE emitidos por SF en el rango [desdeYMD, hastaYMD].
// SF es exigente con el formato del body/fecha; probamos varias variantes (igual que
// el endpoint de diagnóstico) y nos quedamos con la primera que devuelve registros.
// Devuelve { items, total, raw, debug } — debug sirve para depurar el mapeo de campos.
async function sfFetchDocumentsIssued(sfConf, desdeYMD, hastaYMD) {
  const email = sfConf.username || 'api-token';
  const token = await sfGetToken(email, sfConf.password, sfConf.api_token || null);
  const https = require('https');
  const sucursal = (sfConf.nombre_sucursal || 'Casa Matriz').trim();
  const rutSP = rutParaSF(sfConf.rut_emisor || '');       // sin puntos
  const rutCP = rutConPuntos(sfConf.rut_emisor || '');    // con puntos
  const desdeUTC = new Date(`${desdeYMD}T00:00:00Z`).toISOString();
  const hastaUTC = new Date(`${hastaYMD}T23:59:59Z`).toISOString();
  const desdeLocal = `${desdeYMD}T00:00:00`, hastaLocal = `${hastaYMD}T23:59:59`;

  const doReq = (bodyObj, query = '') => new Promise((resolve, reject) => {
    const bodyStr = JSON.stringify(bodyObj);
    const url = new URL(`${SF_API}/documentsIssued${query}`);
    const opts = {
      hostname: url.hostname, path: url.pathname + url.search, method: 'GET',
      headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(bodyStr) }
    };
    const r = https.request(opts, resp => { let b = ''; resp.on('data', c => b += c); resp.on('end', () => resolve({ status: resp.statusCode, text: b })); });
    r.on('error', reject); r.write(bodyStr); r.end();
  });
  const parseItems = d => Array.isArray(d) ? d : (Array.isArray(d?.data) ? d.data : (Array.isArray(d?.items) ? d.items : []));

  const credSP = { rutEmisor: rutSP, nombreSucursal: sucursal };
  const credCP = { rutEmisor: rutCP, nombreSucursal: sucursal };
  const variantes = [
    { label: 'credSP-UTC',     body: { credenciales: credSP, ambiente: 0, salida: 0, desde: desdeUTC,   hasta: hastaUTC } },
    { label: 'credCP-UTC',     body: { credenciales: credCP, ambiente: 0, salida: 0, desde: desdeUTC,   hasta: hastaUTC } },
    { label: 'sinSucursal',    body: { credenciales: { rutEmisor: rutSP },                  ambiente: 0, salida: 0, desde: desdeUTC, hasta: hastaUTC } },
    { label: 'sucVacia',       body: { credenciales: { rutEmisor: rutSP, nombreSucursal: '' }, ambiente: 0, salida: 0, desde: desdeUTC, hasta: hastaUTC } },
    { label: 'fechaSimple',    body: { credenciales: credSP, ambiente: 0, salida: 0, desde: desdeYMD,   hasta: hastaYMD } },
    { label: 'FechaDesdeHasta',body: { credenciales: credSP, ambiente: 0, salida: 0, FechaDesde: desdeUTC, FechaHasta: hastaUTC } },
    { label: 'credSP-local',   body: { credenciales: credSP, ambiente: 0, salida: 0, desde: desdeLocal, hasta: hastaLocal } },
    { label: 'ambiente1',      body: { credenciales: credSP, ambiente: 1, salida: 0, desde: desdeUTC,   hasta: hastaUTC } },
  ];

  const pausa = ms => new Promise(r => setTimeout(r, ms));
  let chosen = null;
  const intentos = [];
  for (const v of variantes) {
    let status, text;
    try { ({ status, text } = await doReq(v.body)); } catch (e) { intentos.push({ variante: v.label, error: e.message }); continue; }
    let d; try { d = JSON.parse(text); } catch (e) { d = null; }
    const items = parseItems(d);
    const total = (typeof d?.total === 'number') ? d.total : items.length;
    intentos.push({ variante: v.label, status, count: items.length, total, message: (d && d.message) || null, preview: (text || '').slice(0, 200) });
    if (items.length > 0 || total > 0) { chosen = { v, d, items, total, status }; break; }
    await pausa(350);   // respetar rate limit SF (2/seg)
  }

  if (!chosen) {
    return { items: [], total: 0, raw: intentos[0] || null, debug: { usado: null, intentos } };
  }

  // Paginación defensiva: si SF reporta más de los que trajo, recorrer páginas.
  let allItems = chosen.items.slice();
  const total = chosen.total;
  const pageSize = chosen.items.length || 50;
  if (total > allItems.length && allItems.length > 0) {
    let page = 2;
    while (allItems.length < total && page <= 300) {
      let resp; try { resp = await doReq(chosen.v.body, `?PageNumber=${page}&PageSize=${pageSize}`); } catch (e) { break; }
      let d; try { d = JSON.parse(resp.text); } catch (e) { break; }
      const more = parseItems(d);
      if (!more.length) break;
      allItems = allItems.concat(more);
      page++;
    }
  }

  // Dedupe por (tipo|folio) — si la paginación repite filas, NO deben parecer duplicados.
  const seen = new Set();
  const dedup = [];
  for (const it of allItems) {
    const nd = normalizeIssuedDoc(it);
    const key = nd ? `${nd.tipo}|${nd.folio}` : JSON.stringify(it);
    if (seen.has(key)) continue;
    seen.add(key); dedup.push(it);
  }

  return {
    items: dedup, total,
    raw: chosen.d,
    debug: {
      usado: chosen.v.label, status: chosen.status, total_sf: total,
      traidos_unicos: dedup.length,
      keys: (chosen.d && typeof chosen.d === 'object' && !Array.isArray(chosen.d)) ? Object.keys(chosen.d) : ['(array)'],
      sample_keys: dedup[0] ? Object.keys(dedup[0]) : []
    }
  };
}

// GET /api/notas-credito/detectar-duplicados?empresa_id=mt-inversiones&desde=YYYY-MM-DD&hasta=YYYY-MM-DD
// Detecta DTE con mismo (tipo + RUT receptor + monto + fecha) emitidos más de una vez.
// Devuelve, por grupo duplicado, los folios "extra" candidatos a anular vía NC.
app.get('/api/notas-credito/detectar-duplicados', requireAuth, async (req, res) => {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo administradores pueden detectar duplicados' });
  const empresaId = req.query.empresa_id;
  if (!empresaId) return res.status(400).json({ error: 'empresa_id requerido' });
  const empresas = getAppData('empresas');
  const empresa = empresas[empresaId];
  const sfConf = empresa?.simplefactura || {};
  if (!sfConf.rut_emisor || (!sfConf.username && !sfConf.api_token))
    return res.status(400).json({ error: 'Sin credenciales SimpleFactura configuradas para ' + empresaId });

  // Rango: por defecto últimos 10 días (cubre el incidente). Acepta desde/hasta YYYY-MM-DD.
  const hoy = todayCL();
  const desdeYMD = /^\d{4}-\d{2}-\d{2}$/.test(req.query.desde || '') ? req.query.desde : addDaysYMD(hoy, -10);
  const hastaYMD = /^\d{4}-\d{2}-\d{2}$/.test(req.query.hasta || '') ? req.query.hasta : hoy;

  try {
    const { items, total, raw, debug } = await sfFetchDocumentsIssued(sfConf, desdeYMD, hastaYMD);
    // Normalizar + dedupe por (tipo|folio): evita que filas repetidas parezcan duplicados
    const seen = new Set();
    const norm = [];
    for (const it of items) {
      const d = normalizeIssuedDoc(it);
      if (!d || !d.folio || d.tipo == null) continue;
      const k = `${d.tipo}|${d.folio}`;
      if (seen.has(k)) continue;
      seen.add(k); norm.push(d);
    }

    // Excluir folios ya acreditados previamente (NC emitida)
    const yaAcreditados = new Set(
      db.prepare("SELECT folio_ref FROM notas_credito WHERE empresa_id=? AND estado='emitida'").all(empresaId).map(r => String(r.folio_ref))
    );

    // Agrupar por (tipo | rut | monto | fecha)
    const grupos = new Map();
    for (const d of norm) {
      const key = `${d.tipo}|${d.rut}|${d.monto}|${d.fecha}`;
      if (!grupos.has(key)) grupos.set(key, []);
      grupos.get(key).push(d);
    }

    const candidatos = [];
    let gruposDuplicados = 0;
    for (const [key, docs] of grupos) {
      if (docs.length < 2) continue;
      gruposDuplicados++;
      // Mantener el folio más bajo como original; los demás son duplicados a anular
      docs.sort((a, b) => (parseInt(a.folio) || 0) - (parseInt(b.folio) || 0));
      const original = docs[0];
      for (let i = 1; i < docs.length; i++) {
        const dup = docs[i];
        if (yaAcreditados.has(String(dup.folio))) continue; // ya tiene NC
        candidatos.push({
          tipo_ref: dup.tipo,
          folio_ref: dup.folio,
          folio_original: original.folio,
          fch_ref: dup.fecha,
          rut: dup.rut,
          razon: dup.razon || original.razon || '',
          monto: dup.monto,
          repeticiones: docs.length
        });
      }
    }
    candidatos.sort((a, b) => (parseInt(a.folio_ref) || 0) - (parseInt(b.folio_ref) || 0));

    res.json({
      ok: true,
      empresa_id: empresaId,
      rango: { desde: desdeYMD, hasta: hastaYMD },
      total_emitidos_sf: total,
      total_analizados: norm.length,
      incompleto: total > norm.length,   // SF reportó más de los que pudimos leer (paginación)
      grupos_duplicados: gruposDuplicados,
      candidatos,
      diagnostico: {
        sample_normalizado: norm[0] || null,
        sample_raw_keys: items[0] ? Object.keys(items[0]) : [],
        raw_preview: (() => { try { return JSON.stringify(raw).slice(0, 600); } catch (e) { return null; } })(),
        sf_debug: debug || null,
        nota: 'Revisa cada candidato contra el portal del SII antes de confirmar. Si total_analizados < total_emitidos_sf, la lista puede estar incompleta.'
      }
    });
  } catch (err) {
    console.error('[NC DETECTAR]', err);
    res.status(500).json({ error: 'Error al consultar SimpleFactura: ' + err.message });
  }
});

// Construye las filas CSV de Notas de Crédito (tipo 61) con Referencia al DTE original.
function buildNcCsvRows(items, empresa) {
  const fechaHoy = fechaSfDDMMYYYY(todayCL());
  const itemDefault = empresa?.nombre_item_default || 'Anulación documento';
  return items.map((it, i) => {
    const tipoRef = parseInt(it.tipo_ref);
    const esExento = [34, 41].includes(tipoRef);
    const monto = Math.round(Number(it.monto) || 0);
    const razon = (it.razon || '').substring(0, 100);
    return [
      i + 1,                                  // Id
      61,                                     // TipoDte = Nota de Crédito Electrónica
      1,                                      // FmaPago: contado
      fechaHoy,                               // FechaEmision (hoy)
      fechaHoy,                               // Vencimiento
      rutParaSF(it.rut),                      // RutRecep
      '',                                     // GiroRecep
      'NO INFORMADO',                         // Contacto
      '',                                     // CorreoRecep (no reenviar)
      'NO INFORMADO',                         // DirRecep
      '', '',                                 // CmnaRecep, CiudadRecep
      razon,                                  // RazonSocialRecep
      '', '', '',                             // DirDest, CmnaDest, CiudadDest
      tipoRef,                                // ReferenciaTpoDocRef (tipo del DTE original)
      it.folio_ref,                           // ReferenciaFolioRef (folio a anular)
      fechaSfDDMMYYYY(it.fch_ref),            // ReferenciaFchRef
      'Anula documento emitido por duplicado',// ReferenciaRazonRef
      1,                                      // ReferenciaCodigo = 1 (Anula documento de referencia)
      '',                                     // CodigoProducto
      (it.nombre_item || itemDefault),        // NombreProducto
      `Anulación DTE ${tipoRef} folio ${it.folio_ref}`, // DescripcionProducto
      1,                                      // CantidadProducto
      monto,                                  // PrecioProducto
      'UNID',                                 // UnidadMedida
      0, 0, 0,                                // Descuento, Recargo, RebajaAvaluo
      esExento ? 1 : 0,                       // IndicadorExento (espeja el DTE original)
      monto,                                  // TotalProducto
      '', '', '', '', '', '',                 // GlosaDR..IndExeDR
      '',                                     // Correo
      '', '', ''                              // tracking interno (no aplica)
    ];
  });
}
function buildNcCsvContent(items, empresa) {
  let csv = SF_CSV_HEADERS.join(';') + '\n';
  for (const row of buildNcCsvRows(items, empresa)) csv += row.map(escaparCsvSF).join(';') + '\n';
  return '﻿' + csv;
}

// POST /api/notas-credito/emitir   body: { empresa_id, items:[{tipo_ref,folio_ref,fch_ref,rut,razon,monto}] }
// Emite las NC seleccionadas vía massiveInvoice (mismo canal que la facturación masiva).
app.post('/api/notas-credito/emitir', requireAuth, async (req, res) => {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo administradores pueden emitir notas de crédito' });
  const { empresa_id, items } = req.body || {};
  if (!empresa_id) return res.status(400).json({ error: 'empresa_id requerido' });
  if (!Array.isArray(items) || items.length === 0) return res.status(400).json({ error: 'Sin items a emitir' });

  // Lock anti doble-click (clave por empresa)
  const lockKey = `NC-${empresa_id}`;
  if (!lockEmision(lockKey, res)) {
    return res.status(409).json({ ok: false, error: 'Ya hay una emisión de notas de crédito en curso para esta empresa. Espera a que termine.' });
  }

  const empresas = getAppData('empresas');
  const empresa = empresas[empresa_id];
  const sfConf = empresa?.simplefactura || {};
  if (!sfConf.rut_emisor || (!sfConf.username && !sfConf.api_token))
    return res.status(400).json({ error: 'Sin credenciales SimpleFactura configuradas para ' + empresa_id });

  // Filtrar folios que YA tienen NC emitida (evita doble anulación)
  const yaAcreditados = new Set(
    db.prepare("SELECT folio_ref FROM notas_credito WHERE empresa_id=? AND estado='emitida'").all(empresa_id).map(r => String(r.folio_ref))
  );
  const aEmitir = [], yaConNc = [];
  for (const it of items) {
    if (!it.folio_ref || !it.rut || it.monto == null) continue;
    if (yaAcreditados.has(String(it.folio_ref))) { yaConNc.push(it.folio_ref); continue; }
    aEmitir.push(it);
  }
  if (aEmitir.length === 0) {
    return res.status(400).json({ error: 'Todos los folios seleccionados ya tienen Nota de Crédito emitida', ya_con_nc: yaConNc });
  }

  const now = nowCL();
  const ncBatchId = `NC-${empresa_id}-${Date.now()}`;
  try {
    const token = await sfGetToken(sfConf.username || 'api-token', sfConf.password, sfConf.api_token || null);
    const csvContent = buildNcCsvContent(aEmitir, empresa);
    const csvBuffer = Buffer.from(csvContent, 'utf8');
    const dataJson = JSON.stringify({
      rutEmisor: rutParaSF(sfConf.rut_emisor || empresa.rut || ''),
      nombreSucursal: (sfConf.nombre_sucursal || 'Casa Matriz').trim()
    });
    const { body: mpBody, contentType: mpCT } = buildMultipartBody(
      csvBuffer, 'input', `NotasCredito_${empresa_id}_${Date.now()}.csv`, 'text/csv', { data: dataJson }
    );
    let uploadResp = await fetch(`${SF_API}/massiveInvoice`, {
      method: 'POST', headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': mpCT }, body: mpBody
    });
    if (uploadResp.status === 401) {
      delete sfTokenCache[sfConf.username];
      const nt = await sfGetToken(sfConf.username || 'api-token', sfConf.password, sfConf.api_token || null);
      uploadResp = await fetch(`${SF_API}/massiveInvoice`, {
        method: 'POST', headers: { 'Authorization': `Bearer ${nt}`, 'Content-Type': mpCT }, body: mpBody
      });
    }
    const rawText = await uploadResp.text();
    console.log(`[NC EMITIR] HTTP ${uploadResp.status} → ${rawText.substring(0, 600)}`);
    let data; try { data = JSON.parse(rawText); } catch (e) { data = { raw: rawText }; }

    // Map idCsv → folio NC (mismo formato de respuesta que la facturación masiva)
    const dataArr = Array.isArray(data?.data) ? data.data : [];
    const errorsArr = Array.isArray(data?.errors) ? data.errors : [];
    const folioPorIdCsv = new Map();
    for (const d of dataArr) { const idc = parseInt(d?.idCsv); if (idc && d?.folio) folioPorIdCsv.set(idc, String(d.folio)); }
    const errorPorIdCsv = new Map();
    const erroresSinIdCsv = [];
    for (const e of errorsArr) {
      if (e && typeof e === 'object' && e.idCsv) errorPorIdCsv.set(parseInt(e.idCsv), e.error || e.message || JSON.stringify(e));
      else if (e != null) erroresSinIdCsv.push(typeof e === 'object' ? JSON.stringify(e) : String(e));
    }

    const insNc = db.prepare(`INSERT INTO notas_credito
      (empresa_id, nc_batch_id, tipo_ref, folio_ref, fch_ref, rut, razon_social, monto, folio_nc, estado, error, created_at)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`);
    let emitidas = 0, conError = 0;
    const resultados = [];
    const huboEstructura = folioPorIdCsv.size > 0 || errorPorIdCsv.size > 0;
    db.transaction(() => {
      for (let i = 0; i < aEmitir.length; i++) {
        const it = aEmitir[i]; const idCsv = i + 1;
        const folioNc = folioPorIdCsv.get(idCsv);
        const errLinea = errorPorIdCsv.get(idCsv);
        // Si SF no entregó estructura por línea pero el HTTP fue OK, asumir emitida.
        const okSinEstructura = !huboEstructura && uploadResp.ok && erroresSinIdCsv.length === 0;
        if (folioNc || okSinEstructura) {
          insNc.run(empresa_id, ncBatchId, parseInt(it.tipo_ref), String(it.folio_ref), fechaYMD(it.fch_ref),
            it.rut, (it.razon || '').substring(0, 100), Math.round(Number(it.monto) || 0), folioNc || null, 'emitida', null, now);
          emitidas++; resultados.push({ folio_ref: it.folio_ref, estado: 'emitida', folio_nc: folioNc || null });
        } else {
          const motivo = errLinea || erroresSinIdCsv.join(' | ') || `HTTP ${uploadResp.status}`;
          insNc.run(empresa_id, ncBatchId, parseInt(it.tipo_ref), String(it.folio_ref), fechaYMD(it.fch_ref),
            it.rut, (it.razon || '').substring(0, 100), Math.round(Number(it.monto) || 0), null, 'error', motivo, now);
          conError++; resultados.push({ folio_ref: it.folio_ref, estado: 'error', error: motivo });
        }
      }
    })();

    const mensaje = `Notas de crédito: ${emitidas} emitidas, ${conError} con error de ${aEmitir.length}` +
      (yaConNc.length ? ` (${yaConNc.length} omitidas por ya tener NC)` : '');
    res.json({
      ok: emitidas > 0, nc_batch_id: ncBatchId, emitidas, con_error: conError,
      omitidas_ya_con_nc: yaConNc, httpStatus: uploadResp.status, mensaje, resultados
    });
  } catch (err) {
    console.error('[NC EMITIR FATAL]', err);
    res.status(500).json({ error: 'Error al emitir notas de crédito: ' + err.message });
  }
});

// GET /api/notas-credito/historial?empresa_id=...  — NC ya emitidas (trazabilidad)
app.get('/api/notas-credito/historial', requireAuth, (req, res) => {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo administradores' });
  const empresaId = req.query.empresa_id;
  const rows = empresaId
    ? db.prepare('SELECT * FROM notas_credito WHERE empresa_id=? ORDER BY id DESC LIMIT 500').all(empresaId)
    : db.prepare('SELECT * FROM notas_credito ORDER BY id DESC LIMIT 500').all();
  res.json({ ok: true, notas: rows });
});

// Test SimpleFactura connectivity
app.get('/api/facturacion/test-sf/:empresa_id', requireAuth, async (req, res) => {
  const empresas = getAppData('empresas');
  const empresa = empresas[req.params.empresa_id];
  const sfConf = empresa?.simplefactura || {};
  if (!sfConf.api_token && !sfConf.username) return res.status(400).json({ error: 'Credenciales no configuradas' });
  const email = sfConf.username || 'api-token';
  // Invalidar caché para forzar obtención fresca en el test
  delete sfTokenCache[email];
  try {
    const token = await sfGetToken(email, sfConf.password, sfConf.api_token || null);
    const claims = sfDecodeJwt(token);
    const nombreSucursal = (sfConf.nombre_sucursal || 'Casa Matriz').trim();
    const rutEmisorSF_test = (sfConf.rut_emisor_sf || '').trim() || null;
    const manualSucId = (sfConf.sucursal_id_sf || '').trim() || null;
    const manualEmId  = (sfConf.emisor_id_sf  || '').trim() || null;
    // También obtener sucursalId UUID para diagnóstico
    const sucursalUUID = await sfGetSucursalId(email, sfConf.password, nombreSucursal, rutEmisorSF_test, manualSucId, manualEmId);
    const emisorId = sfTokenCache[email]?.emisorId || null;
    let solicitudObj;
    if (sucursalUUID) {
      solicitudObj = { sucursalId: sucursalUUID };
      if (emisorId) solicitudObj.idEmisor = emisorId;
    } else {
      solicitudObj = { Credenciales: { RutEmisor: rutParaSF(empresa.simplefactura?.rut_emisor || ''), NombreSucursal: nombreSucursal } };
    }
    res.json({
      ok: true,
      mensaje: `Login exitoso para ${email}`,
      jwtClaims: claims,
      sucursalUUID: sucursalUUID || 'no encontrado',
      emisorId: emisorId || 'no encontrado',
      solicitudStringQueSeEnviara: JSON.stringify(solicitudObj)
    });
  } catch(e) {
    res.json({ ok: false, error: e.message });
  }
});

// ── Helper: consulta DTE emitidos directamente a SF ──────────────────────────
// GET https://api.simplefactura.cl/documentsIssued
// Retorna la lista de DTEs emitidos en el rango [desde, hasta] (ISO date strings).
// Usa Bearer token + body JSON con credenciales (rutEmisor, nombreSucursal).
// Cache en memoria: 5 minutos por empresa + rango.
const sfDteCountCache = {};
async function sfGetDteIssuedCount(sfConf, desdeISO, hastaISO) {
  const cacheKey = `${sfConf.rut_emisor}|${desdeISO}|${hastaISO}`;
  const cached = sfDteCountCache[cacheKey];
  if (cached && Date.now() < cached.expiresAt) return cached.result;

  const email = sfConf.username || 'api-token';
  const token = await sfGetToken(email, sfConf.password, sfConf.api_token || null);

  const reqBody = {
    credenciales: {
      rutEmisor: rutParaSF(sfConf.rut_emisor || ''),
      nombreSucursal: (sfConf.nombre_sucursal || 'Casa Matriz').trim()
    },
    ambiente: 0,          // 0 = Producción
    salida: 0,            // 0 = JSON
    desde: desdeISO,
    hasta: hastaISO
  };

  // Usar https nativo para garantizar que el body se envíe en GET
  // (fetch nativo de Node.js puede ignorar body en GET según implementación)
  const bodyStr = JSON.stringify(reqBody);
  const text = await new Promise((resolve, reject) => {
    const https = require('https');
    const url   = new URL(`${SF_API}/documentsIssued`);
    const opts  = {
      hostname: url.hostname,
      path:     url.pathname + url.search,
      method:   'GET',
      headers:  {
        'Authorization':  `Bearer ${token}`,
        'Content-Type':   'application/json',
        'Content-Length': Buffer.byteLength(bodyStr)
      }
    };
    const req = https.request(opts, r => {
      let buf = '';
      r.on('data', c => buf += c);
      r.on('end', () => resolve(buf));
    });
    req.on('error', reject);
    req.write(bodyStr);
    req.end();
  });

  let data;
  try { data = JSON.parse(text); } catch(e) { throw new Error('SF respuesta no JSON: ' + text.slice(0, 200)); }
  console.log(`[SF documentsIssued] status http, respuesta tipo=${Array.isArray(data)?'array':typeof data}, preview:`, JSON.stringify(data)?.slice(0, 300));

  // La respuesta puede ser un array directo o un PagedResponse { data: [...] }
  let items;
  if (Array.isArray(data))            items = data;
  else if (Array.isArray(data?.data)) items = data.data;
  else if (typeof data?.total === 'number') {
    // Solo devuelve total sin items — usar directo
    const result = { count: data.total, source: 'sf-api', raw: data };
    sfDteCountCache[cacheKey] = { result, expiresAt: Date.now() + 5 * 60 * 1000 };
    return result;
  } else {
    // Respuesta inesperada — retornar con rawpreview para diagnóstico
    console.warn('[SF documentsIssued] respuesta inesperada:', JSON.stringify(data)?.slice(0, 500));
    return { count: null, source: 'sf-api-error', raw: data, text: text.slice(0, 500) };
  }

  const result = { count: items.length, source: 'sf-api', pageInfo: { total: data?.total, pageSize: data?.pageSize } };
  sfDteCountCache[cacheKey] = { result, expiresAt: Date.now() + 5 * 60 * 1000 };
  return result;
}

// GET /api/diagnostico/sf-documentsIssued?empresa_id=tg-inversiones  (raw, admin only)
// Diagnóstico: muestra la respuesta cruda de SF para depurar el conteo de DTE
app.get('/api/diagnostico/sf-documentsIssued', requireAuth, async (req, res) => {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo admin' });
  const empresaId = req.query.empresa_id || 'tg-inversiones';
  const empresas  = getAppData('empresas');
  const emp = empresas[empresaId];
  const sfConf = emp?.simplefactura || {};
  if (!sfConf.rut_emisor || (!sfConf.username && !sfConf.api_token))
    return res.status(400).json({ error: 'Sin credenciales SF para ' + empresaId });

  const nowStr  = nowCL();
  const mesMM   = nowStr.slice(3, 5);
  const anioYYYY = nowStr.slice(6, 10);
  const mesNum  = parseInt(mesMM, 10);
  const anioNum = parseInt(anioYYYY, 10);
  const desde   = new Date(Date.UTC(anioNum, mesNum - 1, 1, 0, 0, 0)).toISOString();
  const hasta   = new Date(Date.UTC(anioNum, mesNum,     0, 23, 59, 59)).toISOString();

  try {
    const email = sfConf.username || 'api-token';
    delete sfTokenCache[email];
    const token = await sfGetToken(email, sfConf.password, sfConf.api_token || null);

    const rutSinPuntos  = rutParaSF(sfConf.rut_emisor || '');
    const rutConPts     = rutConPuntos(sfConf.rut_emisor || '');
    const sucursal      = (sfConf.nombre_sucursal || 'Casa Matriz').trim();
    // Fechas locales Chile sin Z (por si SF interpreta como hora local)
    const desdeLocal    = `${anioNum}-${mesMM}-01T00:00:00`;
    const hastaLocal    = `${anioNum}-${mesMM}-${new Date(anioNum, mesNum, 0).getDate().toString().padStart(2,'0')}T23:59:59`;

    // Probar 4 variantes del body para encontrar la que devuelve registros
    const variantes = [
      { label: 'A: sin cred, fechas UTC',    body: { ambiente:0, salida:0, desde, hasta } },
      { label: 'B: sin cred, fechas local',  body: { ambiente:0, salida:0, desde: desdeLocal, hasta: hastaLocal } },
      { label: 'C: cred sin puntos, UTC',    body: { credenciales: { rutEmisor: rutSinPuntos, nombreSucursal: sucursal }, ambiente:0, salida:0, desde, hasta } },
      { label: 'D: cred con puntos, UTC',    body: { credenciales: { rutEmisor: rutConPts,    nombreSucursal: sucursal }, ambiente:0, salida:0, desde, hasta } },
      { label: 'E: cred con puntos, local',  body: { credenciales: { rutEmisor: rutConPts,    nombreSucursal: sucursal }, ambiente:0, salida:0, desde: desdeLocal, hasta: hastaLocal } },
      { label: 'F: rutEmisor top-level',     body: { rutEmisor: rutConPts, ambiente:0, salida:0, desde, hasta } },
    ];

    const https = require('https');
    const tryVariant = (bodyObj) => new Promise((resolve, reject) => {
      const bodyStr = JSON.stringify(bodyObj);
      const url = new URL(`${SF_API}/documentsIssued`);
      const opts = {
        hostname: url.hostname, path: url.pathname + url.search, method: 'GET',
        headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(bodyStr) }
      };
      const req = https.request(opts, r => {
        let buf = '';
        r.on('data', c => buf += c);
        r.on('end', () => resolve({ statusCode: r.statusCode, rawText: buf }));
      });
      req.on('error', reject);
      req.write(bodyStr);
      req.end();
    });

    const resultados = [];
    for (const v of variantes) {
      const { statusCode, rawText } = await tryVariant(v.body);
      let parsed; try { parsed = JSON.parse(rawText); } catch(e) { parsed = null; }
      const count = Array.isArray(parsed) ? parsed.length
                  : Array.isArray(parsed?.data) ? parsed.data.length
                  : typeof parsed?.total === 'number' ? parsed.total : null;
      resultados.push({
        variante: v.label,
        statusCode,
        count,
        message: parsed?.message || null,
        preview: rawText.slice(0, 300)
      });
    }

    res.json({
      empresa: empresaId, desde, hasta, desdeLocal, hastaLocal,
      rutSinPuntos, rutConPts, sucursal,
      resultados
    });
  } catch(e) {
    res.status(500).json({ error: e.message });
  }
});

// GET /api/dashboard/dte-sf-count?empresa_id=tg-inversiones  (o sin empresa_id = todas)
// Llama a SF y retorna cuántos DTE fueron emitidos en el mes actual.
// Admin-only, respuesta asíncrona (puede tardar 1-3 s).
app.get('/api/dashboard/dte-sf-count', requireAuth, async (req, res) => {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo admin' });
  const empresaId = req.query.empresa_id || null;
  const empresas  = getAppData('empresas');

  // Calcular rango del mes actual en zona Chile
  const nowStr   = nowCL();
  const mesMM    = nowStr.slice(3, 5);   // "04"
  const anioYYYY = nowStr.slice(6, 10);  // "2026"
  const mesNum   = parseInt(mesMM, 10);
  const anioNum  = parseInt(anioYYYY, 10);
  const desde    = new Date(Date.UTC(anioNum, mesNum - 1, 1, 0, 0, 0)).toISOString();
  const hasta    = new Date(Date.UTC(anioNum, mesNum,     0, 23, 59, 59)).toISOString();

  const ids = empresaId
    ? [empresaId]
    : ['tg-inversiones', 'mt-inversiones', 'ts-capital', 'vanher-capital'];

  const resultados = {};
  let totalSF = 0;

  for (const eid of ids) {
    const emp = empresas[eid];
    const sfConf = emp?.simplefactura || {};
    if (!sfConf.rut_emisor || (!sfConf.username && !sfConf.api_token)) {
      resultados[eid] = { count: null, error: 'Sin credenciales SF', source: 'no-config' };
      continue;
    }
    try {
      const r = await sfGetDteIssuedCount(sfConf, desde, hasta);
      resultados[eid] = r;
      if (typeof r.count === 'number') totalSF += r.count;
    } catch(e) {
      resultados[eid] = { count: null, error: e.message, source: 'sf-api-error' };
    }
  }

  res.json({ mesMM, anioYYYY, desde, hasta, total: totalSF, empresas: resultados });
});

// Helper: obtiene la lista global de TipoPlantilla desde GET /api/Plantilla/list
// Respuesta: PagedResponse { data: [TipoPlantillaEnt], pageNumber, pageSize, ... }
async function sfGetTiposPlantilla(token) {
  const r = await fetch(`${SF_BASE}/Plantilla/list?PageNumber=1&PageSize=200`, {
    method: 'GET',
    headers: { 'Authorization': `Bearer ${token}` }
  });
  const body = await r.text();
  let parsed;
  try { parsed = JSON.parse(body); } catch(e) { return []; }
  // PagedResponse → items en .data
  if (Array.isArray(parsed)) return parsed;
  if (Array.isArray(parsed?.data)) return parsed.data;
  return [];
}

// Helper: obtiene PlantillaEmisor del emisor (sin filtro Activo para obtener todas)
async function sfGetPlantillasEmisor(token, emisorId) {
  const r = await fetch(`${SF_BASE}/PlantillaEmisor/list/filter?EmisorId=${emisorId}&PageNumber=1&PageSize=100`, {
    method: 'GET',
    headers: { 'Authorization': `Bearer ${token}` }
  });
  const body = await r.text();
  let parsed;
  try { parsed = JSON.parse(body); } catch(e) { return []; }
  if (Array.isArray(parsed)) return parsed;
  if (Array.isArray(parsed?.data)) return parsed.data;
  if (Array.isArray(parsed?.items)) return parsed.items;
  return [];
}

// Diagnóstico de plantillas: lista las plantillas del emisor y resuelve tipos DTE
app.get('/api/facturacion/diagnostico-plantillas/:empresa_id', requireAuth, async (req, res) => {
  const empresas = getAppData('empresas');
  const empresa  = empresas[req.params.empresa_id];
  const sfConf   = empresa?.simplefactura || {};
  if (!sfConf.username) return res.status(400).json({ error: 'Credenciales no configuradas' });
  const email = sfConf.username;
  try {
    const token = await sfGetToken(email, sfConf.password);
    const nombreSucursal = (sfConf.nombre_sucursal || 'Casa Matriz').trim();
    const rutEmisorSF_diag = (sfConf.rut_emisor_sf || '').trim() || null;
    const manualSucId_diag = (sfConf.sucursal_id_sf || '').trim() || null;
    const manualEmId_diag  = (sfConf.emisor_id_sf  || '').trim() || null;
    await sfGetSucursalId(email, sfConf.password, nombreSucursal, rutEmisorSF_diag, manualSucId_diag, manualEmId_diag);
    const emisorId = sfTokenCache[email]?.emisorId || null;
    if (!emisorId) return res.status(400).json({ error: 'No se pudo obtener emisorId de SF' });

    // 1. Plantillas del emisor
    const plantillasEmisor = await sfGetPlantillasEmisor(token, emisorId);

    // 2. Tipos globales: GET /api/Plantilla/list → PagedResponse { data: [TipoPlantillaEnt] }
    //    TipoPlantillaEnt.tipoPlantillaId = mismo UUID que PlantillaEmisor.tipoPlantillaId
    //    TipoPlantillaEnt.codigoTipoDte   = código DTE entero (33, 34, 39, 41...)
    const tiposPlantilla = await sfGetTiposPlantilla(token);

    // 3. Construir mapa tipoPlantillaId → TipoPlantillaEnt para cruce
    const tipoMap = {};
    for (const t of tiposPlantilla) {
      const tid = t.tipoPlantillaId || t.TipoPlantillaId;
      if (tid) tipoMap[tid] = t;
    }

    // 4. Enriquecer plantillasEmisor con codigoTipoDte
    const plantillasEnriquecidas = plantillasEmisor.map(p => {
      const tid  = p.tipoPlantillaId || p.TipoPlantillaId;
      const tipo = tipoMap[tid];
      return {
        ...p,
        _codigoDte: tipo?.codigoTipoDte ?? null,
        _nombreDte: tipo?.nombreTipoDte ?? tipo?.descripcion ?? null
      };
    });

    const activas      = plantillasEnriquecidas.filter(p => p.activo === true || p.Activo === true);
    const dtesCubiertos = [...new Set(activas.map(p => p._codigoDte).filter(v => v !== null))];

    res.json({
      ok: true,
      emisorId,
      plantillasEmisorTotal: plantillasEnriquecidas.length,
      plantillasActivas: activas.length,
      tiposPlantillaGlobal: tiposPlantilla.length,
      dtesCubiertos,
      tieneTipo34: dtesCubiertos.includes(34),
      tieneTipo33: dtesCubiertos.includes(33),
      plantillasEmisor: plantillasEnriquecidas,
      tiposPlantillaDisponibles: tiposPlantilla.map(t => ({
        tipoPlantillaId: t.tipoPlantillaId,
        codigoTipoDte: t.codigoTipoDte,
        nombreTipoDte: t.nombreTipoDte,
        existente: t.existente
      })),
      raw: { primerPlantilla: JSON.stringify(plantillasEmisor[0] || {}) }
    });
  } catch(e) {
    res.json({ ok: false, error: e.message, stack: e.stack?.substring(0, 500) });
  }
});

// Activar plantillas SF para los tipos DTE pedidos (default: 33 y 34)
app.post('/api/facturacion/activar-plantillas/:empresa_id', requireAuth, async (req, res) => {
  const empresas = getAppData('empresas');
  const empresa  = empresas[req.params.empresa_id];
  const sfConf   = empresa?.simplefactura || {};
  if (!sfConf.username) return res.status(400).json({ error: 'Credenciales no configuradas' });
  const email = sfConf.username;
  const tiposDte = req.body?.tipos_dte || [33, 34];

  try {
    const token = await sfGetToken(email, sfConf.password);
    const nombreSucursal = (sfConf.nombre_sucursal || 'Casa Matriz').trim();
    const rutEmisorSF_act = (sfConf.rut_emisor_sf || '').trim() || null;
    const manualSucId_act = (sfConf.sucursal_id_sf || '').trim() || null;
    const manualEmId_act  = (sfConf.emisor_id_sf  || '').trim() || null;
    await sfGetSucursalId(email, sfConf.password, nombreSucursal, rutEmisorSF_act, manualSucId_act, manualEmId_act);
    const emisorId = sfTokenCache[email]?.emisorId || null;
    if (!emisorId) return res.status(400).json({ error: 'No se pudo obtener emisorId de SF' });

    // Obtener tipos globales (PagedResponse.data)
    const tiposGlobal = await sfGetTiposPlantilla(token);
    const tipoMap     = {};
    for (const t of tiposGlobal) {
      const tid = t.tipoPlantillaId || t.TipoPlantillaId;
      if (tid) tipoMap[tid] = t;
    }

    // Obtener plantillas del emisor
    const plantillas = await sfGetPlantillasEmisor(token, emisorId);

    // Enriquecer con código DTE
    const enriquecidas = plantillas.map(p => ({
      ...p,
      _codigoDte: tipoMap[p.tipoPlantillaId || p.TipoPlantillaId]?.codigoTipoDte ?? null
    }));

    const resultados = [];

    // Paso 1: activar plantillas inactivas para tipos pedidos
    for (const p of enriquecidas) {
      const codDte = p._codigoDte;
      if (codDte !== null && !tiposDte.includes(codDte)) continue;
      const activo = p.activo === true || p.Activo === true;
      const pid    = p.plantillaEmisorId || p.PlantillaEmisorId;
      const tid    = p.tipoPlantillaId   || p.TipoPlantillaId;
      if (activo) { resultados.push({ paso: 'activate', codDte, pid: pid?.substring(0,8), resultado: 'ya activa' }); continue; }
      const body = JSON.stringify({ plantillaEmisorId: pid, emisorId, tipoPlantillaId: tid, activo: true, nombrePlantilla: p.nombrePlantilla || '' });
      const r = await fetch(`${SF_BASE}/PlantillaEmisor/activate`, {
        method: 'POST',
        headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json' },
        body
      });
      const rBody = await r.text();
      resultados.push({ paso: 'activate', codDte, pid: pid?.substring(0,8), http: r.status, respuesta: rBody.substring(0, 300) });
    }

    // Paso 2: asignar tipos faltantes usando /assign?emisorId=...&plantillaId=...&activate=true
    // IMPORTANTE: /api/PlantillaEmisor/assign usa QUERY PARAMS (no JSON body)
    const dtesYaCubiertos = new Set(enriquecidas.filter(p => p.activo === true || p.Activo === true).map(p => p._codigoDte).filter(Boolean));
    for (const tipoDte of tiposDte) {
      if (dtesYaCubiertos.has(tipoDte)) { resultados.push({ paso: 'assign', codDte: tipoDte, resultado: 'ya cubierto' }); continue; }
      const tipoGlobal = tiposGlobal.find(t => t.codigoTipoDte === tipoDte);
      if (!tipoGlobal) {
        resultados.push({ paso: 'assign', codDte: tipoDte, resultado: `tipo DTE ${tipoDte} no encontrado en plantillas globales (${tiposGlobal.length} disponibles)` });
        continue;
      }
      const plantillaId = tipoGlobal.tipoPlantillaId || tipoGlobal.TipoPlantillaId;
      // Usar query params tal como especifica el Swagger
      const url = `${SF_BASE}/PlantillaEmisor/assign?emisorId=${emisorId}&plantillaId=${plantillaId}&activate=true`;
      const r = await fetch(url, {
        method: 'POST',
        headers: { 'Authorization': `Bearer ${token}`, 'Content-Type': 'application/json' }
      });
      const rBody = await r.text();
      resultados.push({ paso: 'assign', codDte: tipoDte, plantillaId: plantillaId?.substring(0,8), http: r.status, respuesta: rBody.substring(0, 400) });
    }

    res.json({ ok: true, emisorId, tiposGlobal: tiposGlobal.length, plantillasEmisor: plantillas.length, resultados });
  } catch(e) {
    res.json({ ok: false, error: e.message });
  }
});

// Listar todos los emisores/sucursales disponibles en la cuenta SF (útil para cuentas multi-RUT)
app.get('/api/facturacion/listar-emisores/:empresa_id', requireAuth, async (req, res) => {
  const empresas = getAppData('empresas');
  const empresa  = empresas[req.params.empresa_id];
  const sfConf   = empresa?.simplefactura || {};
  if (!sfConf.username) return res.status(400).json({ error: 'Credenciales no configuradas' });
  const email = sfConf.username;
  try {
    const token = await sfGetToken(email, sfConf.password);
    const resp = await fetch(`${SF_BASE}/Sucursal/list/filter`, {
      method: 'GET',
      headers: { 'Authorization': `Bearer ${token}` }
    });
    const raw  = await resp.text();
    const body = JSON.parse(raw);
    const lista = Array.isArray(body) ? body : (Array.isArray(body?.data) ? body.data : []);
    const sucursales = lista.map(s => ({
      emisorNombre:   s.emisorNombre  || s.EmisorNombre  || s.nombre || s.Nombre || '',
      rutEmisor:      s.rutEmisor     || s.RutEmisor     || '',
      nombreSucursal: s.nombre        || s.Nombre        || '',
      sucursalId:     s.sucursalId    || s.SucursalId    || '',
      emisorId:       s.emisorId      || s.EmisorId      || '',
      activa:         s.activa !== false
    }));
    res.json({ ok: true, sucursales, rawPrimer: lista[0] ? JSON.stringify(lista[0]).substring(0, 800) : '' });
  } catch(e) {
    res.json({ ok: false, error: e.message });
  }
});

// Diagnóstico: muestra los claims del JWT de SimpleFactura (útil para depurar solicitudString)
app.get('/api/facturacion/debug-jwt/:empresa_id', requireAuth, async (req, res) => {
  const empresas = getAppData('empresas');
  const empresa = empresas[req.params.empresa_id];
  if (!empresa?.simplefactura?.username) return res.status(400).json({ error: 'Credenciales no configuradas' });
  const email = empresa.simplefactura.username;
  try {
    const token = await sfGetToken(email, empresa.simplefactura.password);
    const claims = sfDecodeJwt(token);
    res.json({ ok: true, claims, tokenPreview: token.substring(0, 40) + '...' });
  } catch(e) {
    res.json({ ok: false, error: e.message });
  }
});

// ── Historial de facturación ─────────────────────────────────────────────────
app.get('/api/facturacion/historial', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  const { buscar, fecha_desde, fecha_hasta, tipo_dte, limit: lim, offset: off } = req.query;
  const pageLimit = Math.min(parseInt(lim) || 100, 500);
  const pageOffset = parseInt(off) || 0;

  let sql = `SELECT m.id, m.empresa_id, m.fecha, m.monto, m.monto_total, m.rut, m.rut_normalizado,
             m.razon_social, m.nombre_origen, m.tipo_dte, m.estado, m.banco_cartola, m.email_receptor,
             m.giro, m.direccion, m.comuna, m.ciudad, m.lote_id, m.fecha_facturacion, m.id_transferencia,
             lf.nombre as lote_nombre
             FROM movimientos m
             LEFT JOIN lotes_facturacion lf ON m.lote_id = lf.lote_id
             WHERE m.estado = 'facturado'`;
  const params = [];

  if (empresaId) { sql += ' AND m.empresa_id = ?'; params.push(empresaId); }
  if (fecha_desde) { sql += ' AND m.fecha >= ?'; params.push(fecha_desde); }
  if (fecha_hasta) { sql += ' AND m.fecha <= ?'; params.push(fecha_hasta); }
  if (tipo_dte) { sql += ' AND m.tipo_dte = ?'; params.push(parseInt(tipo_dte)); }

  // Buscador: por nombre, RUT o monto
  if (buscar) {
    const term = buscar.trim();
    // Detectar si es búsqueda por monto (solo números y puntos/comas)
    if (/^[\d.,]+$/.test(term)) {
      const montoNum = parseFloat(term.replace(/\./g, '').replace(',', '.'));
      if (!isNaN(montoNum)) {
        sql += ' AND (m.monto_total = ? OR m.monto = ?)';
        params.push(montoNum, montoNum);
      }
    } else {
      sql += ` AND (m.razon_social LIKE ? OR m.nombre_origen LIKE ? OR m.rut LIKE ? OR m.rut_normalizado LIKE ?)`;
      const like = `%${term}%`;
      params.push(like, like, like, like);
    }
  }

  // Count total
  const countSql = sql.replace(/SELECT .+ FROM/, 'SELECT COUNT(*) as total FROM');
  const total = db.prepare(countSql).get(...params)?.total || 0;

  sql += ' ORDER BY m.fecha_facturacion DESC, m.id DESC LIMIT ? OFFSET ?';
  params.push(pageLimit, pageOffset);

  const movs = db.prepare(sql).all(...params);

  // Estadísticas resumen
  const statsSql = sql.replace(/SELECT .+ FROM/, 'SELECT COUNT(*) as cnt, SUM(monto_total) as suma FROM')
    .replace(/ORDER BY .+$/, '');
  // Re-run without limit/offset for stats
  const statsParams = params.slice(0, -2); // remove limit and offset
  const stats = db.prepare(
    `SELECT COUNT(*) as cnt, COALESCE(SUM(monto_total),0) as suma FROM movimientos WHERE estado = 'facturado'`
    + (empresaId ? ' AND empresa_id = ?' : '')
  ).get(...(empresaId ? [empresaId] : []));

  res.json({ movimientos: movs, total, stats });
});

// Mark lote as manually exported
app.post('/api/facturacion/marcar-exportado/:lote_id', requireAuth, (req, res) => {
  const now = nowCL();
  db.prepare("UPDATE lotes_facturacion SET estado = 'exportado_manual', metodo = 'csv_manual', updated_at = ? WHERE lote_id = ?")
    .run(now, req.params.lote_id);
  // Also update movimientos
  db.prepare("UPDATE movimientos SET estado = 'facturado', fecha_facturacion = ?, updated_at = ? WHERE lote_id = ?")
    .run(now, now, req.params.lote_id);
  res.json({ ok: true });
});

// ── Export CSV for SimpleFactura manual upload ───────────────────────────────
app.get('/api/facturacion/exportar-csv/:lote_id', requireAuth, (req, res) => {
  const loteId = req.params.lote_id;
  const movs = db.prepare('SELECT * FROM movimientos WHERE lote_id = ?').all(loteId);
  if (movs.length === 0) return res.status(404).json({ error: 'Lote sin movimientos' });

  const empresas = getAppData('empresas');
  const lote = db.prepare('SELECT * FROM lotes_facturacion WHERE lote_id = ?').get(loteId);
  const empresa = empresas[lote?.empresa_id] || {};

  const csv = buildSfCsvContent(movs, empresa);
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="Facturacion_${lote?.empresa_id}_${loteId}.csv"`);
  res.send(csv);
});

// Export movimientos as CSV (without lote - for manual selection)
app.post('/api/facturacion/exportar-seleccion', requireAuth, (req, res) => {
  const { movimiento_ids, empresa_id } = req.body;
  const empresaId = req.user.role === 'admin' ? empresa_id : req.user.empresa;
  const placeholders = movimiento_ids.map(() => '?').join(',');
  const movs = db.prepare(`SELECT * FROM movimientos WHERE id IN (${placeholders})`).all(...movimiento_ids);

  const empresas = getAppData('empresas');
  const empresa = empresas[empresaId] || {};

  const csv = buildSfCsvContent(movs, empresa);
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="Facturacion_${empresaId}_seleccion.csv"`);
  res.send(csv);
});

// ── Dashboard stats ──────────────────────────────────────────────────────────
app.get('/api/dashboard', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  const stats = {};

  const empresaIds = empresaId ? [empresaId] : ['tg-inversiones', 'mt-inversiones', 'ts-capital'];

  for (const eid of empresaIds) {
    const total = db.prepare('SELECT COUNT(*) as cnt FROM movimientos WHERE empresa_id = ?').get(eid).cnt;
    const pendientes = db.prepare("SELECT COUNT(*) as cnt FROM movimientos WHERE empresa_id = ? AND estado = 'pendiente'").get(eid).cnt;
    const listos = db.prepare("SELECT COUNT(*) as cnt FROM movimientos WHERE empresa_id = ? AND estado = 'listo'").get(eid).cnt;
    const facturados = db.prepare("SELECT COUNT(*) as cnt FROM movimientos WHERE empresa_id = ? AND estado = 'facturado'").get(eid).cnt;
    const montoTotal = db.prepare('SELECT COALESCE(SUM(monto),0) as s FROM movimientos WHERE empresa_id = ?').get(eid).s;
    const montoFacturado = db.prepare("SELECT COALESCE(SUM(monto),0) as s FROM movimientos WHERE empresa_id = ? AND estado = 'facturado'").get(eid).s;
    const totalClientes = db.prepare('SELECT COUNT(*) as cnt FROM clientes WHERE empresa_id = ?').get(eid).cnt;
    const totalLotes = db.prepare('SELECT COUNT(*) as cnt FROM lotes_facturacion WHERE empresa_id = ?').get(eid).cnt;

    stats[eid] = { total, pendientes, listos, facturados, montoTotal, montoFacturado, totalClientes, totalLotes };
  }

  res.json(stats);
});

// ── Advanced Dashboard stats (monthly breakdown, trends) ────────────────────
app.get('/api/dashboard/advanced', requireAuth, (req, res) => {
  const empresaId = filterByEmpresa(req);
  const empresaIds = empresaId ? [empresaId] : ['tg-inversiones', 'mt-inversiones', 'ts-capital'];

  // Last 12 months data
  const months = [];
  const now = new Date();
  for (let i = 11; i >= 0; i--) {
    const d = new Date(now.getFullYear(), now.getMonth() - i, 1);
    months.push({
      year: d.getFullYear(),
      month: d.getMonth() + 1,
      label: d.toLocaleDateString('es-CL', { month: 'short', year: '2-digit' }),
      start: `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,'0')}-01`,
      end: `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,'0')}-31`
    });
  }

  // Helper to normalize date to YYYY-MM for grouping
  function extractYM(fecha) {
    if (!fecha) return null;
    const s = String(fecha).trim().split('T')[0].split(' ')[0];
    if (/^\d{4}-\d{2}-\d{2}$/.test(s)) return s.slice(0, 7);
    if (/^\d{1,2}\/\d{1,2}\/\d{4}$/.test(s)) {
      const [d, m, y] = s.split('/');
      return `${y}-${m.padStart(2, '0')}`;
    }
    if (/^\d{1,2}-\d{1,2}-\d{4}$/.test(s)) {
      const [d, m, y] = s.split('-');
      return `${y}-${m.padStart(2, '0')}`;
    }
    return null;
  }

  // Monthly DTE emissions (facturados) per empresa
  const monthlyByEmpresa = {};
  const monthlyTotals = {};
  // Monthly monto facturado
  const monthlyMonto = {};

  for (const eid of empresaIds) {
    monthlyByEmpresa[eid] = {};
    const facturados = db.prepare(
      "SELECT fecha, monto FROM movimientos WHERE empresa_id = ? AND estado = 'facturado'"
    ).all(eid);

    for (const f of facturados) {
      const ym = extractYM(f.fecha);
      if (!ym) continue;
      monthlyByEmpresa[eid][ym] = (monthlyByEmpresa[eid][ym] || 0) + 1;
      monthlyTotals[ym] = (monthlyTotals[ym] || 0) + 1;
      monthlyMonto[ym] = (monthlyMonto[ym] || 0) + (f.monto || 0);
    }
  }

  // Build monthly series
  const monthlySeries = months.map(m => {
    const ym = `${m.year}-${String(m.month).padStart(2,'0')}`;
    const byEmpresa = {};
    for (const eid of empresaIds) {
      byEmpresa[eid] = monthlyByEmpresa[eid]?.[ym] || 0;
    }
    return {
      label: m.label,
      ym,
      total: monthlyTotals[ym] || 0,
      monto: monthlyMonto[ym] || 0,
      byEmpresa
    };
  });

  // Top 10 clients by facturado count
  const topClients = db.prepare(`
    SELECT rut, razon_social, nombre_origen, empresa_id, COUNT(*) as cnt, SUM(monto) as total_monto
    FROM movimientos
    WHERE estado = 'facturado' AND empresa_id IN (${empresaIds.map(() => '?').join(',')})
    GROUP BY rut_normalizado
    ORDER BY cnt DESC
    LIMIT 10
  `).all(...empresaIds);

  // DTE type breakdown
  const dteBreakdown = db.prepare(`
    SELECT tipo_dte, COUNT(*) as cnt, SUM(monto) as total_monto
    FROM movimientos
    WHERE estado = 'facturado' AND empresa_id IN (${empresaIds.map(() => '?').join(',')})
    GROUP BY tipo_dte
  `).all(...empresaIds);

  // Recent lotes (last 10)
  const recentLotes = db.prepare(`
    SELECT lote_id, empresa_id, cantidad, monto_total, estado, metodo, created_at
    FROM lotes_facturacion
    WHERE empresa_id IN (${empresaIds.map(() => '?').join(',')})
    ORDER BY created_at DESC
    LIMIT 10
  `).all(...empresaIds);

  // Estado breakdown
  const estadoBreakdown = {};
  for (const eid of empresaIds) {
    estadoBreakdown[eid] = db.prepare(`
      SELECT estado, COUNT(*) as cnt FROM movimientos WHERE empresa_id = ? GROUP BY estado
    `).all(eid);
  }

  // Estado breakdown
  // ── KPI Mes actual (DTE emitidos vía API) ────────────────────────────────────
  // nowCL() → es-CL → "DD-MM-YYYY, HH:MM:SS a. m."
  // pos 3-4 (0-idx) = mes MM  |  pos 6-9 (0-idx) = año YYYY
  const nowStr   = nowCL();
  const mesMM    = nowStr.slice(3, 5);   // "04"
  const anioYYYY = nowStr.slice(6, 10);  // "2026"
  const mesActualYM = `${anioYYYY}-${mesMM}`;

  // CRITERIO CORRECTO: solo lotes cuyo estado indica emisión API exitosa
  //   'emitido'  → SimpleFactura o Haulmer (todos los docs del lote OK)
  //   'parcial'  → Haulmer con algunos docs OK (los movimientos OK tienen estado='facturado')
  // Excluye: 'facturado_manual', 'exportado_manual', 'error', 'pendiente'
  //
  // Fecha de referencia: l.updated_at del lote (cuándo se marcó como 'emitido')
  // También en formato es-CL → mismo substr(pos 4,2) y substr(pos 7,4)
  // Criterio de fecha: m.fecha_facturacion (set al momento exacto de emisión API)
  // NO usamos l.updated_at porque puede modificarse después (ej: quitar-movimiento)
  // m.fecha_facturacion para API-emitidos = nowCL() → es-CL "DD-MM-YYYY, ..."
  // Para manuales = m.fecha en YYYY-MM-DD → no coincide con substr(pos4,2)="04"
  // KPI DTE mes actual: suma cantidadDte del response_api de cada lote emitido este mes.
  // cantidadDte es lo que SF confirma haber procesado, no el conteo interno de movimientos.
  // Fallback a COUNT(movimientos) para lotes sin cantidadDte (ej: Haulmer, manuales).
  const lotesDelMes = db.prepare(`
    SELECT l.lote_id, l.empresa_id, l.response_api, l.cantidad, l.metodo,
           COUNT(m.id) as movs_facturados,
           COALESCE(SUM(m.monto), 0) as monto_movs
    FROM lotes_facturacion l
    LEFT JOIN movimientos m ON m.lote_id = l.lote_id AND m.estado = 'facturado'
    WHERE l.empresa_id IN (${empresaIds.map(() => '?').join(',')})
      AND l.estado IN ('emitido', 'parcial')
      AND substr(l.updated_at, 4, 2) = ?
      AND substr(l.updated_at, 7, 4) = ?
    GROUP BY l.lote_id
  `).all(...empresaIds, mesMM, anioYYYY);

  let dteMesActual   = 0;
  let montoMesActual = 0;
  const dteMesActualPorEmpresa = {};
  for (const eid of empresaIds) dteMesActualPorEmpresa[eid] = { cnt: 0, monto: 0 };

  for (const lote of lotesDelMes) {
    let cantidadDte = null;
    if (lote.response_api) {
      try {
        const resp = JSON.parse(lote.response_api);
        const raw = resp?.data?.cantidadDte ?? resp?.cantidadDte ?? null;
        if (raw != null) cantidadDte = parseInt(raw) || 0;
      } catch(e) {}
    }
    // Usar cantidadDte de SF si existe; sino contar movimientos del lote
    const count = cantidadDte != null ? cantidadDte : (lote.movs_facturados || 0);
    dteMesActual += count;
    montoMesActual += lote.monto_movs || 0;
    if (dteMesActualPorEmpresa[lote.empresa_id]) {
      dteMesActualPorEmpresa[lote.empresa_id].cnt   += count;
      dteMesActualPorEmpresa[lote.empresa_id].monto += lote.monto_movs || 0;
    }
  }

  res.json({
    monthlySeries,
    topClients,
    dteBreakdown,
    recentLotes,
    estadoBreakdown,
    empresaIds,
    dteMesActual,
    montoMesActual,
    dteMesActualPorEmpresa,
    mesActualYM,
    mesMM,
    anioYYYY
  });
});

// ── Diagnóstico DTE mes actual (solo admin) ──────────────────────────────────
// GET /api/diagnostico/dte-mes-actual?empresa_id=tg-inversiones
// Devuelve los lotes y movimientos que componen el KPI para depurar discrepancias
app.get('/api/diagnostico/dte-mes-actual', requireAuth, (req, res) => {
  if (req.user.role !== 'admin') return res.status(403).json({ error: 'Solo admin' });
  const empresaId = req.query.empresa_id || null;
  const empresaIds = empresaId ? [empresaId] : ['tg-inversiones','mt-inversiones','ts-capital','vanher-capital'];

  const nowStr   = nowCL();
  const mesMM    = nowStr.slice(3, 5);
  const anioYYYY = nowStr.slice(6, 10);

  // Lotes emitidos del mes con sus cantidades + response_api para ver cantidadDte real de SF
  const lotesRaw = db.prepare(`
    SELECT l.lote_id, l.empresa_id, l.nombre, l.cantidad, l.monto_total,
           l.estado, l.metodo, l.created_at, l.updated_at, l.response_api,
           COUNT(m.id) as movs_facturados,
           COALESCE(SUM(m.monto),0) as monto_movs,
           substr(l.updated_at, 4, 2) as mes_lote,
           substr(l.updated_at, 7, 4) as anio_lote
    FROM lotes_facturacion l
    LEFT JOIN movimientos m ON m.lote_id = l.lote_id
      AND m.estado = 'facturado'
      AND substr(m.fecha_facturacion, 4, 2) = ?
      AND substr(m.fecha_facturacion, 7, 4) = ?
    WHERE l.empresa_id IN (${empresaIds.map(() => '?').join(',')})
      AND l.estado IN ('emitido','parcial')
    GROUP BY l.lote_id
    ORDER BY l.updated_at DESC
    LIMIT 100
  `).all(mesMM, anioYYYY, ...empresaIds);

  // Parsear cantidadDte de la respuesta real de SF
  let totalCantidadDteSF = 0;
  const lotes = lotesRaw.map(l => {
    let cantidadDteSF = null;
    try {
      const resp = JSON.parse(l.response_api || '{}');
      // SF puede devolver cantidadDte en data.data.cantidadDte o data.cantidadDte
      cantidadDteSF = resp?.data?.cantidadDte ?? resp?.cantidadDte ?? null;
      if (cantidadDteSF != null) totalCantidadDteSF += parseInt(cantidadDteSF) || 0;
    } catch(e) { /* ignore */ }
    return { ...l, response_api: undefined, cantidadDteSF,
             response_preview: (l.response_api || '').slice(0, 300) };
  });

  // Totales por estado de lote (para ver si hay lotes 'emitido' fuera del mes también)
  const estadosLotes = db.prepare(`
    SELECT l.estado, COUNT(*) as lotes, COALESCE(SUM(l.cantidad),0) as cantidad_total,
           substr(l.updated_at, 4, 2) as mes_upd, substr(l.updated_at, 7, 4) as anio_upd
    FROM lotes_facturacion l
    WHERE l.empresa_id IN (${empresaIds.map(() => '?').join(',')})
    GROUP BY l.estado, mes_upd, anio_upd
    ORDER BY anio_upd DESC, mes_upd DESC
  `).all(...empresaIds);

  // Sample de fecha_facturacion para ver formatos reales
  const sampleFechas = db.prepare(`
    SELECT m.empresa_id, m.fecha_facturacion, m.updated_at, l.estado as lote_estado
    FROM movimientos m
    JOIN lotes_facturacion l ON m.lote_id = l.lote_id
    WHERE m.empresa_id IN (${empresaIds.map(() => '?').join(',')})
      AND m.estado = 'facturado'
      AND l.estado IN ('emitido','parcial')
    ORDER BY m.id DESC
    LIMIT 20
  `).all(...empresaIds);

  const totalMovsFacturados = lotes.reduce((s, l) => s + (parseInt(l.movs_facturados) || 0), 0);

  res.json({
    mesMM, anioYYYY,
    nowStr_ejemplo: nowStr,
    resumen: {
      total_lotes_emitidos_mes: lotes.length,
      total_movs_facturados_mes: totalMovsFacturados,
      total_cantidadDte_SF: totalCantidadDteSF,
      nota: 'total_cantidadDte_SF = suma de cantidadDte reportada por SF en response_api de cada lote'
    },
    lotes_contados_mes: lotes.filter(l => l.movs_facturados > 0),
    lotes_emitidos_sin_movs_mes: lotes.filter(l => l.movs_facturados === 0),
    estadosLotes,
    sample_fecha_facturacion: sampleFechas
  });
});

// ══════════════════════════════════════════════════════════════════════════════
// MÓDULO: PROCESAMIENTO AUTOMÁTICO DE CARTOLAS CON SIMPLEAPI
// ══════════════════════════════════════════════════════════════════════════════

// Cargar xlsx para parsing server-side
let XLSX_LIB;
try { XLSX_LIB = require('xlsx'); } catch(e) {
  console.warn('[XLSX] Paquete no disponible — instalar con: npm install xlsx');
}

// ── SimpleAPI configuration ───────────────────────────────────────────────────
const SIMPLEAPI_BASE = 'https://api.simpleapi.cl';
// Keys por defecto (hardcoded como fallback); también se pueden sobrescribir vía DB
const SIMPLEAPI_KEYS_DEFAULT = {
  'tg-inversiones': '2131-W810-6394-2111-1765',
  'mt-inversiones': '2128-N940-6394-5813-7213'
};

function getSimpleApiKey(empresaId) {
  try {
    const cfg = getAppData('simpleapi_keys') || {};
    return cfg[empresaId] || SIMPLEAPI_KEYS_DEFAULT[empresaId] || null;
  } catch(e) { return SIMPLEAPI_KEYS_DEFAULT[empresaId] || null; }
}

// ── Dedup canónico Santander: clave común a cartola tradicional y provisoria ──
// Permite detectar el mismo movimiento aunque se haya cargado primero por la
// provisoria y luego venga en la tradicional (o viceversa).
function normalizarGlosaSantander(glosa) {
  return String(glosa || '').toUpperCase().replace(/\s+/g, ' ').trim();
}

// Glosa canónica cross-format: la cartola tradicional ("Transferencias Recibidas")
// trunca la glosa a 25 caracteres EXACTOS, mientras la instantánea ("Movimientos
// CtaCte") trae el texto completo. Truncar a 25 hace la clave idéntica entre
// formatos (validado 1857/1857 con archivos TG jul-2026). Las claves ya guardadas
// en BD no cambian: sus glosas de origen ya venían truncadas a ≤25.
// v2 (nov 2026): tras truncar a 25 se eliminan símbolos, se colapsan espacios y
// se hace trim. Antes el corte a 25 podía dejar un espacio final cuando la glosa
// larga (provisoria trunca a 34, instantánea trae completa) se cortaba justo
// entre palabras ("...TRANSF JULIA " vs "...TRANSF JULIA" de la tradicional) y
// la clave exacta no coincidía. Las claves viejas guardadas sin trim las rescata
// la capa 3 por ventana (compara canon recalculado en JS, no la clave literal).
function glosaCanonSantander(glosa) {
  return normalizarGlosaSantander(glosa).substring(0, 25)
    .replace(/[^A-Z0-9 ]/g, '').replace(/\s+/g, ' ').trim();
}

function dedupKeySantander(fecha, monto, glosa, seq) {
  const m = Math.round(Math.abs(parseFloat(monto) || 0));
  return `${fecha}_${m}_${glosaCanonSantander(glosa)}_${seq}`;
}

// Sumar días a una fecha ISO (YYYY-MM-DD) — para la ventana de match cross-format
function addDiasISO(fechaISO, dias) {
  const d = new Date(`${fechaISO}T12:00:00Z`);
  if (isNaN(d.getTime())) return fechaISO;
  d.setUTCDate(d.getUTCDate() + dias);
  return d.toISOString().substring(0, 10);
}
function diasEntreISO(a, b) {
  const ta = new Date(`${a}T12:00:00Z`).getTime(), tb = new Date(`${b}T12:00:00Z`).getTime();
  if (!Number.isFinite(ta) || !Number.isFinite(tb)) return 9999;
  return Math.round((ta - tb) / 86400000);
}

// Comparación tolerante de glosas canónicas para el match por ventana.
// El banco a veces trunca con DOBLE espacio ("0776747610 Transf.  INVER" en la
// tradicional vs "0776747610 Transf. INVERSIONES MO" en la provisoria): tras
// colapsar espacios una queda más corta que la otra y la igualdad exacta falla.
// Como ambas derivan del MISMO texto cortado a 25, basta comparar el prefijo
// común (≥16 chars = RUT de 10 + " TRANS", ya identifica al pagador).
function glosaCanonCompatible(a, b) {
  if (!a || !b) return false;
  if (a === b) return true;
  const L = Math.min(a.length, b.length);
  return L >= 16 && a.substring(0, L) === b.substring(0, L);
}

// N° de movimiento canónico: solo dígitos, sin ceros a la izquierda ('000029994' → '29994')
function nmovCanonSantander(nmov) {
  const d = String(nmov || '').replace(/\D/g, '').replace(/^0+/, '');
  return d || '';
}

// Detecta si un .xlsx Santander es "provisoria" (Cartola provisoria Cta. Cte.)
// o "definitiva" (Transferencias Recibidas / cartola tradicional).
function detectarTipoSantander(buffer) {
  if (!XLSX_LIB) return 'definitiva';
  try {
    const wb = XLSX_LIB.read(buffer, { type: 'buffer' });
    // Histórica: sheet 'Cartola Historica CtaCte' o A1 'Cartolas históricas...'
    if (wb.SheetNames.some(n => /hist(o|ó)rica/i.test(n))) return 'historica';
    if (wb.SheetNames.some(n => /provisoria/i.test(n))) return 'provisoria';
    // Instantánea: archivo "CartolaMovimiento*.xlsx", sheet 'Movimientos CtaCte',
    // A1 'Consulta de movimientos de Cuentas Corrientes'
    if (wb.SheetNames.some(n => /movimientos\s*ctacte/i.test(n))) return 'instantanea';
    const ws0 = wb.Sheets[wb.SheetNames[0]];
    const a1 = String(ws0?.A1?.v || '').toLowerCase();
    if (a1.includes('hist') && a1.includes('rica')) return 'historica';
    if (a1.includes('cartola provisoria')) return 'provisoria';
    if (a1.includes('consulta de movimientos')) return 'instantanea';
    return 'definitiva';
  } catch(e) { return 'definitiva'; }
}

// Limpiar nombre de glosa Santander: elimina RUT inicial y prefijos "Transf de", "Transf.", etc.
// Soporta dos formatos de RUT al inicio:
//   - Formato 10 dígitos padded: "0789123456" (típico Santander vieja escuela)
//   - Formato XX.XXX.XXX-X con puntos y guión (también aparece en Santander)
function cleanSantanderName(glosa) {
  if (!glosa) return '';
  return glosa
    .replace(/^\d{1,2}\.\d{3}\.\d{3}-[\dkK]\s+/i, '') // RUT con puntos: "78.184.782-8 "
    .replace(/^0*\d{6,11}[kK]?\s+/i, '')                  // RUT padded: "026042825K "
    .replace(/Transferencia\s+de\s+/gi, '')
    .replace(/Transf(?:erencia)?\.?\s+de\s+/gi, '')
    .replace(/Transf(?:erencia)?\.?\s+/gi, '')
    .replace(/^de\s+/i, '')
    .trim()
    .replace(/\s{2,}/g, ' ');
}

// Formatear dígitos de RUT a "XX.XXX.XXX-X"
function formatRutDigits(rutDigits) {
  if (!rutDigits) return '';
  const clean = String(rutDigits).replace(/[^0-9kK]/g, '').toUpperCase();
  if (clean.length < 2) return clean;
  const body = clean.slice(0, -1);
  const dv   = clean.slice(-1);
  const formatted = body.replace(/\B(?=(\d{3})+(?!\d))/g, '.');
  return formatted + '-' + dv;
}

// ── Helper: recalcular !ref del sheet cuando viene corrupto ────────
// Algunos bancos (Banco Chile, etc.) generan .xls(x) con un !ref incorrecto
// que declara un rango menor al real. Si XLSX respeta ese rango, solo lee
// las primeras filas y oculta el resto del archivo.
function ensureFullRange(ws) {
  if (!ws) return;
  const cells = Object.keys(ws).filter(k => !k.startsWith('!'));
  if (cells.length === 0) return;
  let maxR = 0, maxC = 0;
  for (const k of cells) {
    const m = k.match(/^([A-Z]+)(\d+)$/);
    if (!m) continue;
    let col = 0;
    for (const ch of m[1]) col = col * 26 + (ch.charCodeAt(0) - 64);
    col--;
    const row = parseInt(m[2]) - 1;
    if (row > maxR) maxR = row;
    if (col > maxC) maxC = col;
  }
  const newRef = XLSX_LIB.utils.encode_range({ s: { r: 0, c: 0 }, e: { r: maxR, c: maxC } });
  if (ws['!ref'] !== newRef) {
    console.log(`[CARTOLA] !ref corregido: ${ws['!ref']} → ${newRef} (${cells.length} celdas)`);
    ws['!ref'] = newRef;
  }
}

// ── Parser BCI (.xls) ─────────────────────────────────────────────────────────
function parseBCICartola(buffer) {
  if (!XLSX_LIB) throw new Error('Módulo xlsx no disponible en el servidor');
  const wb = XLSX_LIB.read(buffer, { type: 'buffer' });
  const ws = wb.Sheets[wb.SheetNames[0]];
  ensureFullRange(ws);
  const data = XLSX_LIB.utils.sheet_to_json(ws, { header: 1, defval: '' });

  const movimientos = [];
  // Conteo de estados del archivo (Recibidas/Enviadas/etc.) para diagnóstico:
  // si el usuario exporta la vista "Enviadas" de BCI, el archivo es válido pero
  // no trae nada facturable — el mensaje de error debe explicarlo.
  const estadosArchivo = {};
  let headerIdx = -1;
  for (let i = 0; i < Math.min(20, data.length); i++) {
    const rowStr = data[i].map(c => String(c || '')).join('|');
    if (rowStr.includes('Fecha') && rowStr.includes('ID')) { headerIdx = i; break; }
    if (rowStr.includes('ID Transferencia'))               { headerIdx = i; break; }
  }
  const dataStart = headerIdx >= 0 ? headerIdx + 1 : 9;

  for (let i = dataStart; i < data.length; i++) {
    const row = data[i];
    if (!row || row.length < 5) continue;

    // Columna 0: Fecha (string DD/MM/YYYY o serial numérico Excel)
    let fecha = '';
    const fechaRaw = row[0];
    if (typeof fechaRaw === 'number') {
      const d = XLSX_LIB.SSF.parse_date_code(fechaRaw);
      if (d) fecha = `${d.y}-${String(d.m).padStart(2,'0')}-${String(d.d).padStart(2,'0')}`;
    } else {
      const fs = String(fechaRaw || '').trim();
      if (/^\d{2}\/\d{2}\/\d{4}$/.test(fs)) {
        const [dd, mm, yyyy] = fs.split('/');
        fecha = `${yyyy}-${mm.padStart(2,'0')}-${dd.padStart(2,'0')}`;
      } else if (/^\d{4}-\d{2}-\d{2}$/.test(fs)) {
        fecha = fs;
      }
    }
    if (!fecha) continue;

    const idTransf    = String(row[1] || '').trim();
    if (!idTransf || idTransf === 'ID Transferencia') continue;
    const rutRaw      = String(row[2] || '').trim();
    const bancoOrigen = String(row[3] || '').trim();
    const cuentaOrig  = String(row[4] || '').trim();

    const estadoFila = String(row[6] || '').trim();
    if (estadoFila) estadosArchivo[estadoFila] = (estadosArchivo[estadoFila] || 0) + 1;

    let monto = row[5];
    if (typeof monto === 'string') {
      monto = parseFloat(monto.replace(/\./g, '').replace(',', '.').replace(/[$\s]/g, ''));
    }
    if (!monto || monto <= 0) continue;

    const estado = String(row[6] || '').trim();
    if (!estado.toLowerCase().includes('recibida')) continue;

    const nombre = String(row[7] || '').trim();

    movimientos.push({
      id_transferencia: idTransf,
      fecha, monto,
      glosa: nombre,
      rut: rutRaw,                            // con puntos y guión del banco
      nombre_origen: nombre,
      banco_origen: bancoOrigen || 'BCI',
      cuenta_origen: cuentaOrig
    });
  }
  // Propiedad de diagnóstico (no afecta length/map/JSON del array)
  movimientos._estados_archivo = estadosArchivo;
  return movimientos;
}

// ── Parser Santander (.xlsx) ──────────────────────────────────────────────────
function parseSantanderCartola(buffer) {
  if (!XLSX_LIB) throw new Error('Módulo xlsx no disponible en el servidor');
  const wb = XLSX_LIB.read(buffer, { type: 'buffer' });
  const ws = wb.Sheets[wb.SheetNames[0]];
  const data = XLSX_LIB.utils.sheet_to_json(ws, { header: 1, defval: '' });

  const movimientos = [];
  let headerIdx = -1;
  for (let i = 0; i < Math.min(15, data.length); i++) {
    const cell0 = String(data[i]?.[0] || '');
    if (cell0.includes('mero de Movimiento') || cell0.includes('Número')) { headerIdx = i; break; }
  }
  if (headerIdx === -1) headerIdx = 9;

  // Contador por bucket (fecha+monto+glosa) para distinguir movimientos legítimamente
  // duplicados (mismo pagador, mismo monto, mismo día). Permite la dedup canónica.
  const bucketSeq = {};

  for (let i = headerIdx + 1; i < data.length; i++) {
    const row = data[i];
    if (!row || row.length < 3) continue;

    const idRaw = String(row[0] || '').trim();
    if (!idRaw) continue;

    // Fecha DD/MM/YYYY → YYYY-MM-DD
    let fecha = String(row[1] || '').trim();
    if (fecha.includes('/')) {
      const [d, m, y] = fecha.split('/');
      fecha = `${y}-${m.padStart(2,'0')}-${d.padStart(2,'0')}`;
    }

    let monto = row[2];
    if (typeof monto === 'string') {
      monto = parseFloat(monto.replace(/[$.\s]/g, '').replace(',', '.'));
    }
    if (!monto || monto <= 0) continue;

    const glosa = String(row[3] || '').trim();

    // Extraer RUT desde glosa. Santander usa DOS formatos distintos en el mismo período:
    //   A) "78.184.782-8 Transf. NOMBRE" — RUT con puntos y guión
    //   B) "0789123456 Transf de NOMBRE" — RUT padded a 10 dígitos
    let rutDigits = '';
    let nombre    = '';
    const m0 = glosa.match(/^(\d{1,2}\.\d{3}\.\d{3}-[\dkK])\s+Transf[\s.]*(?:de\s+)?(.*)$/i);
    if (m0) {
      rutDigits = m0[1].replace(/[.\-]/g, '').toUpperCase();
      nombre    = m0[2]?.trim() || '';
    } else {
      const m1 = glosa.match(/^0*(\d{7,9}[0-9kK])\s+Transf[\s.]*(?:de\s+)?(.*)$/i);
      if (m1) {
        rutDigits = m1[1];
        nombre    = m1[2]?.trim() || '';
      } else {
        // Fallback m2: extrae cualquier número 7-9 dígitos + char final de la glosa.
        // SEGURIDAD: validar DV módulo 11 ANTES de aceptar. Sin esto, un número de
        // referencia/factura como "12345678 cliente" producía RUT falso 12345678-8 →
        // se facturaba a un RUT inexistente.
        const m2 = glosa.match(/(\d{7,9}[0-9kK])/);
        if (m2 && validarDvRut(m2[1])) rutDigits = m2[1];
        nombre = cleanSantanderName(glosa);
      }
    }

    // ID único: si todos ceros usar "S{i}"
    const useId = idRaw.replace(/0/g,'') === '' ? `S${i}` : idRaw;
    // Santander reutiliza números secuenciales cada mes → prefijamos fecha para unicidad entre períodos
    const idConFecha = fecha ? `${fecha}_${useId}` : useId;

    // Clave canónica para dedup cross-format (provisoria/instantánea ↔ tradicional)
    const bk = `${fecha}|${Math.round(monto)}|${glosaCanonSantander(glosa)}`;
    bucketSeq[bk] = (bucketSeq[bk] || 0) + 1;
    const dedupKey = dedupKeySantander(fecha, monto, glosa, bucketSeq[bk]);

    movimientos.push({
      id_transferencia: idConFecha,
      fecha, monto, glosa,
      rut: rutDigits ? formatRutDigits(rutDigits) : '',
      rut_digits: rutDigits,                  // solo dígitos para consulta API
      nombre_origen: nombre,
      banco_origen: 'No específica',
      cuenta_origen: '999999',
      dedup_key: dedupKey,
      nmov_santander: nmovCanonSantander(idRaw)  // ancla dedup vs cartola instantánea
    });
  }
  return movimientos;
}

// ── Parser Santander Provisoria (.xlsx) ──────────────────────────────────────
// Formato distinto de la cartola tradicional "Transferencias Recibidas":
//   Sheet:  CartolaProvisoria
//   Header (fila ~13): MONTO | DESCRIPCIÓN MOVIMIENTO | (vacío) | FECHA | N° DOCUMENTO | SUCURSAL | (vacío) | CARGO/ABONO
//   Filas finales: bloque "saldos diarios" (solo monto + fecha) — debe filtrarse.
//   Mezcla cargos (C) y abonos (A) — solo abonos son facturables.
// Genera dedup_key canónica para que cuando luego llegue la cartola tradicional
// del mismo período, los movimientos coincidentes se promuevan a 'definitiva'
// preservando estado de facturación, sin duplicar.
function parseSantanderProvisoria(buffer) {
  if (!XLSX_LIB) throw new Error('Módulo xlsx no disponible en el servidor');
  const wb = XLSX_LIB.read(buffer, { type: 'buffer' });
  // Preferir sheet con "provisoria" en el nombre; sino, el primero
  const sheetName = wb.SheetNames.find(n => /provisoria|hist(o|ó)rica/i.test(n)) || wb.SheetNames[0];
  const ws = wb.Sheets[sheetName];
  const data = XLSX_LIB.utils.sheet_to_json(ws, { header: 1, defval: '' });

  // Buscar header: col 0 ~ "MONTO", col 1 ~ "DESCRIPCIÓN..."
  let headerIdx = -1;
  for (let i = 0; i < Math.min(20, data.length); i++) {
    const c0 = String(data[i]?.[0] || '').toUpperCase();
    const c1 = String(data[i]?.[1] || '').toUpperCase();
    if (c0.includes('MONTO') && (c1.includes('DESCRIP') || c1.includes('MOVIMIENTO'))) {
      headerIdx = i; break;
    }
  }
  if (headerIdx === -1) headerIdx = 12;

  const movimientos = [];
  const bucketSeq = {};

  for (let i = headerIdx + 1; i < data.length; i++) {
    const row = data[i];
    if (!row || row.length < 4) continue;

    let monto = row[0];
    if (typeof monto === 'string') {
      monto = parseFloat(monto.replace(/[$.\s]/g, '').replace(',', '.'));
    }
    if (monto === '' || monto === null || monto === undefined) continue;
    monto = parseFloat(monto);
    if (!monto || isNaN(monto)) continue;

    const desc = String(row[1] || '').trim();
    let fecha  = String(row[3] || '').trim();
    const tipo = String(row[7] || '').trim().toUpperCase();

    // Filtrar bloque "saldos diarios" del final (solo monto + fecha, sin descripción)
    if (!desc) continue;

    // Solo abonos (A). Cargos (C) o tipo desconocido se descartan — no son facturables.
    // SEGURIDAD: exigir tipo === 'A' explícito. Variantes Santander pueden traer cargos
    // con monto positivo y `tipo` vacío → si solo filtraramos por C/monto<0, esos cargos
    // se colaban como abonos y eran facturados como transferencias inexistentes.
    if (tipo !== 'A' || monto <= 0) continue;

    // Fecha DD/MM/YYYY → YYYY-MM-DD (también acepta serial Excel por si acaso)
    if (typeof row[3] === 'number') {
      const d = XLSX_LIB.SSF.parse_date_code(row[3]);
      if (d) fecha = `${d.y}-${String(d.m).padStart(2,'0')}-${String(d.d).padStart(2,'0')}`;
    } else if (fecha.includes('/')) {
      const [d, m, y] = fecha.split('/');
      fecha = `${y}-${m.padStart(2,'0')}-${d.padStart(2,'0')}`;
    }
    if (!/^\d{4}-\d{2}-\d{2}$/.test(fecha)) continue;

    monto = Math.abs(monto);

    // Extraer RUT y nombre desde la descripción. Soporta los DOS formatos Santander:
    //   A) "78.184.782-8 Transf. NOMBRE" (con puntos y guión)
    //   B) "0789123456 Transf de NOMBRE" (10 dígitos padded)
    let rutDigits = '', nombre = '';
    const m0 = desc.match(/^(\d{1,2}\.\d{3}\.\d{3}-[\dkK])\s+Transf[\s.]*(?:de\s+)?(.*)$/i);
    if (m0) {
      rutDigits = m0[1].replace(/[.\-]/g, '').toUpperCase();
      nombre    = m0[2]?.trim() || '';
    } else {
      const m1 = desc.match(/^0*(\d{7,9}[0-9kK])\s+Transf[\s.]*(?:de\s+)?(.*)$/i);
      if (m1) {
        rutDigits = m1[1];
        nombre    = m1[2]?.trim() || '';
      } else {
        // Fallback m2 (provisoria): mismo riesgo de RUT inventado que tradicional.
        // Validar DV módulo 11 antes de aceptar el número como RUT.
        const m2 = desc.match(/(\d{7,9}[0-9kK])/);
        if (m2 && validarDvRut(m2[1])) rutDigits = m2[1];
        nombre = cleanSantanderName(desc);
      }
    }

    // Clave canónica + bucketSeq para distinguir duplicados legítimos
    const bk = `${fecha}|${Math.round(monto)}|${glosaCanonSantander(desc)}`;
    bucketSeq[bk] = (bucketSeq[bk] || 0) + 1;
    const dedupKey = dedupKeySantander(fecha, monto, desc, bucketSeq[bk]);

    movimientos.push({
      // Prefijo PROV_ en el id_transferencia para distinguirlo en logs/exportes hasta que se promueva
      id_transferencia: `PROV_${dedupKey}`,
      fecha, monto,
      glosa: desc,
      rut: rutDigits ? formatRutDigits(rutDigits) : '',
      rut_digits: rutDigits,
      nombre_origen: nombre,
      banco_origen: 'No específica',
      cuenta_origen: '999999',
      dedup_key: dedupKey
    });
  }
  return movimientos;
}

// ── Parser Santander Instantánea (.xlsx) ─────────────────────────────────────
// Archivo "CartolaMovimiento{cuenta}{YYYYMMDD}.xlsx" descargado de la consulta de
// movimientos en línea. Sheet 'Movimientos CtaCte', A1 'Consulta de movimientos
// de Cuentas Corrientes'. Header (fila ~11):
//   MONTO | DESCRIPCIÓN MOVIMIENTO | FECHA | SALDO | N° DOCUMENTO | SUCURSAL | CARGO/ABONO | N° MOVIMIENTO
// Diferencias clave vs los otros formatos (validado con archivos TG jul-2026):
//   - DESCRIPCIÓN COMPLETA (los otros 3 formatos truncan a 25 chars) → nombres más puros
//   - FECHA CONTABLE (día hábil siguiente si la transferencia llega fuera de horario
//     o en fin de semana) — difiere de la fecha real de la tradicional en ~48% de
//     los movimientos → el dedup cross-format se ancla en N° MOVIMIENTO + monto
//   - Trae TODOS los movimientos de la cuenta (cargos y abonos) → solo A facturables
//   - Montos con separador de miles coma ("1,300,000")
function parseSantanderInstantanea(buffer) {
  if (!XLSX_LIB) throw new Error('Módulo xlsx no disponible en el servidor');
  const wb = XLSX_LIB.read(buffer, { type: 'buffer' });
  const sheetName = wb.SheetNames.find(n => /movimientos\s*ctacte/i.test(n)) || wb.SheetNames[0];
  const ws = wb.Sheets[sheetName];
  const data = XLSX_LIB.utils.sheet_to_json(ws, { header: 1, defval: '' });

  // Header: col 0 MONTO, col 1 DESCRIPCIÓN. Mapear el resto de columnas por nombre
  // (con fallback a posiciones fijas del formato observado).
  let headerIdx = -1;
  let colFecha = 2, colTipo = 6, colNmov = 7;
  for (let i = 0; i < Math.min(25, data.length); i++) {
    const c0 = String(data[i]?.[0] || '').toUpperCase();
    const c1 = String(data[i]?.[1] || '').toUpperCase();
    if (c0.includes('MONTO') && (c1.includes('DESCRIP') || c1.includes('MOVIMIENTO'))) {
      headerIdx = i;
      const hdr = data[i].map(c => String(c || '').toUpperCase());
      const idxFecha = hdr.findIndex(h => h.includes('FECHA'));
      const idxTipo  = hdr.findIndex(h => h.includes('CARGO'));
      const idxNmov  = hdr.findIndex(h => h.includes('MOVIMIENTO') && h.includes('N'));
      if (idxFecha > 1) colFecha = idxFecha;
      if (idxTipo  > 1) colTipo  = idxTipo;
      // N° MOVIMIENTO: buscar desde el final (col 1 también contiene 'MOVIMIENTO')
      for (let c = hdr.length - 1; c > 1; c--) {
        if (hdr[c].includes('MOVIMIENTO')) { colNmov = c; break; }
      }
      if (idxNmov > 1) colNmov = Math.max(colNmov, idxNmov);
      break;
    }
  }
  if (headerIdx === -1) headerIdx = 11;

  const movimientos = [];
  const bucketSeq = {};

  for (let i = headerIdx + 1; i < data.length; i++) {
    const row = data[i];
    if (!row || row.length < 5) continue;

    const desc = String(row[1] || '').trim();
    if (!desc) continue; // bloque de saldos / filas vacías

    // Solo abonos (A) explícitos — igual criterio de seguridad que la provisoria
    const tipo = String(row[colTipo] || '').trim().toUpperCase();
    if (tipo !== 'A') continue;

    // Monto: número nativo o string con miles por coma ("1,300,000") o punto
    let monto = row[0];
    if (typeof monto === 'string') monto = parseInt(monto.replace(/[^\d-]/g, ''), 10);
    monto = Math.abs(Number(monto) || 0);
    if (!monto) continue;

    // Fecha: DD/MM/YYYY o serial Excel → YYYY-MM-DD
    let fecha = row[colFecha];
    if (typeof fecha === 'number') {
      const d = XLSX_LIB.SSF.parse_date_code(fecha);
      fecha = d ? `${d.y}-${String(d.m).padStart(2,'0')}-${String(d.d).padStart(2,'0')}` : '';
    } else {
      fecha = String(fecha || '').trim();
      if (fecha.includes('/')) {
        const [d, m, y] = fecha.split('/');
        fecha = `${y}-${m.padStart(2,'0')}-${d.padStart(2,'0')}`;
      }
    }
    if (!/^\d{4}-\d{2}-\d{2}$/.test(fecha)) continue;

    // Extraer RUT y nombre — mismos patrones que tradicional/provisoria, pero como
    // la descripción viene COMPLETA el nombre sale entero (no truncado).
    let rutDigits = '', nombre = '';
    const m0 = desc.match(/^(\d{1,2}\.\d{3}\.\d{3}-[\dkK])\s+Transf[\s.]*(?:de\s+)?(.*)$/i);
    if (m0) {
      rutDigits = m0[1].replace(/[.\-]/g, '').toUpperCase();
      nombre    = m0[2]?.trim() || '';
    } else {
      const m1 = desc.match(/^0*(\d{7,9}[0-9kK])\s+Transf[\s.]*(?:de\s+)?(.*)$/i);
      if (m1) {
        rutDigits = m1[1];
        nombre    = m1[2]?.trim() || '';
      } else {
        const m2 = desc.match(/(\d{7,9}[0-9kK])/);
        if (m2 && validarDvRut(m2[1])) rutDigits = m2[1];
        nombre = cleanSantanderName(desc);
      }
    }
    // Colapsar espacios múltiples del nombre (la extracción ya quitó RUT y prefijos Transf)
    nombre = nombre.replace(/\s{2,}/g, ' ').trim();

    const nmovRaw   = String(row[colNmov] || '').trim();
    const nmovCanon = nmovCanonSantander(nmovRaw);

    // Clave canónica (glosa truncada a 25 = igual que la tradicional)
    const bk = `${fecha}|${Math.round(monto)}|${glosaCanonSantander(desc)}`;
    bucketSeq[bk] = (bucketSeq[bk] || 0) + 1;
    const dedupKey = dedupKeySantander(fecha, monto, desc, bucketSeq[bk]);

    // id_transferencia con el mismo formato que la tradicional (fecha_nmovPadded);
    // la fecha puede diferir (contable vs real) — la unicidad cross-format la da nmov
    const idTransf = nmovCanon ? `${fecha}_${nmovRaw}` : `INST_${dedupKey}`;

    movimientos.push({
      id_transferencia: idTransf,
      fecha, monto,
      glosa: desc,
      rut: rutDigits ? formatRutDigits(rutDigits) : '',
      rut_digits: rutDigits,
      nombre_origen: nombre,
      banco_origen: 'No específica',
      cuenta_origen: '999999',
      dedup_key: dedupKey,
      nmov_santander: nmovCanon
    });
  }
  return movimientos;
}

// ── Parser Banco Estado (.xlsx) ───────────────────────────────────────────────
// Formato: sheet "Transferencias" con columnas:
// N° Operación | Fecha - Hora | Cuenta Destino | Alias Destino | Rut Origen | Banco Origen | Nombre Origen | Cuenta Origen | Monto
function parseBancoEstadoCartola(buffer) {
  if (!XLSX_LIB) throw new Error('Módulo xlsx no disponible en el servidor');
  const wb = XLSX_LIB.read(buffer, { type: 'buffer' });

  // Buscar sheet "Transferencias" o usar el primero disponible
  const sheetName = wb.SheetNames.includes('Transferencias') ? 'Transferencias' : wb.SheetNames[wb.SheetNames.length - 1];
  const ws = wb.Sheets[sheetName];
  ensureFullRange(ws);
  const data = XLSX_LIB.utils.sheet_to_json(ws, { header: 1, defval: '' });

  const movimientos = [];
  let headerIdx = -1;

  // Buscar fila de encabezado
  for (let i = 0; i < Math.min(5, data.length); i++) {
    const rowStr = data[i].join('|');
    if (rowStr.includes('Rut Origen') || rowStr.includes('N° Operación') || rowStr.includes('Operaci')) {
      headerIdx = i;
      break;
    }
  }
  if (headerIdx === -1) headerIdx = 0;

  // Mapear índices de columnas desde la fila de cabecera
  const headers = data[headerIdx].map(h => String(h || '').trim());
  const colIdx = (name) => headers.findIndex(h => h.includes(name));

  const idxId     = colIdx('Operaci');   // N° Operación
  const idxFecha  = colIdx('Fecha');     // Fecha - Hora
  const idxRut    = colIdx('Rut Origen');
  const idxBanco  = colIdx('Banco Origen');
  const idxNombre = colIdx('Nombre Origen');
  const idxCuenta = colIdx('Cuenta Origen');
  const idxMonto  = colIdx('Monto');

  for (let i = headerIdx + 1; i < data.length; i++) {
    const row = data[i];
    if (!row || !row.length) continue;

    const idRaw = String(row[idxId] !== undefined ? row[idxId] : '').trim();
    if (!idRaw) continue;

    // Fecha: "DD/MM/YYYY HH:MM" → YYYY-MM-DD
    let fecha = '';
    const fechaRaw = row[idxFecha];
    if (typeof fechaRaw === 'number') {
      const d = XLSX_LIB.SSF.parse_date_code(fechaRaw);
      if (d) fecha = `${d.y}-${String(d.m).padStart(2,'0')}-${String(d.d).padStart(2,'0')}`;
    } else {
      const fs = String(fechaRaw || '').trim();
      const matchFecha = fs.match(/^(\d{2})\/(\d{2})\/(\d{4})/);
      if (matchFecha) fecha = `${matchFecha[3]}-${matchFecha[2]}-${matchFecha[1]}`;
    }
    if (!fecha) continue;

    let monto = row[idxMonto];
    if (typeof monto === 'string') {
      monto = parseFloat(monto.replace(/\./g, '').replace(',', '.').replace(/[$\s]/g, ''));
    }
    monto = parseFloat(monto) || 0;
    if (monto <= 0) continue;

    const rutRaw      = idxRut >= 0 ? String(row[idxRut] || '').trim() : '';
    const bancoOrigen = idxBanco >= 0 ? String(row[idxBanco] || '').trim() : '';
    const nombre      = idxNombre >= 0 ? String(row[idxNombre] || '').trim() : '';
    const cuenta      = idxCuenta >= 0 ? String(row[idxCuenta] || '').trim() : '';

    movimientos.push({
      id_transferencia: idRaw,
      fecha,
      monto,
      glosa: nombre,
      rut: rutRaw,
      nombre_origen: nombre,
      banco_origen: bancoOrigen || 'Banco Estado',
      cuenta_origen: cuenta
    });
  }
  return movimientos;
}

// ── Parser Banco Chile (.xls) ─────────────────────────────────────────────────
// Formato sheet "TEF Empresa":
// Row ~10 (header): ["","Fecha y hora","Nombre o razón social origen","Rut origen","Banco Origen","Cuenta Origen","Tipo de operación","Cuenta Destino","Monto","ID Transacción","Tipo Moneda","Tipo Operador","Comentario"]
// Col 0 siempre vacía (offset de 1). Banco Chile entrega nombre directo del comprador.
function parseBancoChileCartola(buffer) {
  if (!XLSX_LIB) throw new Error('Módulo xlsx no disponible en el servidor');
  const wb = XLSX_LIB.read(buffer, { type: 'buffer' });
  const ws = wb.Sheets[wb.SheetNames[0]];
  ensureFullRange(ws);  // Banco Chile genera !ref corrupto con menos filas que las reales
  const data = XLSX_LIB.utils.sheet_to_json(ws, { header: 1, defval: '' });

  const movimientos = [];
  let headerIdx = -1;
  for (let i = 0; i < Math.min(20, data.length); i++) {
    const rowStr = data[i].map(c => String(c || '')).join('|');
    if (rowStr.includes('Fecha y hora') && rowStr.includes('Nombre o raz')) { headerIdx = i; break; }
    if (rowStr.includes('ID Transacci') && rowStr.includes('Monto'))         { headerIdx = i; break; }
  }
  const dataStart = headerIdx >= 0 ? headerIdx + 1 : 11;

  for (let i = dataStart; i < data.length; i++) {
    const row = data[i];
    if (!row || row.length < 10) continue;

    // Col 1: "Fecha y hora" → "DD-MM-YYYY HH:MM"
    const fechaRaw = String(row[1] || '').trim();
    if (!fechaRaw) continue;
    let fecha = '';
    const mf = fechaRaw.match(/^(\d{2})-(\d{2})-(\d{4})/);
    if (mf) fecha = `${mf[3]}-${mf[2]}-${mf[1]}`;
    if (!fecha) continue;

    // Col 9: "ID Transacción" → "TEF_IPE..."
    const idTransf = String(row[9] || '').trim();
    if (!idTransf) continue;

    // Col 2: "Nombre o razón social origen" — entregado directamente por el banco
    const nombre = String(row[2] || '').trim();

    // Col 3: "Rut origen" → "14.318.511-7" (ya con puntos y guión)
    const rutRaw = String(row[3] || '').trim();

    // Col 4: "Banco Origen"
    const bancoOrigen = String(row[4] || '').trim();

    // Col 5: "Cuenta Origen"
    const cuentaOrig = String(row[5] || '').trim();

    // Col 8: "Monto" → "$350.000"
    let monto = row[8];
    if (typeof monto === 'string') {
      monto = parseFloat(monto.replace(/[$.\s]/g, '').replace(',', '.'));
    }
    monto = parseFloat(monto) || 0;
    if (monto <= 0) continue;

    // Col 12: "Comentario" → glosa
    const glosa = String(row[12] || '').trim();

    movimientos.push({
      id_transferencia: idTransf,
      fecha,
      monto,
      glosa: glosa || nombre,
      rut: rutRaw,
      nombre_origen: nombre,
      banco_origen: bancoOrigen || 'Banco Chile',
      cuenta_origen: cuentaOrig
    });
  }
  return movimientos;
}

// ── Consultar RUT en SimpleAPI ────────────────────────────────────────────────
async function consultarRUTSimpleAPI(rutNorm, apiKey) {
  if (!apiKey || !rutNorm || rutNorm.length < 3) return null;
  // Intentar dos variantes del endpoint (la documentación puede diferir entre versiones)
  const endpoints = [
    `${SIMPLEAPI_BASE}/v1/rut/${encodeURIComponent(rutNorm)}`,
    `https://www.simpleapi.cl/api/Rut/${encodeURIComponent(rutNorm)}`
  ];
  for (const url of endpoints) {
    try {
      const resp = await fetch(url, {
        headers: { 'Authorization': apiKey, 'Content-Type': 'application/json' },
        signal: AbortSignal.timeout(8000)
      });
      if (resp.status === 404) { console.log(`[SIMPLEAPI] RUT ${rutNorm} no encontrado (404)`); return null; }
      if (!resp.ok) {
        console.log(`[SIMPLEAPI] RUT ${rutNorm} → HTTP ${resp.status} en ${url}`);
        continue; // intentar siguiente endpoint
      }
      const data = await resp.json();
      console.log(`[SIMPLEAPI] RUT ${rutNorm} → ${JSON.stringify(data).substring(0,200)}`);
      return data;
    } catch(e) {
      console.warn(`[SIMPLEAPI] Error en ${url}: ${e.message}`);
    }
  }
  return null;
}

// Normalizar respuesta SimpleAPI a campos internos
function normalizarRespuestaSimpleAPI(data) {
  if (!data) return null;
  return {
    razon_social: data.razonSocial || data.nombre || data.name || data.RazonSocial || '',
    giro:         data.giro || data.actividad || data.Giro || data.Actividad || '',
    direccion:    data.direccion || data.address || data.Direccion || '',
    comuna:       data.comuna || data.Comuna || '',
    ciudad:       data.ciudad || data.Ciudad || '',
    email:        data.email || data.correo || data.Email || ''
  };
}

// ── Lookup cross-empresa para enriquecimiento de datos de cliente ────────────
// La base de clientes es semánticamente compartida entre TG/MT/TS/Vanher: si un
// cliente existe en otra empresa con datos más completos, los traemos a la
// empresa actual. Política (decision Hernán abr 2026):
//   Score = email presente (×10000) + nro de campos no-vacíos (×100) + recencia
function findBestClienteAcrossEmpresas(rutNorm) {
  if (!rutNorm) return null;
  const all = db.prepare('SELECT * FROM clientes WHERE rut_normalizado = ?').all(rutNorm);
  if (!all.length) return null;
  if (all.length === 1) return all[0];
  const score = (c) => {
    let s = 0;
    if (c.email && String(c.email).trim()) s += 10000;
    s += [c.razon_social, c.giro, c.direccion, c.comuna, c.ciudad, c.telefono, c.representante_legal]
      .filter(x => x && String(x).trim()).length * 100;
    return s;
  };
  return all.slice().sort((a, b) => {
    const sa = score(a), sb = score(b);
    if (sa !== sb) return sb - sa;
    return (b.updated_at || '').localeCompare(a.updated_at || '');
  })[0];
}

// Devuelve un objeto con campos a actualizar en target tomados de source,
// SOLO para campos vacíos en target (no sobrescribe datos existentes).
function mergeClientesEnriching(target, source) {
  const updates = {};
  const fields = ['email', 'razon_social', 'giro', 'direccion', 'comuna', 'ciudad',
                  'telefono', 'representante_legal', 'rut_representante', 'nombre'];
  for (const f of fields) {
    const tv = target?.[f];
    const sv = source?.[f];
    if ((!tv || !String(tv).trim()) && sv && String(sv).trim()) updates[f] = sv;
  }
  return updates;
}

// Asignar email genérico (empresa.email_facturacion) a movs pendientes tipo 34
// que no tienen email_receptor. Marca email_provisional=1 para que el operador
// sepa que requieren edición posterior con el correo real del cliente.
// Pasan a estado 'listo' y aparecen en Facturar.
app.post('/api/movimientos/asignar-email-generico', requireAuth, async (req, res) => {
  const empresaFiltro = req.query.empresa_id || req.body?.empresa_id;
  // Operador solo puede aplicar a su empresa; admin a la que indique o todas
  const targetEmpresa = req.user.role === 'admin' ? empresaFiltro : req.user.empresa;

  const empresas = getAppData('empresas') || {};
  const empresaIds = targetEmpresa
    ? [targetEmpresa]
    : Object.keys(empresas);

  const now = nowCL();
  const stats = { por_empresa: {}, total: 0 };

  db.transaction(() => {
    for (const empId of empresaIds) {
      const conf = empresas[empId];
      const emailGenerico = (conf?.email_facturacion || '').trim();
      if (!emailGenerico) {
        stats.por_empresa[empId] = { skip: 'sin email_facturacion configurado' };
        continue;
      }

      // Buscar candidatos: movs pendientes tipo 34 sin email
      const candidatos = db.prepare(`
        SELECT id, rut_normalizado FROM movimientos
        WHERE empresa_id = ? AND tipo_dte = 34 AND estado = 'pendiente'
          AND (email_receptor IS NULL OR email_receptor = '')
      `).all(empId);

      if (candidatos.length === 0) {
        stats.por_empresa[empId] = { actualizados: 0, email_usado: emailGenerico };
        continue;
      }

      // UPDATE bulk: asignar email genérico, marcar provisional, pasar a listo
      const upd = db.prepare(`
        UPDATE movimientos
        SET email_receptor = ?, email_provisional = 1, estado = 'listo', updated_at = ?
        WHERE empresa_id = ? AND tipo_dte = 34 AND estado = 'pendiente'
          AND (email_receptor IS NULL OR email_receptor = '')
      `).run(emailGenerico, now, empId);

      // También actualizar el cliente en BD si su email está vacío
      const rutsAfectados = [...new Set(candidatos.map(c => c.rut_normalizado).filter(r => r))];
      let clientesAct = 0;
      for (const rut of rutsAfectados) {
        const r = db.prepare(`
          UPDATE clientes
          SET email = ?, email_provisional = 1, updated_at = ?
          WHERE empresa_id = ? AND rut_normalizado = ?
            AND (email IS NULL OR email = '')
        `).run(emailGenerico, now, empId, rut);
        clientesAct += r.changes;
      }

      stats.por_empresa[empId] = {
        actualizados: upd.changes,
        clientes_actualizados: clientesAct,
        email_usado: emailGenerico
      };
      stats.total += upd.changes;
    }
  })();

  console.log(`[ASIGNAR EMAIL GENERICO] ${stats.total} movs actualizados por ${req.user.username} | ${JSON.stringify(stats.por_empresa)}`);
  res.json({ ok: true, stats });
});

// Preview de candidatos (cuántos movs tipo 34 sin email hay por empresa)
app.get('/api/movimientos/preview-email-generico', requireAuth, (req, res) => {
  const empresas = getAppData('empresas') || {};
  const empresaFiltro = req.user.role === 'admin' ? req.query.empresa_id : req.user.empresa;
  const empresaIds = empresaFiltro ? [empresaFiltro] : Object.keys(empresas);

  const preview = {};
  for (const empId of empresaIds) {
    const conf = empresas[empId];
    const candidatos = db.prepare(`
      SELECT COUNT(*) as cnt FROM movimientos
      WHERE empresa_id = ? AND tipo_dte = 34 AND estado = 'pendiente'
        AND (email_receptor IS NULL OR email_receptor = '')
    `).get(empId);
    preview[empId] = {
      candidatos: candidatos?.cnt || 0,
      email_facturacion: conf?.email_facturacion || null,
      puede_aplicar: !!conf?.email_facturacion
    };
  }
  res.json({ ok: true, preview });
});

// Endpoint admin: detectar y reparar movs huérfanos (estado en_lote/error con
// lote_id apuntando a un lote inexistente en lotes_facturacion). Resetea a
// 'listo' con lote_id NULL para que vuelvan a estar facturables.
app.post('/api/movimientos/reparar-huerfanos', requireAuth, requireAdmin, (req, res) => {
  const now = nowCL();
  // Listar antes de reparar para auditoria
  const previewSql = `
    SELECT id, empresa_id, banco_cartola, lote_id, estado, fecha, monto, rut, razon_social
    FROM movimientos
    WHERE lote_id IS NOT NULL AND lote_id != ''
      AND estado IN ('en_lote', 'error')
      AND lote_id NOT IN (SELECT lote_id FROM lotes_facturacion WHERE lote_id IS NOT NULL)
    ORDER BY empresa_id, fecha DESC
  `;
  const huerfanos = db.prepare(previewSql).all();

  if (huerfanos.length === 0) {
    return res.json({ ok: true, reparados: 0, mensaje: 'No hay movimientos huérfanos.' });
  }

  // Agrupar por empresa para reporte
  const porEmpresa = {};
  for (const h of huerfanos) {
    porEmpresa[h.empresa_id] = (porEmpresa[h.empresa_id] || 0) + 1;
  }

  // Reparar
  const r = db.prepare(`
    UPDATE movimientos
    SET estado = 'listo', lote_id = NULL, updated_at = ?
    WHERE lote_id IS NOT NULL AND lote_id != ''
      AND estado IN ('en_lote', 'error')
      AND lote_id NOT IN (SELECT lote_id FROM lotes_facturacion WHERE lote_id IS NOT NULL)
  `).run(now);

  // Recalcular tipo_dte de los reparados (respeta tipo_dte_forzado por cliente)
  try {
    const empresasRep = getAppData('empresas') || {};
    const updTipoRep = db.prepare("UPDATE movimientos SET tipo_dte = ?, updated_at = ? WHERE id = ? AND estado = 'listo'");
    const getRutRep  = db.prepare('SELECT rut_normalizado FROM movimientos WHERE id = ?');
    for (const h of huerfanos) {
      const mRep = getRutRep.get(h.id);
      if (mRep?.rut_normalizado) {
        updTipoRep.run(resolverTipoDte(h.empresa_id, empresasRep[h.empresa_id], mRep.rut_normalizado), now, h.id);
      }
    }
  } catch(eTipo) { console.warn('[REPARAR HUÉRFANOS] Error recalculando tipo_dte:', eTipo.message); }

  console.log(`[REPARAR HUÉRFANOS] ${r.changes} movs reseteados a 'listo' por ${req.user.username}. Por empresa: ${JSON.stringify(porEmpresa)}`);
  res.json({
    ok: true,
    reparados: r.changes,
    por_empresa: porEmpresa,
    detalle_muestra: huerfanos.slice(0, 20).map(h => ({
      id: h.id, empresa: h.empresa_id, lote_id: h.lote_id, estado_previo: h.estado,
      fecha: h.fecha, monto: h.monto, rut: h.rut, razon_social: h.razon_social
    }))
  });
});

// ── Endpoint principal: procesar cartola server-side con SimpleAPI ─────────────
app.post('/api/movimientos/cargar-y-procesar', requireAuth, upload.single('cartola'), async (req, res) => {
  try {
    const isPreview = req.query.preview === '1' || req.body?.preview === '1' || req.body?.preview === true;
    if (!req.file) return res.status(400).json({ error: 'No se subió archivo' });
    if (!XLSX_LIB) return res.status(500).json({ error: 'Módulo xlsx no instalado — ejecutar: npm install xlsx' });

    const empresaId = req.user.role === 'admin' ? (req.body.empresa_id || '') : req.user.empresa;
    if (!empresaId) return res.status(400).json({ error: 'Empresa no especificada' });
    if (checkEmpresaAdminOnly(req, res, empresaId)) return;

    // Auto-detectar banco si no viene explícito
    let bancoCartola = (req.body.banco || '').toUpperCase().trim();
    if (!bancoCartola) {
      const fname = req.file.originalname.toLowerCase();
      if (fname.includes('santander'))                            bancoCartola = 'SANTANDER';
      else if (fname.includes('banco_estado') || fname.includes('bancoestado') || fname.includes('banco estado'))
                                                                  bancoCartola = 'BANCO ESTADO';
      else if (fname.includes('banco_chile') || fname.includes('bancochile') || fname.includes('banco chile') || fname.includes('bchile') || fname.includes('chile')
            || fname.includes('consultas-recibidas') || fname.includes('consultas_recibidas') || fname.includes('tef_empresa') || fname.includes('tefempresa'))
                                                                  bancoCartola = 'BANCO CHILE';
      else if (fname.includes('bci'))                             bancoCartola = 'BCI';
      else bancoCartola = fname.endsWith('.xlsx') ? 'SANTANDER' : 'BCI';
    }
    // Normalizar variantes
    if (['BANCOESTADO','BANCO_ESTADO','ESTADO'].includes(bancoCartola)) bancoCartola = 'BANCO ESTADO';
    if (['CHILE','BCHILE','BANCO_CHILE','BANCOCHILE'].includes(bancoCartola)) bancoCartola = 'BANCO CHILE';

    // Para Santander: detectar si es cartola tradicional o provisoria
    // Provisoria: header en fila 13 con MONTO+DESCRIPCIÓN, mezcla cargos/abonos, tiene "saldos diarios" al final
    // Tradicional: header en fila 10 con "Número de Movimiento", solo abonos
    let tipoCartolaSantander = 'definitiva';
    if (bancoCartola === 'SANTANDER') {
      tipoCartolaSantander = detectarTipoSantander(req.file.buffer);
      console.log(`[CARTOLA] Santander tipo detectado: ${tipoCartolaSantander}`);
    }

    // Parsear cartola
    let movimientosRaw = [];
    try {
      if (bancoCartola === 'SANTANDER') {
        // provisoria e histórica comparten estructura → mismo parser.
        // instantánea (Movimientos CtaCte) tiene parser propio con N° movimiento.
        movimientosRaw = tipoCartolaSantander === 'instantanea'
          ? parseSantanderInstantanea(req.file.buffer)
          : (tipoCartolaSantander === 'provisoria' || tipoCartolaSantander === 'historica')
            ? parseSantanderProvisoria(req.file.buffer)
            : parseSantanderCartola(req.file.buffer);
      }
      else if (bancoCartola === 'BANCO ESTADO') movimientosRaw = parseBancoEstadoCartola(req.file.buffer);
      else if (bancoCartola === 'BANCO CHILE')  movimientosRaw = parseBancoChileCartola(req.file.buffer);
      else                                      movimientosRaw = parseBCICartola(req.file.buffer);
    } catch(parseErr) {
      return res.status(422).json({ error: 'Error al parsear archivo: ' + parseErr.message });
    }

    if (movimientosRaw.length === 0) {
      // Diagnóstico BCI: archivo válido pero solo con transferencias ENVIADAS
      // (retiros) → explicar que falta exportar la vista "Recibidas".
      let detalle = 'Verifica que el archivo corresponda al banco seleccionado y tenga el formato correcto.';
      const est = movimientosRaw._estados_archivo;
      if (est && Object.keys(est).length) {
        const resumen = Object.entries(est).map(([k, v]) => `${v} ${k}`).join(', ');
        const hayRecibidas = Object.keys(est).some(k => /recibid/i.test(k));
        detalle = hayRecibidas
          ? `El archivo trae ${resumen}, pero ninguna fila pasó los filtros (fecha/monto). Revisa el archivo.`
          : `El archivo contiene ${resumen} y NINGUNA transferencia RECIBIDA — parece ser la exportación de "Enviadas" (retiros/egresos, no facturables). En BCI descarga la vista "Recibidas" de Transferencias y súbela de nuevo.`;
      }
      return res.status(422).json({
        error: `No se encontraron movimientos válidos en la cartola ${bancoCartola}. ` + detalle
      });
    }

    // SANTANDER: procesar en orden CRONOLÓGICO ascendente (la tradicional viene
    // descendente). El match por ventana (capa 3) empareja FIFO contra los movs
    // guardados; con ambas secuencias ordenadas el emparejamiento es estable y
    // no deja huérfanos. Sort estable → el orden relativo dentro del mismo día
    // se conserva (consistente con la seq de la dedup_key asignada en el parser).
    if (bancoCartola === 'SANTANDER') {
      movimientosRaw = movimientosRaw.map((m, i) => [m, i])
        .sort((a, b) => String(a[0].fecha).localeCompare(String(b[0].fecha)) || (a[1] - b[1]))
        .map(x => x[0]);
    }

    const apiKey    = getSimpleApiKey(empresaId);
    const empresas  = getAppData('empresas') || {};
    const empConf   = empresas[empresaId];
    const config    = getAppData('config') || {};
    const now       = nowCL();

    // Cargar clientes existentes en memoria (para matching rápido)
    const allClientes = db.prepare('SELECT * FROM clientes WHERE empresa_id = ?').all(empresaId);
    const clienteMap  = new Map();
    for (const c of allClientes) {
      if (c.rut_normalizado) clienteMap.set(c.rut_normalizado, c);
    }

    // ── Consultar SimpleAPI para RUTs de Santander desconocidos ──────────────
    const simpleApiResults = {};  // rutNorm → datos normalizados
    let simpleApiConsultados = 0;

    if (bancoCartola === 'SANTANDER' && apiKey) {
      // Recopilar RUTs únicos que no están en nuestra base
      const rutsNuevos = new Set();
      for (const mov of movimientosRaw) {
        const rutNorm = normalizeRut(mov.rut || mov.rut_digits || '');
        if (rutNorm && !clienteMap.has(rutNorm)) rutsNuevos.add(rutNorm);
      }

      // Consultar en lotes de 3 (respetar rate limit ≤3 req/seg de SimpleAPI)
      const rutArr = [...rutsNuevos];
      for (let i = 0; i < rutArr.length; i += 3) {
        const batch = rutArr.slice(i, i + 3);
        const batchResults = await Promise.allSettled(
          batch.map(rut => consultarRUTSimpleAPI(rut, apiKey).then(d => ({ rut, data: d })))
        );
        for (const br of batchResults) {
          if (br.status === 'fulfilled' && br.value.data) {
            const normalized = normalizarRespuestaSimpleAPI(br.value.data);
            if (normalized?.razon_social) {
              simpleApiResults[br.value.rut] = normalized;
              simpleApiConsultados++;
            }
          }
        }
        if (i + 3 < rutArr.length) await new Promise(r => setTimeout(r, 400));
      }
      console.log(`[SIMPLEAPI] ${simpleApiConsultados} RUTs encontrados de ${rutArr.size || rutArr.length} consultados`);
    }

    // ── Procesar e insertar movimientos ───────────────────────────────────────
    const checkDup    = db.prepare('SELECT id, estado, created_at, lote_carga_id FROM movimientos WHERE id_compuesto = ? AND empresa_id = ?');
    // Para Santander: buscar coincidencia por dedup_key cross-format (provisoria ↔ tradicional)
    const checkDedup  = db.prepare(`SELECT id, estado, tipo_cartola, lote_id, lote_carga_id, created_at, fecha_facturacion, folio_dte, nmov_santander
                                    FROM movimientos
                                    WHERE empresa_id = ? AND banco_cartola = ? AND dedup_key = ?`);
    // Promoción in-place provisoria → definitiva (preserva estado de facturación)
    // Promote: cuando una cartola oficial (definitiva o histórica) llega para un mov
    // ya capturado como provisoria, actualiza in-place conservando estado/lote/folio.
    // tipo_cartola resultante refleja la fuente que finalizó el mov (auditoría).
    // SEGURIDAD AUDIT TRAIL: NO sobrescribir id_compuesto al promover. Si el mov
    // venía con id_compuesto PROV_xxx (provisoria) y luego llega la tradicional con
    // id_compuesto distinto, conservar el original preserva trazabilidad y permite
    // a queries externas localizar el registro por su id_compuesto inicial. La
    // unicidad cross-format se mantiene vía dedup_key.
    // Match por N° de movimiento del banco (ancla instantánea ↔ tradicional).
    // La instantánea usa fecha CONTABLE y la tradicional fecha REAL (difieren en
    // ~48% de los movs) → la dedup_key por fecha no basta; nmov + monto sí.
    // Ventana ±6 días por si Santander reutiliza la numeración entre períodos.
    const checkNmov = db.prepare(`SELECT id, estado, tipo_cartola, fecha, monto, razon_social, nombre_origen,
                                         lote_id, lote_carga_id, created_at, fecha_facturacion, folio_dte
                                  FROM movimientos
                                  WHERE empresa_id = ? AND banco_cartola = ? AND nmov_santander = ? AND nmov_santander != ''`);
    // Capa 3 (nov 2026): match por VENTANA de fechas + monto + glosa canónica.
    // La cartola PROVISORIA (como la instantánea) usa fecha CONTABLE: los abonos de
    // fin de semana / fuera de horario se registran el día hábil siguiente (delta
    // 0-3 días vs la fecha REAL de la tradicional; medido 56% con archivos TG
    // nov-2026). La provisoria NO trae N° de movimiento (solo N° documento, que la
    // tradicional no tiene) → ni la capa 1 (nmov) ni la capa 2 (dedup_key con fecha
    // exacta) pueden cruzarla. Esta capa busca candidatos por monto exacto + glosa
    // canónica igual dentro de la ventana de fechas y consume cada candidato una
    // sola vez por carga (pagadores que repiten el mismo monto en días contiguos
    // se emparejan 1:1, no en cascada).
    // IMPORTANTE: se excluyen los movs insertados por ESTA MISMA carga
    // (lote_carga_id actual): dos movimientos del mismo archivo nunca son
    // duplicados entre sí — sin esta exclusión, un pagador que repite el mismo
    // monto en días contiguos dentro del archivo se "tragaba" como duplicado
    // del mov insertado segundos antes (validado: GLOBAL $200.000 el 16 y 17/11).
    const checkVentana = db.prepare(`SELECT id, estado, tipo_cartola, fecha, monto, glosa, nmov_santander,
                                            lote_id, lote_carga_id, created_at, fecha_facturacion, folio_dte
                                     FROM movimientos
                                     WHERE empresa_id = ? AND banco_cartola = ?
                                       AND fecha BETWEEN ? AND ?
                                       AND monto BETWEEN ? AND ?
                                       AND COALESCE(lote_carga_id, '') != ?`);
    const promote     = db.prepare(`UPDATE movimientos
                                    SET tipo_cartola = ?,
                                        id_transferencia = ?,
                                        glosa = ?,
                                        rut = COALESCE(NULLIF(?, ''), rut),
                                        rut_normalizado = COALESCE(NULLIF(?, ''), rut_normalizado),
                                        nombre_origen = CASE WHEN LENGTH(COALESCE(?, '')) > LENGTH(COALESCE(nombre_origen, ''))
                                                             THEN ? ELSE nombre_origen END,
                                        fecha = COALESCE(NULLIF(?, ''), fecha),
                                        dedup_key = COALESCE(NULLIF(?, ''), dedup_key),
                                        nmov_santander = COALESCE(NULLIF(?, ''), nmov_santander),
                                        updated_at = ?
                                    WHERE id = ?`);
    // Enriquecimiento de nombre desde la instantánea (descripción completa): solo si
    // el nombre guardado es un PREFIJO del nuevo (o sea, era el truncado de 25c) y
    // el movimiento aún no está facturado.
    const enrichNombre = db.prepare(`UPDATE movimientos
                                     SET nombre_origen = ?,
                                         razon_social = CASE
                                           WHEN razon_social IS NOT NULL AND razon_social != ''
                                                AND ? LIKE razon_social || '%' AND LENGTH(?) > LENGTH(razon_social)
                                           THEN ? ELSE razon_social END,
                                         updated_at = ?
                                     WHERE id = ? AND estado != 'facturado'`);
    const insertMov   = db.prepare(`
      INSERT INTO movimientos
        (empresa_id, id_transferencia, fecha, monto, glosa, rut, rut_normalizado,
         nombre_origen, banco_origen, banco_cartola, cuenta_origen, id_compuesto,
         estado, tipo_dte, razon_social, giro, direccion, comuna, ciudad, email_receptor,
         nombre_item, descripcion_item, precio, monto_exento, monto_total,
         fecha_carga, created_at, updated_at, lote_carga_id, tipo_cartola, dedup_key, nmov_santander, cargado_por)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    `);
    const cargadoPor  = req.user.username || 'sistema';
    const insertCliente = db.prepare(`
      INSERT OR IGNORE INTO clientes
        (empresa_id, tipo, rut, rut_normalizado, razon_social, giro, direccion,
         comuna, ciudad, nombre, email, telefono, representante_legal, rut_representante,
         created_at, updated_at)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    `);

    const lotePrefix  = tipoCartolaSantander === 'provisoria' ? 'prov-'
                      : tipoCartolaSantander === 'historica'  ? 'hist-'
                      : tipoCartolaSantander === 'instantanea' ? 'inst-' : '';
    const loteCargaId = `${empresaId}-${bancoCartola}-${lotePrefix}${Date.now()}`.toLowerCase().replace(/\s/g, '-');
    let nuevos = 0, duplicados = 0, errores = 0, clientesNuevos = 0, promovidos = 0;
    const resultDetails = [];
    let primerDupFecha = null, primerDupLote = null;
    // IDs de movimientos ya emparejados en ESTA carga (cualquier capa): un mov
    // guardado solo puede absorber UN mov del archivo entrante.
    const matchConsumidos = new Set();

    const txFn = db.transaction(() => {
      for (const mov of movimientosRaw) {
        try {
          const idTransf    = String(mov.id_transferencia || '').trim();
          const idCompuesto = `${empresaId}_${idTransf}_${bancoCartola}`;
          let dedupKey      = mov.dedup_key || null;

          // ── Verificar duplicado exacto por id_compuesto ──────────────────
          // Para SANTANDER este chequeo corre DESPUÉS del bloque cross-format:
          // un mov instantánea con la misma fecha que la tradicional genera el
          // MISMO id_compuesto (fecha_nmov) y este early-exit impedía promoverlo
          // (validado: 957/1857 quedaban sin promover con los archivos TG).
          if (bancoCartola !== 'SANTANDER') {
            const existing = checkDup.get(idCompuesto, empresaId);
            if (existing) {
              duplicados++;
              if (!primerDupFecha) { primerDupFecha = existing.created_at; primerDupLote = existing.lote_carga_id; }
              resultDetails.push({ id_compuesto: idCompuesto, status: 'duplicado', estado_previo: existing.estado, primera_carga: existing.created_at });
              continue;
            }
          }

          // ── Cross-format dedup Santander (provisoria/instantánea ↔ tradicional) ──
          // Capa 1: dedup_key canónica (fecha + monto + glosa25 + seq) — cubre formatos
          //         que comparten fecha (provisoria↔tradicional, recargas del mismo tipo).
          // Capa 2: N° movimiento + monto + ventana ±6 días — cubre instantánea↔tradicional,
          //         donde la fecha difiere (contable vs real) en ~48% de los movimientos.
          // Cartola oficial (definitiva/histórica) promueve preliminares (provisoria/instantánea)
          // preservando facturación; en cualquier otro cruce, el movimiento se omite.
          if (bancoCartola === 'SANTANDER') {
            const esOficialActual = (tipoCartolaSantander === 'definitiva' || tipoCartolaSantander === 'historica');
            const esPreliminar = t => (t === 'provisoria' || t === 'instantanea');

            // ORDEN IMPORTA: el N° de movimiento se prueba PRIMERO porque es ancla
            // exacta 1:1. Si se probara primero la dedup_key, un pagador que repite
            // el mismo monto en días contiguos + el desfase contable/real cruzaría
            // las parejas equivocadas (validado: dedup_key-first producía 957 falsos
            // duplicados y 4 falsos nuevos con los archivos TG; nmov-first: 0 y 0).
            let matchPrev = null, matchVia = null;
            if (mov.nmov_santander) {
              const mMonto = Math.round(mov.monto || 0);
              const fechaMs = new Date(`${mov.fecha}T12:00:00Z`).getTime();
              const candidatos = checkNmov.all(empresaId, bancoCartola, mov.nmov_santander);
              matchPrev = candidatos.find(c => {
                if (matchConsumidos.has(c.id)) return false;
                if (Math.round(c.monto || 0) !== mMonto) return false;
                const cMs = new Date(`${c.fecha}T12:00:00Z`).getTime();
                return Number.isFinite(cMs) && Math.abs(cMs - fechaMs) <= 6 * 86400000;
              }) || null;
              if (matchPrev) matchVia = 'nmov';
            }
            // Capa 2 (clave exacta) SOLO para movimientos entrantes CON N° de
            // movimiento (tradicional/instantánea). Para la provisoria/histórica
            // (sin nmov) el match exacto por fecha se saltaba la cola FIFO de la
            // capa 3 y rompía la cadena de asignación cuando la fecha contable
            // difiere de la real (validado: dejaba huérfano 1 de 8 YANEIBIS
            // $300.000 nov-2026); la ventana de la capa 3 incluye delta 0, así
            // que no se pierde ningún match.
            if (!matchPrev && dedupKey && mov.nmov_santander) {
              let cand = checkDedup.get(empresaId, bancoCartola, dedupKey) || null;
              if (cand && matchConsumidos.has(cand.id)) cand = null;
              // FIX FALSO DUPLICADO (nov 2026): la seq de la dedup_key solo desambigua
              // montos repetidos DENTRO de un mismo archivo. Si un cliente transfiere
              // 2+ veces el MISMO monto el mismo día y la segunda llega en una cartola
              // posterior (carga incremental), su clave calcula seq=1 otra vez y choca
              // con la ya guardada → antes se descartaba como duplicado y el movimiento
              // quedaba sin facturar (caso real: 2x $7M mismo día → factura con 1 sola
              // línea de $7M). Si AMBOS lados tienen N° de movimiento y difieren, son
              // transferencias DISTINTAS: se corre la seq hasta una clave libre y el
              // movimiento se inserta normal.
              if (cand && mov.nmov_santander && cand.nmov_santander &&
                  String(cand.nmov_santander) !== String(mov.nmov_santander)) {
                const base = String(dedupKey).replace(/_\d+$/, '');
                let seqN = parseInt(String(dedupKey).match(/_(\d+)$/)?.[1] || '1');
                let intentos = 0;
                while (cand && cand.nmov_santander && String(cand.nmov_santander) !== String(mov.nmov_santander) && intentos < 50) {
                  seqN++; intentos++;
                  dedupKey = `${base}_${seqN}`;
                  cand = checkDedup.get(empresaId, bancoCartola, dedupKey) || null;
                }
                if (cand && String(cand.nmov_santander || '') === String(mov.nmov_santander)) {
                  // misma transferencia real, guardada con clave corrida → match normal
                  matchPrev = cand; matchVia = 'dedup_key';
                } else if (!cand) {
                  console.log(`[DEDUP] Falso duplicado evitado: ${empresaId} ${mov.fecha} $${mov.monto} nmov=${mov.nmov_santander} difiere del guardado — se inserta como movimiento distinto (clave ${dedupKey})`);
                  matchPrev = null; // insertar con la clave libre
                } else {
                  // candidato sin nmov (p.ej. provisoria) → conservador: tratarlo como match
                  matchPrev = cand; matchVia = 'dedup_key';
                }
              } else if (cand) {
                matchPrev = cand; matchVia = 'dedup_key';
              }
            }

            // ── Capa 3: ventana de fechas (fecha contable ↔ fecha real) ─────────
            // Solo si las capas exactas no encontraron nada. Dirección de la ventana:
            //  - entrante PRELIMINAR (provisoria/instantánea, fecha contable): el mov
            //    guardado con fecha real es IGUAL o ANTERIOR (contable >= real) → [f-4, f]
            //  - entrante OFICIAL (tradicional/histórica, fecha real): el guardado
            //    preliminar con fecha contable es IGUAL o POSTERIOR → [f, f+4]
            // Guardas: monto exacto, glosa canónica idéntica, si AMBOS lados tienen
            // N° de movimiento y difieren son transferencias distintas (no match), y
            // cada candidato se consume una sola vez por carga.
            if (!matchPrev && mov.fecha && /^\d{4}-\d{2}-\d{2}$/.test(mov.fecha)) {
              const esPrelimActual = (tipoCartolaSantander === 'provisoria' || tipoCartolaSantander === 'instantanea');
              const fDesde = esPrelimActual ? addDiasISO(mov.fecha, -4) : mov.fecha;
              const fHasta = esPrelimActual ? mov.fecha : addDiasISO(mov.fecha, 4);
              const mMontoV = Math.round(mov.monto || 0);
              const glosaCanonIn = glosaCanonSantander(mov.glosa);
              if (glosaCanonIn) {
                // Candidato MÁS ANTIGUO primero (no menor delta): al procesar el
                // archivo en orden cronológico, el emparejamiento conserva el orden
                // FIFO de ambas fuentes y no deja huérfanos cuando un pagador repite
                // el mismo monto varios días seguidos (greedy por menor delta sí los
                // dejaba: validado con YANEIBIS 5x$300.000 nov-2026).
                const candV = checkVentana.all(empresaId, bancoCartola, fDesde, fHasta, mMontoV - 1, mMontoV + 1, loteCargaId)
                  .filter(c => Math.round(c.monto || 0) === mMontoV)
                  .filter(c => glosaCanonCompatible(glosaCanonSantander(c.glosa), glosaCanonIn))
                  .filter(c => !(c.nmov_santander && mov.nmov_santander && String(c.nmov_santander) !== String(mov.nmov_santander)))
                  .filter(c => !matchConsumidos.has(c.id))
                  .sort((a, b) => String(a.fecha).localeCompare(String(b.fecha)) || (a.id - b.id));
                if (candV.length) {
                  matchPrev = candV[0];
                  matchVia = 'ventana';
                }
              }
            }

            if (matchPrev) {
              matchConsumidos.add(matchPrev.id);
              if (esOficialActual && esPreliminar(matchPrev.tipo_cartola)) {
                // Promoción preliminar → oficial (conserva estado/lote/folio/id_compuesto).
                // tipo_cartola refleja la fuente ('definitiva' o 'historica').
                // Si el mov está facturado, NO se le cambia la fecha (trazabilidad de la
                // boleta ya emitida); si no, se corrige a la fecha real de la oficial.
                // El nombre solo se sobrescribe si el nuevo es MÁS LARGO (la tradicional
                // trunca a 25c; la instantánea trae el nombre completo — no degradarlo).
                const rutNormProm = normalizeRut(mov.rut || mov.rut_digits || '');
                const fechaProm   = matchPrev.estado === 'facturado' ? '' : (mov.fecha || '');
                promote.run(
                  tipoCartolaSantander,
                  idTransf, mov.glosa || '',
                  mov.rut || '', rutNormProm,
                  mov.nombre_origen || '', mov.nombre_origen || '',
                  fechaProm, dedupKey || '', mov.nmov_santander || '',
                  now, matchPrev.id
                );
                promovidos++;
                resultDetails.push({
                  id_compuesto: idCompuesto, status: 'promovido', via: matchVia,
                  estado_conservado: matchPrev.estado,
                  folio_dte_conservado: matchPrev.folio_dte || null,
                  fecha_facturacion_conservada: matchPrev.fecha_facturacion || null,
                  lote_id_conservado: matchPrev.lote_id || null
                });
                continue;
              } else {
                // Duplicado (mismo tipo, o preliminar sobre oficial). Si la actual es
                // instantánea, aprovechar su descripción completa para enriquecer el
                // nombre truncado del movimiento existente (solo prefijo→completo, no facturado).
                if ((tipoCartolaSantander === 'instantanea' || tipoCartolaSantander === 'provisoria') && mov.nombre_origen &&
                    mov.nombre_origen.length > String(matchPrev.nombre_origen || '').length) {
                  try {
                    enrichNombre.run(mov.nombre_origen, mov.nombre_origen, mov.nombre_origen, mov.nombre_origen, now, matchPrev.id);
                  } catch(enrErr) { /* enriquecimiento es best-effort */ }
                }
                duplicados++;
                if (!primerDupFecha) { primerDupFecha = matchPrev.created_at; primerDupLote = matchPrev.lote_carga_id; }
                resultDetails.push({ id_compuesto: idCompuesto, status: 'duplicado_dedup', via: matchVia, estado_previo: matchPrev.estado, tipo_previo: matchPrev.tipo_cartola, primera_carga: matchPrev.created_at });
                continue;
              }
            }

            // Red de seguridad: id_compuesto exacto ya existente sin match cross-format
            // (p.ej. mov antiguo sin nmov ni dedup_key de cargas previas a estas columnas)
            const existingSant = checkDup.get(idCompuesto, empresaId);
            if (existingSant) {
              duplicados++;
              if (!primerDupFecha) { primerDupFecha = existingSant.created_at; primerDupLote = existingSant.lote_carga_id; }
              resultDetails.push({ id_compuesto: idCompuesto, status: 'duplicado', estado_previo: existingSant.estado, primera_carga: existingSant.created_at });
              continue;
            }
          }

          // ── Determinar tipo de cliente y RUT ────────────────────────────
          const rutNorm = normalizeRut(mov.rut || mov.rut_digits || '');
          let estado = 'pendiente', tipoDte = null;
          let razonSocial = '', giro = '', direccion = '', comuna = '', ciudad = '', emailReceptor = '';
          let clienteEsNuevo = false, fuenteRazonSocial = 'cartola';

          // RUT o nombre excluido: empresas propias, representantes o personas internas
          if (esMovimientoInterno(rutNorm, mov.nombre_origen, empresaId)) {
            estado = 'interno';
          } else if (rutNorm) {
            tipoDte = resolverTipoDte(empresaId, empConf, rutNorm);
            let clienteExistente = clienteMap.get(rutNorm);

            // ── Cross-empresa enrichment ────────────────────────────────────
            // Si el cliente existe en otra empresa con datos más completos,
            // copiamos/mergeamos a la empresa actual. Conserva ownership por
            // empresa pero comparte la "knowledge base" tributaria.
            try {
              const bestCross = findBestClienteAcrossEmpresas(rutNorm);
              if (bestCross && bestCross.empresa_id !== empresaId) {
                if (clienteExistente) {
                  // Existe en empresa actual: llenar solo campos vacíos
                  const updates = mergeClientesEnriching(clienteExistente, bestCross);
                  if (Object.keys(updates).length) {
                    const cols = Object.keys(updates).map(k => `${k}=?`).join(', ');
                    db.prepare(`UPDATE clientes SET ${cols}, updated_at=? WHERE id=?`)
                      .run(...Object.values(updates), now, clienteExistente.id);
                    clienteExistente = { ...clienteExistente, ...updates };
                    clienteMap.set(rutNorm, clienteExistente);
                    fuenteRazonSocial = 'cross_empresa_merge';
                  }
                } else {
                  // No existe en empresa actual: copiar desde la otra empresa
                  const tipo = bestCross.tipo || ((tipoDte === 34) ? 'empresa' : 'persona');
                  insertCliente.run(
                    empresaId, tipo,
                    bestCross.rut || formatRutDigits(rutNorm) || '',
                    rutNorm,
                    bestCross.razon_social || '', bestCross.giro || '',
                    bestCross.direccion || '', bestCross.comuna || '',
                    bestCross.ciudad || '',
                    bestCross.nombre || bestCross.razon_social || '',
                    bestCross.email || '', bestCross.telefono || '',
                    bestCross.representante_legal || '', bestCross.rut_representante || '',
                    now, now
                  );
                  // Reconstruir el record con empresa_id de la actual
                  clienteExistente = {
                    rut_normalizado: rutNorm,
                    rut: bestCross.rut || formatRutDigits(rutNorm) || '',
                    razon_social: bestCross.razon_social || '',
                    giro: bestCross.giro || '', direccion: bestCross.direccion || '',
                    comuna: bestCross.comuna || '', ciudad: bestCross.ciudad || '',
                    email: bestCross.email || '', tipo
                  };
                  clienteMap.set(rutNorm, clienteExistente);
                  clientesNuevos++;
                  fuenteRazonSocial = 'cross_empresa_copy';
                }
              }
            } catch(crossErr) {
              console.warn(`[CROSS-EMPRESA] Error enriqueciendo RUT ${rutNorm}: ${crossErr.message}`);
            }

            if (clienteExistente) {
              // ✅ Cliente conocido en BD (puede haber sido enriquecido cross-empresa)
              estado       = 'listo';
              razonSocial  = clienteExistente.razon_social || '';
              giro         = clienteExistente.giro         || '';
              direccion    = clienteExistente.direccion     || '';
              comuna       = clienteExistente.comuna        || '';
              ciudad       = clienteExistente.ciudad        || '';
              emailReceptor= clienteExistente.email         || '';
              if (fuenteRazonSocial === 'cartola') fuenteRazonSocial = 'bd';
            } else {
              // 🆕 Cliente nuevo — determinar fuente del nombre
              clienteEsNuevo = true;
              const apiData  = simpleApiResults[rutNorm];

              if (apiData?.razon_social) {
                // ✅ SimpleAPI devolvió datos
                razonSocial   = apiData.razon_social;
                giro          = apiData.giro         || '';
                direccion     = apiData.direccion     || '';
                comuna        = apiData.comuna        || '';
                ciudad        = apiData.ciudad        || '';
                emailReceptor = apiData.email         || '';
                estado        = 'listo';
                fuenteRazonSocial = 'simpleapi';
              } else if (bancoCartola === 'BCI' || bancoCartola === 'BANCO CHILE') {
                // BCI y Banco Chile entregan nombre y RUT completo directamente
                // EXCEPCIÓN BCI-Tbanc (red interna BCI): la cartola pone como
                // "Nombre Destino/Origen" el nombre del DESTINATARIO (= nuestra
                // empresa receptora), no del emisor. Si copiáramos ese nombre como
                // razon_social, registraríamos al cliente externo con nuestro propio
                // nombre. Detectamos el caso y dejamos razon_social vacía para
                // edición manual o consulta posterior. Regla aplica a TODAS las
                // empresas con BCI: tg/mt/ts/vanher (y cualquier futura).
                const nombreCartola = (mov.nombre_origen || '').trim();
                const esNombrePropio = bancoCartola === 'BCI' && nombreCoincideConEmpresa(empConf, nombreCartola);
                if (esNombrePropio) {
                  razonSocial       = '';
                  estado            = 'pendiente';
                  fuenteRazonSocial = 'cartola_bci_nombre_destino_ignorado';
                } else {
                  razonSocial       = nombreCartola;
                  estado            = tipoDte === 41 ? 'listo' : 'pendiente';
                  fuenteRazonSocial = bancoCartola === 'BANCO CHILE' ? 'cartola_banco_chile' : 'cartola_bci';
                }
              } else {
                // Santander sin datos API → limpiar nombre de glosa
                razonSocial = cleanSantanderName(mov.glosa || '') || (mov.nombre_origen || '').trim();
                estado      = tipoDte === 41 ? 'listo' : 'pendiente';
                fuenteRazonSocial = 'glosa_limpia';
              }

              // Guardar nuevo cliente en BD
              const tipo       = (tipoDte === 34) ? 'empresa' : 'persona';
              const rutFormato = formatRutDigits(rutNorm) || mov.rut || '';
              insertCliente.run(
                empresaId, tipo, rutFormato, rutNorm,
                razonSocial, giro, direccion, comuna, ciudad,
                razonSocial, emailReceptor, '', '', '',
                now, now
              );
              // Agregar al mapa para evitar duplicados dentro del mismo lote
              clienteMap.set(rutNorm, {
                rut_normalizado: rutNorm, rut: rutFormato,
                razon_social: razonSocial, tipo,
                giro, direccion, comuna, ciudad, email: emailReceptor
              });
              clientesNuevos++;
            }
          } else {
            // Sin RUT: usar nombre limpio de la glosa
            razonSocial = cleanSantanderName(mov.glosa || '') || (mov.nombre_origen || '').trim();
            estado = 'pendiente';
          }

          const monto          = parseFloat(mov.monto) || 0;
          const nombreItem     = config.nombre_item_default   || 'Venta paquete activo digital';
          const descripcionItem= `${config.descripcion_item_default || 'Venta paquete activo digital'} Banco ${bancoCartola}`;

          insertMov.run(
            empresaId, idTransf, mov.fecha || '', monto,
            mov.glosa || '', mov.rut || '', rutNorm,
            mov.nombre_origen || '', mov.banco_origen || '', bancoCartola,
            mov.cuenta_origen || '', idCompuesto,
            estado, tipoDte,
            razonSocial.substring(0,100),
            giro.substring(0,80), direccion.substring(0,100),
            comuna, ciudad, emailReceptor,
            nombreItem, descripcionItem,
            monto, monto, monto,   // precio, monto_exento, monto_total
            now, now, now, loteCargaId,
            (bancoCartola === 'SANTANDER') ? tipoCartolaSantander : 'definitiva',
            dedupKey,
            mov.nmov_santander || null,
            cargadoPor
          );
          nuevos++;
          resultDetails.push({
            id_compuesto: idCompuesto,
            status: estado,
            rut: rutNorm,
            razon_social: razonSocial,
            tipo_dte: tipoDte,
            cliente_nuevo: clienteEsNuevo,
            fuente: fuenteRazonSocial
          });
        } catch(rowErr) {
          errores++;
          console.error('[CARTOLA ROW ERR]', rowErr.message, mov);
          resultDetails.push({ id_transferencia: mov.id_transferencia, status: 'error', error: rowErr.message });
        }
      }
      // Si es preview, throw para que better-sqlite3 haga rollback automático
      // de toda la transacción.
      if (isPreview) throw new Error('__PREVIEW_ROLLBACK__');
    });

    let previewRolledBack = false;
    try { txFn(); }
    catch(txErr) {
      if (txErr.message === '__PREVIEW_ROLLBACK__') {
        previewRolledBack = true;
      } else {
        throw txErr;
      }
    }

    // ── Audit log: registrar TODA carga, aunque 0 nuevos (caso histórica 100% dedup) ──
    // Se omite solo si fue preview (no se persistio nada en BD).
    if (!previewRolledBack) {
      try {
        const montoTotalCarga = movimientosRaw.reduce((s, m) => s + (parseFloat(m.monto) || 0), 0);
        db.prepare(`INSERT OR REPLACE INTO cartolas_cargas
          (lote_carga_id, empresa_id, banco_cartola, tipo_cartola, cargado_por,
           fecha_carga, filename, total_filas, nuevos, duplicados, promovidos, errores, monto_total)
          VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`)
          .run(
            loteCargaId, empresaId, bancoCartola,
            (bancoCartola === 'SANTANDER') ? tipoCartolaSantander : 'definitiva',
            cargadoPor, now, req.file.originalname || '',
            movimientosRaw.length, nuevos, duplicados, promovidos, errores, montoTotalCarga
          );
      } catch(auditErr) {
        console.error('[AUDIT cartolas_cargas]', auditErr.message);
      }
    }

    res.json({
      ok: true,
      preview: previewRolledBack,
      banco: bancoCartola,
      tipo_cartola: (bancoCartola === 'SANTANDER') ? tipoCartolaSantander : 'definitiva',
      total: movimientosRaw.length,
      nuevos, duplicados, errores, promovidos,
      clientes_nuevos: clientesNuevos,
      simpleapi_consultados: simpleApiConsultados,
      cargado_por: cargadoPor,
      lote_carga_id: previewRolledBack ? null : loteCargaId,
      filename: req.file.originalname,
      primera_carga_dup: primerDupFecha,
      primer_lote_dup: primerDupLote,
      results: resultDetails.slice(0, 200),
      nota: previewRolledBack
        ? 'Modo preview: BD NO modificada. Si los números son los esperados, repetí la carga sin preview para aplicar.'
        : null
    });
  } catch(err) {
    console.error('[CARGAR-Y-PROCESAR FATAL]', err);
    res.status(500).json({ error: 'Error al procesar cartola: ' + err.message });
  }
});

// ── Consulta manual de RUT en SimpleAPI (desde la UI) ────────────────────────
app.post('/api/simpleapi/consultar-rut', requireAuth, async (req, res) => {
  const { rut, empresa_id } = req.body;
  if (!rut) return res.status(400).json({ error: 'RUT requerido' });
  const empresaId = req.user.role === 'admin' ? (empresa_id || req.user.empresa) : req.user.empresa;
  const apiKey = getSimpleApiKey(empresaId);
  if (!apiKey) return res.status(400).json({ error: 'SimpleAPI no configurado para esta empresa' });

  const rutNorm = normalizeRut(rut);
  const rawData = await consultarRUTSimpleAPI(rutNorm, apiKey);
  if (!rawData) return res.json({ ok: false, message: 'RUT no encontrado en SimpleAPI o sin datos disponibles' });

  const normalized = normalizarRespuestaSimpleAPI(rawData);
  res.json({ ok: true, rut_normalizado: rutNorm, data: normalized, raw: rawData });
});

// ── Exportar base de datos en formato Excel original ─────────────────────────
app.get('/api/exportar/base-datos/:empresa_id', requireAuth, (req, res) => {
  if (!XLSX_LIB) return res.status(500).json({ error: 'Módulo xlsx no disponible' });
  const empresaId = req.params.empresa_id;
  if (req.user.role !== 'admin' && req.user.empresa !== empresaId) {
    return res.status(403).json({ error: 'Sin acceso a esta empresa' });
  }

  const wb = XLSX_LIB.utils.book_new();

  // ── Hoja RECIBIDAS ──────────────────────────────────────────────────────────
  const movHeaders = ['ID Transferencia','Fecha','Rut Empresa','Rut Persona','Banco Origen','Cuenta Origen','Monto','Nombre Origen','Estado','Otros','Cartola'];
  const movs = db.prepare('SELECT * FROM movimientos WHERE empresa_id = ? ORDER BY fecha ASC, id ASC').all(empresaId);
  const movRows = [movHeaders];
  for (const m of movs) {
    const rutNorm = m.rut_normalizado || '';
    const isEmp   = rutNorm ? parseInt(rutNorm.slice(0,-1)) >= 50000000 : false;
    const fechaFmt = formatoFechaDDMMYYYY(m.fecha);
    movRows.push([
      m.id_transferencia || '',
      fechaFmt,
      isEmp ? (m.rut || '') : null,
      !isEmp ? (m.rut || '') : null,
      m.banco_origen   || '',
      m.cuenta_origen  || '',
      m.monto          || 0,
      m.nombre_origen  || '',
      m.estado         || 'pendiente',
      null,
      m.banco_cartola  || ''
    ]);
  }
  XLSX_LIB.utils.book_append_sheet(wb, XLSX_LIB.utils.aoa_to_sheet(movRows), 'RECIBIDAS');

  // ── Hoja DME RECIBIDAS (Directorio Maestro Empresas) ───────────────────────
  const dmeH = ['Rut Empresa','Razón Social','Giro','Dirección','Comuna','Ciudad','Nombre','Correo','Teléfono','Representante Legal','Rut Representante Legal'];
  const empresasC = db.prepare("SELECT * FROM clientes WHERE empresa_id=? AND tipo='empresa' ORDER BY razon_social").all(empresaId);
  const dmeRows = [dmeH, ...empresasC.map(c => [c.rut,c.razon_social,c.giro,c.direccion,c.comuna,c.ciudad,c.nombre||c.razon_social,c.email,c.telefono,c.representante_legal,c.rut_representante])];
  XLSX_LIB.utils.book_append_sheet(wb, XLSX_LIB.utils.aoa_to_sheet(dmeRows), 'DME RECIBIDAS');

  // ── Hoja RNE RECIBIDAS (vacía — por compatibilidad) ────────────────────────
  XLSX_LIB.utils.book_append_sheet(wb, XLSX_LIB.utils.aoa_to_sheet([dmeH]), 'RNE RECIBIDAS');

  // ── Hoja DMP RECIBIDAS (Directorio Maestro Personas) ───────────────────────
  const dmpH = ['Rut Persona','Razón Social','Giro','Dirección','Comuna','Ciudad','Nombre','Correo','Teléfono'];
  const personasC = db.prepare("SELECT * FROM clientes WHERE empresa_id=? AND tipo='persona' ORDER BY razon_social").all(empresaId);
  const dmpRows = [dmpH, ...personasC.map(c => [c.rut,c.razon_social,c.giro,c.direccion,c.comuna,c.ciudad,c.nombre||c.razon_social,c.email,c.telefono])];
  XLSX_LIB.utils.book_append_sheet(wb, XLSX_LIB.utils.aoa_to_sheet(dmpRows), 'DMP RECIBIDAS');

  // ── Hoja RNP RECIBIDAS (vacía — por compatibilidad) ────────────────────────
  XLSX_LIB.utils.book_append_sheet(wb, XLSX_LIB.utils.aoa_to_sheet([dmpH]), 'RNP RECIBIDAS');

  // ── Hojas vacías de ENVIADAS para mantener estructura ──────────────────────
  const enviadaH = [['ID Transferencia','Fecha','Rut Empresa','Rut Persona','Banco Destino','Cuenta Destino','Monto','Nombre Destino','Estado','Otros','Cartola']];
  for (const sname of ['ENVIADAS','DME ENVIADAS','RNE ENVIADAS','DMP ENVIADAS','RNP ENVIADAS']) {
    XLSX_LIB.utils.book_append_sheet(wb, XLSX_LIB.utils.aoa_to_sheet(enviadaH), sname);
  }

  const xlsBuf = XLSX_LIB.write(wb, { type: 'buffer', bookType: 'xlsx' });
  const emp    = getAppData('empresas')?.[empresaId];
  const nombre = (emp?.nombre || empresaId).replace(/\s+/g, '_').replace(/[^a-zA-Z0-9_\-]/g,'');
  const fecha  = todayCL().replace(/-/g,'');

  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="Base_Datos_${nombre}_${fecha}.xlsx"`);
  res.send(xlsBuf);
});

// ── Importar Excel Base de Datos existente ────────────────────────────────────
app.post('/api/importar/base-datos', requireAuth, upload.single('base'), (req, res) => {
  if (!XLSX_LIB) return res.status(500).json({ error: 'Módulo xlsx no disponible' });
  if (!req.file)  return res.status(400).json({ error: 'No se subió archivo' });

  const empresaId = req.user.role === 'admin' ? (req.body.empresa_id || '') : req.user.empresa;
  if (!empresaId) return res.status(400).json({ error: 'Empresa no especificada' });

  let wb;
  try {
    wb = XLSX_LIB.read(req.file.buffer, { type: 'buffer' });
  } catch(e) {
    return res.status(422).json({ error: 'Error leyendo Excel: ' + e.message });
  }

  const now = nowCL();
  let importadosClientes = 0, omitidosClientes = 0;
  let importadosMov = 0, omitidosMov = 0;

  const checkCliente  = db.prepare('SELECT id FROM clientes WHERE rut_normalizado=? AND empresa_id=?');
  const insertCliente = db.prepare(`
    INSERT OR IGNORE INTO clientes
      (empresa_id, tipo, rut, rut_normalizado, razon_social, giro, direccion,
       comuna, ciudad, nombre, email, telefono, representante_legal, rut_representante, created_at, updated_at)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `);

  // Helper: importar hoja de clientes
  function importarHojaClientes(sheetName, tipo) {
    if (!wb.SheetNames.includes(sheetName)) return;
    const rows = XLSX_LIB.utils.sheet_to_json(wb.Sheets[sheetName], { header: 1, defval: '' });
    db.transaction(() => {
      for (let i = 1; i < rows.length; i++) {
        const r = rows[i];
        if (!r[0]) continue;
        const rutNorm = normalizeRut(String(r[0]));
        if (!rutNorm) continue;
        if (checkCliente.get(rutNorm, empresaId)) { omitidosClientes++; continue; }
        insertCliente.run(
          empresaId, tipo, String(r[0]||''), rutNorm,
          String(r[1]||''), String(r[2]||''), String(r[3]||''),
          String(r[4]||''), String(r[5]||''),
          String(r[6]||r[1]||''),   // nombre = col 6 o razon social
          String(r[7]||''), String(r[8]||''),
          String(r[9]||''), String(r[10]||''),
          now, now
        );
        importadosClientes++;
      }
    })();
  }

  importarHojaClientes('DME RECIBIDAS', 'empresa');
  importarHojaClientes('RNE RECIBIDAS', 'empresa');
  importarHojaClientes('DMP RECIBIDAS', 'persona');
  importarHojaClientes('RNP RECIBIDAS', 'persona');

  // Importar hoja RECIBIDAS (movimientos históricos)
  const importarMov = req.body.importar_movimientos === 'true';
  if (importarMov && wb.SheetNames.includes('RECIBIDAS')) {
    const rows      = XLSX_LIB.utils.sheet_to_json(wb.Sheets['RECIBIDAS'], { header: 1, defval: '' });
    const checkDup  = db.prepare('SELECT id FROM movimientos WHERE id_compuesto=? AND empresa_id=?');
    const insertMov = db.prepare(`
      INSERT OR IGNORE INTO movimientos
        (empresa_id, id_transferencia, fecha, monto, rut, rut_normalizado,
         banco_origen, cuenta_origen, nombre_origen, banco_cartola, id_compuesto,
         estado, tipo_dte, razon_social, created_at, updated_at)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    `);
    db.transaction(() => {
      for (let i = 1; i < rows.length; i++) {
        const r = rows[i];
        if (!r[0]) continue;
        const idTransf    = String(r[0]).trim();
        const bancoCol    = String(r[10]||'').toUpperCase().trim() || 'IMPORTADO';
        const idCompuesto = `${empresaId}_${idTransf}_${bancoCol}`;
        if (checkDup.get(idCompuesto, empresaId)) { omitidosMov++; continue; }

        const rutEmp = String(r[2]||'').trim();
        const rutPer = String(r[3]||'').trim();
        const rut    = rutEmp || rutPer;
        const rutNorm= normalizeRut(rut);
        const tipoDte= rutEmp ? 34 : 41;

        let fecha = String(r[1]||'').split('T')[0];
        if (fecha.includes('/')) {
          const [d, m, y] = fecha.split('/');
          fecha = `${y}-${m.padStart(2,'0')}-${d.padStart(2,'0')}`;
        }
        const monto = parseFloat(String(r[6]||'0').replace(/[.,]/g,'')) || 0;

        insertMov.run(
          empresaId, idTransf, fecha, monto,
          rut, rutNorm,
          String(r[4]||''), String(r[5]||''),
          String(r[7]||''), bancoCol, idCompuesto,
          'facturado', tipoDte, String(r[7]||''),
          now, now
        );
        importadosMov++;
      }
    })();
  }

  res.json({
    ok: true,
    clientes:    { importados: importadosClientes, omitidos: omitidosClientes },
    movimientos: { importados: importadosMov,      omitidos: omitidosMov }
  });
});

// ── Actualizar keys de SimpleAPI desde la UI (solo admin) ────────────────────
app.put('/api/simpleapi/keys', requireAuth, requireAdmin, (req, res) => {
  const { keys } = req.body;  // { 'tg-inversiones': '...', 'mt-inversiones': '...' }
  if (!keys || typeof keys !== 'object') return res.status(400).json({ error: 'Formato inválido' });
  setAppData('simpleapi_keys', keys);
  res.json({ ok: true });
});

app.get('/api/simpleapi/keys', requireAuth, requireAdmin, (req, res) => {
  const stored = getAppData('simpleapi_keys') || {};
  // Merge con defaults pero no revelar los valores completos si ya están
  const result = {};
  for (const empId of Object.keys(SIMPLEAPI_KEYS_DEFAULT)) {
    const key = stored[empId] || SIMPLEAPI_KEYS_DEFAULT[empId] || '';
    result[empId] = key ? key.substring(0,4) + '****' + key.slice(-4) : '';
  }
  res.json(result);
});

// ── Importar base histórica de DTE emitidos ───────────────────────────────────
// Acepta el Excel con hojas "FACTURAS INGRESADAS" y "BOLETAS INGRESADAS"
// Inserta cada fila como movimiento facturado, deduplica por id_compuesto
app.post('/api/importar/base-historica', requireAuth, upload.single('base'), (req, res) => {
  if (!XLSX_LIB)  return res.status(500).json({ error: 'Módulo xlsx no disponible' });
  if (!req.file)  return res.status(400).json({ error: 'No se subió archivo' });

  const empresaId = req.user.role === 'admin' ? (req.body.empresa_id || '') : req.user.empresa;
  if (!empresaId) return res.status(400).json({ error: 'Empresa no especificada' });

  let wb;
  try { wb = XLSX_LIB.read(req.file.buffer, { type: 'buffer' }); }
  catch(e) { return res.status(422).json({ error: 'No se pudo leer el archivo Excel: ' + e.message }); }

  const HOJAS_OBJETIVO = ['FACTURAS INGRESADAS', 'BOLETAS INGRESADAS'];
  const now = nowCL();

  // Normalizar el banco del id_compuesto para que coincida con el sistema (siempre MAYÚSCULAS)
  // Incluye empresa_id como prefijo para garantizar unicidad global entre empresas
  function normalizarIdCompuesto(idTransf, cartola) {
    const banco = String(cartola || '').trim().toUpperCase();
    const id    = String(idTransf || '').trim();
    return id && banco ? `${empresaId}_${id}_${banco}` : '';
  }

  // Determinar tipo por RUT: >= 50.000.000 → empresa (34) · < 50M → persona (41)
  function tipoPorRut(rutNorm) {
    const digits = rutNorm.replace(/[^0-9]/g, '');
    if (!digits) return 'empresa';
    return parseInt(digits.slice(0, -1)) >= 50000000 ? 'empresa' : 'persona';
  }

  // Leer id_compuesto existentes en esta empresa (para deduplicar en memoria)
  const existentesSet = new Set(
    db.prepare("SELECT id_compuesto FROM movimientos WHERE empresa_id = ? AND id_compuesto IS NOT NULL AND id_compuesto != ''")
      .all(empresaId).map(r => r.id_compuesto.toUpperCase())
  );

  // Crear un lote registral para esta importación
  const loteId   = generateLoteId(empresaId);
  const nombreLote = `Base histórica ${empresaId}`;

  const stmtInsertMov = db.prepare(`
    INSERT OR IGNORE INTO movimientos
      (empresa_id, id_transferencia, fecha, monto, monto_total, glosa,
       rut, rut_normalizado, nombre_origen, razon_social, giro,
       direccion, comuna, ciudad, email_receptor,
       banco_cartola, banco_origen, id_compuesto,
       estado, tipo_dte, fecha_facturacion, lote_id,
       nombre_item, descripcion_item, precio,
       fecha_carga, created_at, updated_at)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `);

  const stmtInsertCliente = db.prepare(`
    INSERT OR IGNORE INTO clientes
      (empresa_id, tipo, rut, rut_normalizado, razon_social, giro,
       direccion, comuna, ciudad, email, created_at, updated_at)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
  `);

  let insertados = 0, duplicados = 0, reconciliados = 0, clientesNuevos = 0, errores = 0;
  const nuevosIdCompuesto = new Set(); // para deduplicar dentro del propio Excel

  const stmtGetExistente = db.prepare(
    "SELECT id, estado FROM movimientos WHERE id_compuesto = ? AND empresa_id = ?"
  );
  const stmtReconciliar = db.prepare(
    `UPDATE movimientos SET estado='facturado', lote_id=?, fecha_facturacion=?, updated_at=?
     WHERE id=? AND estado IN ('listo','pendiente')`
  );

  const procesarHoja = (sheetName) => {
    if (!wb.SheetNames.includes(sheetName)) return;
    const ws   = wb.Sheets[sheetName];
    const rows = XLSX_LIB.utils.sheet_to_json(ws, { defval: '' });

    for (const row of rows) {
      try {
        const idTransf   = String(row['ID Transferencia'] || '').trim();
        const cartola    = String(row['Cartola'] || '').trim();
        const idComp     = normalizarIdCompuesto(idTransf, cartola);

        if (!idComp) { errores++; continue; }

        const idCompUpper = idComp.toUpperCase();

        // Deduplicar dentro del propio archivo
        if (nuevosIdCompuesto.has(idCompUpper)) { duplicados++; continue; }

        // Ya existe en la BD
        if (existentesSet.has(idCompUpper)) {
          // Reconciliar: si está listo/pendiente → marcar como facturado
          const existente = stmtGetExistente.get(idComp, empresaId);
          if (existente && (existente.estado === 'listo' || existente.estado === 'pendiente')) {
            // Intentar leer fecha del Excel para la facturación
            let fechaReconcil = now;
            const fechaRawR = row['FechaEmision'] || row['Fecha de emisión (*)'] || row['Fecha de emisión'];
            if (fechaRawR instanceof Date) {
              const dd = String(fechaRawR.getDate()).padStart(2,'0');
              const mm = String(fechaRawR.getMonth()+1).padStart(2,'0');
              fechaReconcil = `${dd}/${mm}/${fechaRawR.getFullYear()}`;
            } else if (typeof fechaRawR === 'number') {
              const d = XLSX_LIB.SSF.parse_date_code(fechaRawR);
              if (d) fechaReconcil = `${String(d.d).padStart(2,'0')}/${String(d.m).padStart(2,'0')}/${d.y}`;
            } else if (fechaRawR) {
              fechaReconcil = String(fechaRawR).substring(0, 10);
            }
            const r = stmtReconciliar.run(loteId, fechaReconcil, now, existente.id);
            if (r.changes > 0) reconciliados++;
            else duplicados++;
          } else {
            duplicados++;
          }
          continue;
        }
        // Fecha de emisión (SF CSV: 'FechaEmision' | TS Capital Excel: 'Fecha de emisión (*)')
        let fechaStr = '';
        const fechaRaw = row['FechaEmision'] || row['Fecha de emisión (*)'] || row['Fecha de emisión'];
        if (fechaRaw instanceof Date) {
          const dd = String(fechaRaw.getDate()).padStart(2,'0');
          const mm = String(fechaRaw.getMonth()+1).padStart(2,'0');
          fechaStr = `${dd}/${mm}/${fechaRaw.getFullYear()}`;
        } else if (typeof fechaRaw === 'number') {
          // Excel serial date
          const d = XLSX_LIB.SSF.parse_date_code(fechaRaw);
          if (d) fechaStr = `${String(d.d).padStart(2,'0')}/${String(d.m).padStart(2,'0')}/${d.y}`;
        } else if (fechaRaw) {
          fechaStr = String(fechaRaw).substring(0, 10);
        }

        // Soporte multi-formato: SF CSV ('RutRecep', 'RazonSocialRecep'…)
        //                     y TS Capital Excel ('RUT Receptor', 'Razón Social'…)
        const rutRaw   = String(row['RutRecep'] || row['RUT Receptor'] || '').trim();
        const rutNorm  = normalizeRut(rutRaw);
        const rutFmt   = rutNorm ? formatRut(rutNorm) : '';
        // SEGURIDAD: NO importar como 'facturado' DTE cuyo receptor es un RUT
        // interno (propias empresas o socios). Esto evita repetir el caso histórico
        // de los 86 auto-facturados a 77.506.343-2. Si el Excel los trae, los
        // saltamos y los contamos como duplicados/saltados.
        if (rutNorm && esRutExcluido(rutNorm, empresaId)) {
          duplicados++;
          continue;
        }
        const razon    = String(row['RazonSocialRecep'] || row['Razón Social'] || row['Contacto'] || '').trim();
        const giro     = String(row['GiroRecep']  || row['Giro'] || '').trim();
        const dir      = String(row['DirRecep']   || row['Dirección'] || '').trim();
        const comuna   = String(row['CmnaRecep']  || row['Comuna'] || '').trim();
        const ciudad   = String(row['CiudadRecep']|| row['Ciudad'] || '').trim();
        const email    = String(row['CorreoRecep']|| row['Email Receptor'] || '').trim();
        const monto    = parseFloat(row['TotalProducto'] || row['Monto total'] || row['Precio (*)'] || row['Precio (*) '] || 0) || 0;
        // Columna '1' contiene '34: Factura exenta…' o '41: Boleta exenta…'
        const tipoRaw  = String(row['TipoDte'] || row['1'] || '').trim();
        const tipoDte  = tipoRaw ? (parseInt(tipoRaw) || (tipoRaw.startsWith('41') ? 41 : 34)) : 34;
        const tipoCliente = tipoPorRut(rutNorm);
        const bancoUp  = cartola.toUpperCase();
        const descProd = String(row['DescripcionProducto'] || '').trim();
        const nombreProd = String(row['NombreProducto'] || '').trim();
        const precio   = parseFloat(row['PrecioProducto']) || 0;

        stmtInsertMov.run(
          empresaId, idTransf, fechaStr, monto, monto, descProd || nombreProd,
          rutFmt, rutNorm, razon, razon, giro,
          dir, comuna, ciudad, email,
          bancoUp, bancoUp, idComp,
          'facturado', tipoDte, fechaStr, loteId,
          nombreProd, descProd, precio,
          now, now, now
        );

        // Insertar/ignorar cliente
        if (rutNorm) {
          const antes = db.prepare('SELECT id FROM clientes WHERE rut_normalizado = ? AND empresa_id = ?').get(rutNorm, empresaId);
          if (!antes) {
            stmtInsertCliente.run(
              empresaId, tipoCliente, rutFmt, rutNorm, razon || null, giro || null,
              dir || null, comuna || null, ciudad || null, email || null, now, now
            );
            clientesNuevos++;
          }
        }

        nuevosIdCompuesto.add(idCompUpper);
        insertados++;
      } catch(rowErr) {
        errores++;
      }
    }
  };

  try {
    db.transaction(() => {
      // Crear lote registral antes de insertar movimientos
      db.prepare(
        'INSERT OR IGNORE INTO lotes_facturacion (lote_id, empresa_id, nombre, cantidad, monto_total, estado, metodo, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)'
      ).run(loteId, empresaId, nombreLote, 0, 0, 'facturado_manual', 'importacion_historica', now, now);

      // Procesar todas las hojas
      for (const hoja of HOJAS_OBJETIVO) procesarHoja(hoja);

      // Actualizar totales reales del lote tras procesar filas
      const totalesLote = db.prepare(
        "SELECT COUNT(*) as cnt, COALESCE(SUM(monto_total),0) as monto FROM movimientos WHERE lote_id = ? AND empresa_id = ?"
      ).get(loteId, empresaId);
      db.prepare('UPDATE lotes_facturacion SET cantidad = ?, monto_total = ?, updated_at = ? WHERE lote_id = ?')
        .run(totalesLote.cnt, totalesLote.monto, now, loteId);
    })();

    res.json({
      ok: true,
      insertados,
      reconciliados,
      duplicados,
      clientesNuevos,
      errores,
      lote_id: loteId,
      nombre: nombreLote
    });
  } catch(e) {
    console.error('[BASE HISTORICA]', e);
    res.status(500).json({ error: 'Error procesando base histórica: ' + e.message });
  }
});

app.listen(PORT, () => console.log(`Servidor corriendo en puerto ${PORT}`));
// build: anti-doble-emision + notas de credito masivas (jun-2026)
