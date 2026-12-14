-- =========================================================================================================================
-- ESQUEMA DE LA BASE DE DATOS COMPARTIDA DE WATERMANAGEMENT (RELEASE 2)
-- UN UNICO FICHERO SQLITE, EN UN VOLUMEN DE DOCKER, QUE ABREN WM_Central, WM_Registry Y API_Central
-- QUE GUARDA CADA TABLA Y QUIEN LA ESCRIBE: docs/DB.md
-- ES EL MISMO SQL QUE EJECUTA LA CLASE EsquemaBD AL ARRANCAR CADA MODULO
-- SE PUEDE EJECUTAR LAS VECES QUE HAGA FALTA: SOLO CREA LO QUE NO EXISTE
-- TODAS LAS FECHAS SON TEXTO ISO-8601 EN UTC CON 3 DECIMALES: 2026-12-11T08:15:30.123Z
-- =========================================================================================================================

PRAGMA journal_mode = WAL;

-- -------------------------------------------------------------------------------------------------------------------------
-- ESTACIONES REGISTRADAS. EL ALTA Y LA BAJA LAS HACE WM_Registry; EL ESTADO LO ESCRIBE WM_Central
CREATE TABLE IF NOT EXISTS estaciones(
    id               TEXT    PRIMARY KEY,
    ubicacion        TEXT    NOT NULL,
    fecha_alta       TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    estado           TEXT    NOT NULL DEFAULT 'DESCONECTADA'
                             CHECK (estado IN ('DISPONIBLE', 'REGANDO', 'FUGA', 'FUERA_DE_SERVICIO', 'DESCONECTADA')),
    bloqueada        INTEGER NOT NULL DEFAULT 0 CHECK (bloqueada IN (0, 1)),
    alerta_clima     INTEGER NOT NULL DEFAULT 0 CHECK (alerta_clima IN (0, 1)),
    claves_revocadas INTEGER NOT NULL DEFAULT 0 CHECK (claves_revocadas IN (0, 1)),
    error_cifrado    INTEGER NOT NULL DEFAULT 0 CHECK (error_cifrado IN (0, 1)),
    ip               TEXT,
    litros_totales   REAL    NOT NULL DEFAULT 0,
    actualizado      TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;

-- -------------------------------------------------------------------------------------------------------------------------
-- RIEGO EN CURSO (O RESERVADO) DE CADA ESTACION. LO ESCRIBE WM_Central CADA SEGUNDO Y LO BORRA AL TERMINAR EL RIEGO
CREATE TABLE IF NOT EXISTS riegos_en_curso(
    id_estacion  TEXT    PRIMARY KEY,
    id_peticion  TEXT    NOT NULL,
    id_operario  TEXT    NOT NULL,
    duracion     INTEGER NOT NULL DEFAULT 0,
    confirmado   INTEGER NOT NULL DEFAULT 0 CHECK (confirmado IN (0, 1)),
    caudal       REAL    NOT NULL DEFAULT 0,
    volumen      REAL    NOT NULL DEFAULT 0,
    inicio       TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    actualizado  TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;

-- -------------------------------------------------------------------------------------------------------------------------
-- OPERARIOS DE CAMPO. CADA UNO SE DA DE ALTA CON SU PRIMERA PETICION; LO ESCRIBE WM_Central
CREATE TABLE IF NOT EXISTS operarios(
    id                TEXT PRIMARY KEY,
    ip                TEXT,
    id_estacion       TEXT,
    ultimo_mensaje    TEXT,
    ultima_actividad  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;

-- -------------------------------------------------------------------------------------------------------------------------
-- CREDENCIALES QUE ENTREGA WM_Registry. SOLO SE GUARDAN LOS HASHES (SHA-256 EN HEXADECIMAL), NUNCA EL SECRETO NI EL TOKEN
CREATE TABLE IF NOT EXISTS credenciales(
    id_estacion    TEXT PRIMARY KEY,
    secreto_hash   TEXT NOT NULL,
    token_hash     TEXT,
    token_emitido  TEXT,
    token_caduca   TEXT
) STRICT;

-- -------------------------------------------------------------------------------------------------------------------------
-- CLAVE AES-256 DE CADA ESTACION (BASE64). SOLO LA LEE Y LA ESCRIBE WM_Central: API_Central NUNCA LEE LA COLUMNA clave
CREATE TABLE IF NOT EXISTS claves(
    id_estacion  TEXT PRIMARY KEY,
    clave        TEXT NOT NULL,
    creada       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;

-- -------------------------------------------------------------------------------------------------------------------------
-- CLIMA DE LA CIUDAD DE CADA ESTACION. LO ESCRIBE API_Central CON LO QUE LE ENVIA WM_W; WM_Central LEE LA COLUMNA alerta
CREATE TABLE IF NOT EXISTS clima(
    id_estacion    TEXT    PRIMARY KEY,
    ciudad         TEXT    NOT NULL,
    temperatura    REAL,
    condicion      TEXT,
    alerta         INTEGER NOT NULL DEFAULT 0 CHECK (alerta IN (0, 1)),
    motivo_alerta  TEXT,
    actualizado    TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;

-- -------------------------------------------------------------------------------------------------------------------------
-- REGISTRO DE AUDITORIA: UNA FILA POR EVENTO. LO ESCRIBEN WM_Central, WM_Registry Y API_Central
-- id CRECE SIEMPRE: API_Central PUEDE PEDIR SOLO LOS EVENTOS POSTERIORES A UNO (?desde=N)
CREATE TABLE IF NOT EXISTS auditoria(
    id       INTEGER PRIMARY KEY,
    fecha    TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    modulo   TEXT    NOT NULL,
    origen   TEXT    NOT NULL,
    ip       TEXT,
    accion   TEXT    NOT NULL,
    nivel    TEXT    NOT NULL DEFAULT 'INFO' CHECK (nivel IN ('INFO', 'AVISO', 'ERROR')),
    detalle  TEXT
) STRICT;

-- -------------------------------------------------------------------------------------------------------------------------
-- ESTADO GENERAL DEL SISTEMA (CLAVE -> VALOR): LATIDO DE CENTRAL, LATIDO DE WM_W, ESTADO DE OPENWEATHER...
CREATE TABLE IF NOT EXISTS sistema(
    clave        TEXT PRIMARY KEY,
    valor        TEXT,
    actualizado  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;
