package com.watermanagement.registry.db;

import java.sql.*;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

//ESQUEMA DE LA BASE DE DATOS COMPARTIDA (EXPLICADO EN docs/DB.md, EL MISMO SQL QUE docs/bd/esquema.sql)
//LA MISMA CLASE ESTA EN WM_Central, WM_Registry Y API_Central: SOLO CAMBIA LA LINEA package
//CADA MODULO LLAMA A crear() AL ARRANCAR: ASI CUALQUIERA PUEDE SER EL PRIMERO EN ABRIR LA BD
//SI SE CAMBIA UNA TABLA, HAY QUE CAMBIARLA EN LAS TRES COPIAS, EN esquema.sql Y EN docs/DB.md
public class EsquemaBD{

    //TODAS LAS FECHAS DE LA BD: TEXTO ISO-8601 EN UTC, SIEMPRE CON 3 DECIMALES (2026-12-11T08:15:30.123Z)
    //NO SE USA Instant.toString(): SI LOS MILISEGUNDOS SON 0 NO LOS ESCRIBE Y LAS FECHAS DEJAN DE ORDENARSE COMO TEXTO
    public static final DateTimeFormatter FORMATO = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    //EL MISMO VALOR POR DEFECTO QUE EL FORMATO DE ARRIBA, PERO CALCULADO POR SQLITE
    public static final String AHORA_SQL = "(strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))";

    public static final String[] TABLAS = {

        //ESTACIONES REGISTRADAS. EL ALTA Y LA BAJA LAS HACE WM_Registry; EL ESTADO LO ESCRIBE WM_Central
        """
        CREATE TABLE IF NOT EXISTS estaciones(
            id               TEXT    PRIMARY KEY,
            ubicacion        TEXT    NOT NULL,
            fecha_alta       TEXT    NOT NULL DEFAULT %s,
            estado           TEXT    NOT NULL DEFAULT 'DESCONECTADA'
                                     CHECK (estado IN ('DISPONIBLE', 'REGANDO', 'FUGA', 'FUERA_DE_SERVICIO', 'DESCONECTADA')),
            bloqueada        INTEGER NOT NULL DEFAULT 0 CHECK (bloqueada IN (0, 1)),
            alerta_clima     INTEGER NOT NULL DEFAULT 0 CHECK (alerta_clima IN (0, 1)),
            claves_revocadas INTEGER NOT NULL DEFAULT 0 CHECK (claves_revocadas IN (0, 1)),
            error_cifrado    INTEGER NOT NULL DEFAULT 0 CHECK (error_cifrado IN (0, 1)),
            ip               TEXT,
            litros_totales   REAL    NOT NULL DEFAULT 0,
            actualizado      TEXT    NOT NULL DEFAULT %s
        ) STRICT
        """.formatted(AHORA_SQL, AHORA_SQL),

        //RIEGO EN CURSO (O RESERVADO) DE CADA ESTACION. LO ESCRIBE WM_Central CADA SEGUNDO Y LO BORRA AL TERMINAR EL RIEGO
        """
        CREATE TABLE IF NOT EXISTS riegos_en_curso(
            id_estacion  TEXT    PRIMARY KEY,
            id_peticion  TEXT    NOT NULL,
            id_operario  TEXT    NOT NULL,
            duracion     INTEGER NOT NULL DEFAULT 0,
            confirmado   INTEGER NOT NULL DEFAULT 0 CHECK (confirmado IN (0, 1)),
            caudal       REAL    NOT NULL DEFAULT 0,
            volumen      REAL    NOT NULL DEFAULT 0,
            inicio       TEXT    NOT NULL DEFAULT %s,
            actualizado  TEXT    NOT NULL DEFAULT %s
        ) STRICT
        """.formatted(AHORA_SQL, AHORA_SQL),

        //OPERARIOS DE CAMPO. CADA UNO SE DA DE ALTA CON SU PRIMERA PETICION; LO ESCRIBE WM_Central
        """
        CREATE TABLE IF NOT EXISTS operarios(
            id                TEXT PRIMARY KEY,
            ip                TEXT,
            id_estacion       TEXT,
            ultimo_mensaje    TEXT,
            ultima_actividad  TEXT NOT NULL DEFAULT %s
        ) STRICT
        """.formatted(AHORA_SQL),

        //CREDENCIALES QUE ENTREGA WM_Registry. SOLO LOS HASHES (SHA-256 EN HEXADECIMAL), NUNCA EL SECRETO NI EL TOKEN
        """
        CREATE TABLE IF NOT EXISTS credenciales(
            id_estacion    TEXT PRIMARY KEY,
            secreto_hash   TEXT NOT NULL,
            token_hash     TEXT,
            token_emitido  TEXT,
            token_caduca   TEXT
        ) STRICT
        """,

        //CLAVE AES-256 DE CADA ESTACION (BASE64). SOLO LA USA WM_Central: API_Central NUNCA LEE LA COLUMNA clave
        """
        CREATE TABLE IF NOT EXISTS claves(
            id_estacion  TEXT PRIMARY KEY,
            clave        TEXT NOT NULL,
            creada       TEXT NOT NULL DEFAULT %s
        ) STRICT
        """.formatted(AHORA_SQL),

        //CLIMA DE LA CIUDAD DE CADA ESTACION. LO ESCRIBE API_Central CON LO QUE LE ENVIA WM_W; WM_Central LEE alerta
        """
        CREATE TABLE IF NOT EXISTS clima(
            id_estacion    TEXT    PRIMARY KEY,
            ciudad         TEXT    NOT NULL,
            temperatura    REAL,
            condicion      TEXT,
            alerta         INTEGER NOT NULL DEFAULT 0 CHECK (alerta IN (0, 1)),
            motivo_alerta  TEXT,
            actualizado    TEXT    NOT NULL DEFAULT %s
        ) STRICT
        """.formatted(AHORA_SQL),

        //REGISTRO DE AUDITORIA: UNA FILA POR EVENTO. id CRECE SIEMPRE (API_Central PIDE LOS POSTERIORES A UNO CON ?desde=N)
        """
        CREATE TABLE IF NOT EXISTS auditoria(
            id       INTEGER PRIMARY KEY,
            fecha    TEXT    NOT NULL DEFAULT %s,
            modulo   TEXT    NOT NULL,
            origen   TEXT    NOT NULL,
            ip       TEXT,
            accion   TEXT    NOT NULL,
            nivel    TEXT    NOT NULL DEFAULT 'INFO' CHECK (nivel IN ('INFO', 'AVISO', 'ERROR')),
            detalle  TEXT
        ) STRICT
        """.formatted(AHORA_SQL),

        //ESTADO GENERAL DEL SISTEMA (CLAVE -> VALOR): LATIDO DE CENTRAL, LATIDO DE WM_W, ESTADO DE OPENWEATHER...
        """
        CREATE TABLE IF NOT EXISTS sistema(
            clave        TEXT PRIMARY KEY,
            valor        TEXT,
            actualizado  TEXT NOT NULL DEFAULT %s
        ) STRICT
        """.formatted(AHORA_SQL)
    };

    //ABRE UNA CONEXION A LA BD. TODOS LOS MODULOS ABREN SUS CONEXIONES CON ESTE METODO
    //busy_timeout: SI OTRO PROCESO ESTA ESCRIBIENDO, SE ESPERA HASTA 5 SEGUNDOS EN VEZ DE FALLAR CON "database is locked"
    public static Connection conectar(String ruta) throws SQLException{
        Connection conn = DriverManager.getConnection("jdbc:sqlite:" + ruta);
        try(Statement st = conn.createStatement()){
            st.execute("PRAGMA busy_timeout = 5000");
        }
        return conn;
    }

    //CREA LAS TABLAS QUE FALTEN Y PONE LA BD EN MODO WAL (VARIOS PROCESOS LEYENDO MIENTRAS OTRO ESCRIBE)
    public static void crear(String ruta) throws SQLException{
        try(Connection conn = conectar(ruta);
            Statement st = conn.createStatement()){
            st.execute("PRAGMA journal_mode = WAL");
            for(String sql : TABLAS){
                st.execute(sql);
            }
        }
    }

    //LA FECHA DE AHORA EN EL FORMATO DE LA BD
    public static String ahora(){
        return FORMATO.format(Instant.now());
    }
}
