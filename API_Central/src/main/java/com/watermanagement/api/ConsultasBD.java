package com.watermanagement.api;

import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;

import org.json.JSONArray;
import org.json.JSONObject;

import com.watermanagement.api.db.EsquemaBD;

//TODAS LAS CONSULTAS Y ESCRITURAS DE API_Central EN LA BD COMPARTIDA
//CADA METODO ABRE SU PROPIA CONEXION: EL SERVIDOR ATIENDE VARIAS PETICIONES A LA VEZ, CADA UNA EN SU HILO,
//Y SQLITE EN MODO WAL DEJA LEER A VARIOS MIENTRAS CENTRAL ESCRIBE
//REGLAS DE docs/DB.md QUE SE CUMPLEN AQUI:
//  - DE credenciales SOLO SE LEE token_caduca Y SI HAY token_hash (NUNCA EL HASH)
//  - DE claves SOLO SE LEE creada (NUNCA LA COLUMNA clave)
//  - API_Central SOLO ESCRIBE clima, auditoria Y LAS CLAVES wm_w_latido Y openweather DE sistema
public class ConsultasBD{

    //SEGUNDOS SIN LATIDO PARA DAR POR CAIDOS A CENTRAL Y A WM_W (docs/DB.md, TABLA sistema)
    public static final int CENTRAL_SIN_LATIDO = 6;
    public static final int WMW_SIN_LATIDO = 12;

    public static final Set<String> MOTIVOS = Set.of("BAJO_CERO", "LLUVIA");

    public String ruta;
    public boolean esquema_creado = false;

    public ConsultasBD(String ruta){
        this.ruta = ruta;
    }

    //ABRE UNA CONEXION. SI AL ARRANCAR NO SE PUDO CREAR EL ESQUEMA, SE VUELVE A INTENTAR AQUI
    public Connection conectar() throws SQLException{
        if(!esquema_creado){
            EsquemaBD.crear(ruta);
            esquema_creado = true;
        }
        return EsquemaBD.conectar(ruta);
    }

    //====================================================================================================================================
    //LECTURAS

    //ESTACIONES CON TODO LO QUE ENSEÑA EL FRONT: REGISTRO, TOKEN, CLAVE, CLIMA Y RIEGO
    //id == null: TODAS. SI NO, SOLO ESA (ARRAY VACIO SI NO EXISTE)
    public JSONArray estaciones(String id) throws SQLException{
        String sql = """
            SELECT e.*,
                   c.token_hash IS NOT NULL AS tiene_token, c.token_emitido, c.token_caduca,
                   k.creada AS clave_creada,
                   cl.ciudad, cl.temperatura, cl.condicion, cl.alerta, cl.motivo_alerta, cl.actualizado AS clima_actualizado,
                   r.id_peticion, r.id_operario, r.duracion, r.confirmado, r.caudal, r.volumen, r.inicio, r.actualizado AS riego_actualizado
            FROM estaciones e
            LEFT JOIN credenciales c     ON c.id_estacion = e.id
            LEFT JOIN claves k           ON k.id_estacion = e.id
            LEFT JOIN clima cl           ON cl.id_estacion = e.id
            LEFT JOIN riegos_en_curso r  ON r.id_estacion = e.id
            """ + (id == null ? "" : " WHERE e.id = ?") + " ORDER BY e.id";

        JSONArray lista = new JSONArray();
        Instant ahora = Instant.now();
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(sql)){
            if(id != null){
                ps.setString(1, id);
            }
            try(ResultSet rs = ps.executeQuery()){
                while(rs.next()){
                    lista.put(estacion(rs, ahora));
                }
            }
        }
        return lista;
    }

    public JSONObject estacion(ResultSet rs, Instant ahora) throws SQLException{
        JSONObject e = new JSONObject();
        String id = rs.getString("id");
        e.put("id", id);
        e.put("ubicacion", rs.getString("ubicacion"));
        e.put("estado", rs.getString("estado"));
        e.put("bloqueada", rs.getInt("bloqueada") == 1);
        e.put("alerta_clima", rs.getInt("alerta_clima") == 1);
        e.put("claves_revocadas", rs.getInt("claves_revocadas") == 1);
        e.put("error_cifrado", rs.getInt("error_cifrado") == 1);
        e.put("ip", nulo(rs.getString("ip")));
        e.put("litros_totales", rs.getDouble("litros_totales"));
        e.put("fecha_alta", rs.getString("fecha_alta"));
        e.put("actualizado", rs.getString("actualizado"));

        //TOKEN: SOLO SI EXISTE Y SI SIGUE VIGENTE (NUNCA EL TOKEN NI SU HASH)
        JSONObject token = new JSONObject();
        String caduca = rs.getString("token_caduca");
        boolean tiene = rs.getInt("tiene_token") == 1;
        token.put("tiene", tiene);
        token.put("emitido", nulo(rs.getString("token_emitido")));
        token.put("caduca", nulo(caduca));
        token.put("vigente", tiene && caduca != null && fecha(caduca).isAfter(ahora));
        e.put("token", token);

        //CLAVE DE CIFRADO: SOLO SI EXISTE Y CUANDO SE CREO
        JSONObject clave = new JSONObject();
        String creada = rs.getString("clave_creada");
        clave.put("tiene", creada != null);
        clave.put("creada", nulo(creada));
        e.put("clave", clave);

        //CLIMA DE SU CIUDAD (NULL SI WM_W TODAVIA NO HA ENVIADO NADA DE ESTA ESTACION)
        if(rs.getString("ciudad") != null){
            JSONObject clima = new JSONObject();
            clima.put("ciudad", rs.getString("ciudad"));
            clima.put("temperatura", numeroONulo(rs, "temperatura"));
            clima.put("condicion", nulo(rs.getString("condicion")));
            clima.put("alerta", rs.getInt("alerta") == 1);
            clima.put("motivo_alerta", nulo(rs.getString("motivo_alerta")));
            clima.put("actualizado", rs.getString("clima_actualizado"));
            e.put("clima", clima);
        }else{
            e.put("clima", JSONObject.NULL);
        }

        //RIEGO EN CURSO O RESERVADO
        if(rs.getString("id_peticion") != null){
            e.put("riego", riego(rs, ahora, "riego_actualizado"));
        }else{
            e.put("riego", JSONObject.NULL);
        }

        //POR QUE ESTA COMO ESTA, EN TEXTO PARA EL FRONT
        JSONArray motivos = new JSONArray();
        if(rs.getInt("bloqueada") == 1)        motivos.put("Bloqueada desde Central");
        if(rs.getInt("alerta_clima") == 1)     motivos.put("Alerta de clima");
        if(rs.getInt("claves_revocadas") == 1) motivos.put("Claves revocadas: falta una nueva autenticación");
        if(rs.getInt("error_cifrado") == 1)    motivos.put("Mensajes no comprensibles (error de cifrado)");
        e.put("motivos", motivos);
        return e;
    }

    //RIEGOS EN CURSO CON LA UBICACION DE LA ESTACION
    public JSONArray riegos() throws SQLException{
        String sql = """
            SELECT r.*, e.ubicacion FROM riegos_en_curso r
            LEFT JOIN estaciones e ON e.id = r.id_estacion
            ORDER BY r.inicio
            """;
        JSONArray lista = new JSONArray();
        Instant ahora = Instant.now();
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(sql);
            ResultSet rs = ps.executeQuery()){
            while(rs.next()){
                JSONObject r = riego(rs, ahora, "actualizado");
                r.put("id_estacion", rs.getString("id_estacion"));
                r.put("ubicacion", nulo(rs.getString("ubicacion")));
                lista.put(r);
            }
        }
        return lista;
    }

    //UN RIEGO, CON LOS SEGUNDOS QUE LLEVA (SALEN DE inicio)
    //NUNCA MAS DE LOS PEDIDOS: EL FIN LLEGA UN INSTANTE DESPUES DEL ULTIMO SEGUNDO Y EL FRONT NO DEBE ENSEÑAR 121 DE 120
    public JSONObject riego(ResultSet rs, Instant ahora, String columna_actualizado) throws SQLException{
        JSONObject r = new JSONObject();
        String inicio = rs.getString("inicio");
        int duracion = rs.getInt("duracion");
        long segundos = Math.max(0, Duration.between(fecha(inicio), ahora).toSeconds());
        if(duracion > 0){
            segundos = Math.min(segundos, duracion);
        }
        r.put("id_peticion", rs.getString("id_peticion"));
        r.put("id_operario", rs.getString("id_operario"));
        r.put("duracion", duracion);
        r.put("confirmado", rs.getInt("confirmado") == 1);
        r.put("caudal", rs.getDouble("caudal"));
        r.put("volumen", rs.getDouble("volumen"));
        r.put("inicio", inicio);
        r.put("segundos", segundos);
        r.put("actualizado", rs.getString(columna_actualizado));
        return r;
    }

    public JSONArray operarios() throws SQLException{
        JSONArray lista = new JSONArray();
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("SELECT * FROM operarios ORDER BY id");
            ResultSet rs = ps.executeQuery()){
            while(rs.next()){
                JSONObject o = new JSONObject();
                o.put("id", rs.getString("id"));
                o.put("ip", nulo(rs.getString("ip")));
                o.put("id_estacion", nulo(rs.getString("id_estacion")));
                o.put("ultimo_mensaje", nulo(rs.getString("ultimo_mensaje")));
                o.put("ultima_actividad", rs.getString("ultima_actividad"));
                lista.put(o);
            }
        }
        return lista;
    }

    //CLIMA DE TODAS LAS ESTACIONES QUE VIGILA WM_W (TAMBIEN LAS QUE TODAVIA NO SE HAN DADO DE ALTA)
    //solo_alertas: SOLO LAS QUE TIENEN ALERTA ACTIVA
    public JSONArray clima(boolean solo_alertas) throws SQLException{
        String sql = "SELECT * FROM clima" + (solo_alertas ? " WHERE alerta = 1" : "") + " ORDER BY id_estacion";
        JSONArray lista = new JSONArray();
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(sql);
            ResultSet rs = ps.executeQuery()){
            while(rs.next()){
                JSONObject c = new JSONObject();
                c.put("id_estacion", rs.getString("id_estacion"));
                c.put("ciudad", rs.getString("ciudad"));
                c.put("temperatura", numeroONulo(rs, "temperatura"));
                c.put("condicion", nulo(rs.getString("condicion")));
                c.put("alerta", rs.getInt("alerta") == 1);
                c.put("motivo_alerta", nulo(rs.getString("motivo_alerta")));
                c.put("actualizado", rs.getString("actualizado"));
                lista.put(c);
            }
        }
        return lista;
    }

    //EVENTOS DE AUDITORIA POSTERIORES A desde (EL Front PIDE SOLO LOS NUEVOS), COMO MUCHO limite, DE MAS ANTIGUO A MAS NUEVO
    //CON desde = 0 DEVUELVE LOS ULTIMOS limite
    public JSONArray auditoria(long desde, int limite) throws SQLException{
        String sql = "SELECT * FROM (SELECT * FROM auditoria WHERE id > ? ORDER BY id DESC LIMIT ?) ORDER BY id";
        JSONArray lista = new JSONArray();
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(sql)){
            ps.setLong(1, desde);
            ps.setInt(2, limite);
            try(ResultSet rs = ps.executeQuery()){
                while(rs.next()){
                    JSONObject a = new JSONObject();
                    a.put("id", rs.getLong("id"));
                    a.put("fecha", rs.getString("fecha"));
                    a.put("modulo", rs.getString("modulo"));
                    a.put("origen", rs.getString("origen"));
                    a.put("ip", nulo(rs.getString("ip")));
                    a.put("accion", rs.getString("accion"));
                    a.put("nivel", rs.getString("nivel"));
                    a.put("detalle", nulo(rs.getString("detalle")));
                    lista.put(a);
                }
            }
        }
        return lista;
    }

    //ESTADO GENERAL A PARTIR DE LA TABLA sistema: SI CENTRAL Y WM_W ESTAN VIVOS Y SI OPENWEATHER RESPONDE
    public JSONObject sistema() throws SQLException{
        JSONObject central = new JSONObject();
        JSONObject wm_w = new JSONObject();
        JSONObject openweather = new JSONObject();
        Instant ahora = Instant.now();

        String latido_central = null, arranque = null, latido_wmw = null, estado_ow = null, ow_actualizado = null;
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("SELECT clave, valor, actualizado FROM sistema");
            ResultSet rs = ps.executeQuery()){
            while(rs.next()){
                switch(rs.getString("clave")){
                    case "central_latido"   -> latido_central = rs.getString("actualizado");
                    case "central_arranque" -> arranque = rs.getString("actualizado");
                    case "wm_w_latido"      -> latido_wmw = rs.getString("actualizado");
                    case "openweather"      -> { estado_ow = rs.getString("valor"); ow_actualizado = rs.getString("actualizado"); }
                    default -> {}
                }
            }
        }

        central.put("viva", vivo(latido_central, ahora, CENTRAL_SIN_LATIDO));
        central.put("latido", nulo(latido_central));
        central.put("arranque", nulo(arranque));

        boolean wmw_vivo = vivo(latido_wmw, ahora, WMW_SIN_LATIDO);
        wm_w.put("vivo", wmw_vivo);
        wm_w.put("latido", nulo(latido_wmw));

        //SI WM_W ESTA CAIDO, NO SE SABE NADA DE OPENWEATHER
        openweather.put("estado", estado_ow == null || !wmw_vivo ? "DESCONOCIDO" : (estado_ow.equals("OK") ? "OK" : "ERROR"));
        openweather.put("detalle", nulo(estado_ow));
        openweather.put("actualizado", nulo(ow_actualizado));

        JSONObject s = new JSONObject();
        s.put("central", central);
        s.put("wm_w", wm_w);
        s.put("openweather", openweather);
        s.put("hora_servidor", EsquemaBD.ahora());
        return s;
    }

    //MENSAJES DE ESTADO Y DE ERROR PARA EL FRONT, CON LOS TEXTOS DE LA GUIA DE CORRECCION
    //nivel: ERROR (ROJO), AVISO (NARANJA) O INFO
    public JSONArray mensajes(JSONObject sistema, JSONArray estaciones){
        JSONArray lista = new JSONArray();

        if(!sistema.getJSONObject("central").getBoolean("viva")){
            lista.put(mensaje("ERROR", "WM_Central", "WM_Central no responde. Los datos pueden no estar actualizados."));
        }
        if(!sistema.getJSONObject("wm_w").getBoolean("vivo")){
            lista.put(mensaje("AVISO", "WM_W", "WM_W no responde. No se está vigilando el clima."));
        }else if(sistema.getJSONObject("openweather").getString("estado").equals("ERROR")){
            lista.put(mensaje("ERROR", "WM_W", "Imposible acceder al clima. " + sistema.getJSONObject("openweather").optString("detalle", "")));
        }

        JSONObject e;
        String id;
        for(int i = 0; i < estaciones.length(); i++){
            e = estaciones.getJSONObject(i);
            id = e.getString("id");
            if(e.getBoolean("error_cifrado")){
                lista.put(mensaje("ERROR", id, "Imposible conectar con " + ws(id) + ". Mensajes no comprensibles."));
            }
            if(e.getString("estado").equals("FUGA")){
                lista.put(mensaje("ERROR", id, ws(id) + " con fuga. Riego cortado."));
            }
            if(e.getString("estado").equals("FUERA_DE_SERVICIO")){
                JSONArray motivos = e.getJSONArray("motivos");
                String porque = motivos.isEmpty() ? "" : " (" + motivos.join(", ").replace("\"", "") + ")";
                lista.put(mensaje("AVISO", id, ws(id) + " no disponible. WS fuera de servicio" + porque + "."));
            }
            if(e.get("clima") instanceof JSONObject c && c.getBoolean("alerta")){
                lista.put(mensaje("AVISO", id, "Alerta de clima en " + c.getString("ciudad") + " ("
                    + (c.optString("motivo_alerta").equals("BAJO_CERO") ? "temperatura bajo cero" : "lluvia") + "): " + ws(id) + " no puede regar."));
            }
        }
        return lista;
    }

    //"WS-03" -> "WS-03", "03" -> "WS 03" (LOS TEXTOS DE LA GUIA SON "WS X")
    public static String ws(String id){
        return id.toUpperCase().startsWith("WS") ? id : "WS " + id;
    }

    public JSONObject mensaje(String nivel, String origen, String texto){
        JSONObject m = new JSONObject();
        m.put("nivel", nivel);
        m.put("origen", origen);
        m.put("texto", texto);
        return m;
    }

    //====================================================================================================================================
    //ESCRITURAS (SOLO LAS QUE PERMITE docs/DB.md)

    //CLIMA QUE ENVIA WM_W EN CADA CONSULTA. NO TOCA LA ALERTA: ESA SOLO CAMBIA CON POST/DELETE /api/alertas
    public void guardarClima(String id, String ciudad, Double temperatura, String condicion) throws SQLException{
        String sql = """
            INSERT INTO clima (id_estacion, ciudad, temperatura, condicion, actualizado) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(id_estacion) DO UPDATE SET
                ciudad = excluded.ciudad, temperatura = excluded.temperatura,
                condicion = excluded.condicion, actualizado = excluded.actualizado
            """;
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(sql)){
            ps.setString(1, id);
            ps.setString(2, ciudad);
            if(temperatura == null) ps.setNull(3, Types.REAL); else ps.setDouble(3, temperatura);
            ps.setString(4, condicion);
            ps.setString(5, EsquemaBD.ahora());
            ps.executeUpdate();
        }
    }

    //ACTIVA LA ALERTA DE UNA ESTACION. DEVUELVE EL MOTIVO QUE TENIA ANTES (NULL SI NO TENIA ALERTA):
    //ASI ServidorAPI SOLO AUDITA LOS CAMBIOS Y NO UNA ALERTA REPETIDA
    public String activarAlerta(String id, String ciudad, String motivo, Double temperatura, String condicion) throws SQLException{
        try(Connection conn = conectar()){
            conn.setAutoCommit(false);
            try{
                String anterior = null;
                try(PreparedStatement ps = conn.prepareStatement("SELECT alerta, motivo_alerta FROM clima WHERE id_estacion = ?")){
                    ps.setString(1, id);
                    try(ResultSet rs = ps.executeQuery()){
                        if(rs.next() && rs.getInt("alerta") == 1){
                            anterior = rs.getString("motivo_alerta");
                        }
                    }
                }
                //SI NO LLEGA LA TEMPERATURA O LA CONDICION, SE CONSERVA LA QUE HABIA
                String sql = """
                    INSERT INTO clima (id_estacion, ciudad, temperatura, condicion, alerta, motivo_alerta, actualizado)
                    VALUES (?, ?, ?, ?, 1, ?, ?)
                    ON CONFLICT(id_estacion) DO UPDATE SET
                        ciudad = excluded.ciudad,
                        temperatura = COALESCE(excluded.temperatura, clima.temperatura),
                        condicion = COALESCE(excluded.condicion, clima.condicion),
                        alerta = 1, motivo_alerta = excluded.motivo_alerta, actualizado = excluded.actualizado
                    """;
                try(PreparedStatement ps = conn.prepareStatement(sql)){
                    ps.setString(1, id);
                    ps.setString(2, ciudad);
                    if(temperatura == null) ps.setNull(3, Types.REAL); else ps.setDouble(3, temperatura);
                    ps.setString(4, condicion);
                    ps.setString(5, motivo);
                    ps.setString(6, EsquemaBD.ahora());
                    ps.executeUpdate();
                }
                conn.commit();
                return anterior;
            }catch(SQLException e){
                conn.rollback();
                throw e;
            }
        }
    }

    //QUITA LA ALERTA. DEVUELVE {ciudad, motivo} DE LA ALERTA QUE HABIA, O NULL SI NO HABIA NINGUNA
    public String[] cancelarAlerta(String id) throws SQLException{
        try(Connection conn = conectar()){
            conn.setAutoCommit(false);
            try{
                String[] anterior = null;
                try(PreparedStatement ps = conn.prepareStatement("SELECT ciudad, motivo_alerta FROM clima WHERE id_estacion = ? AND alerta = 1")){
                    ps.setString(1, id);
                    try(ResultSet rs = ps.executeQuery()){
                        if(rs.next()){
                            anterior = new String[]{rs.getString("ciudad"), rs.getString("motivo_alerta")};
                        }
                    }
                }
                if(anterior != null){
                    try(PreparedStatement ps = conn.prepareStatement(
                            "UPDATE clima SET alerta = 0, motivo_alerta = NULL, actualizado = ? WHERE id_estacion = ?")){
                        ps.setString(1, EsquemaBD.ahora());
                        ps.setString(2, id);
                        ps.executeUpdate();
                    }
                }
                conn.commit();
                return anterior;
            }catch(SQLException e){
                conn.rollback();
                throw e;
            }
        }
    }

    //GUARDA UNA CLAVE DE sistema Y DEVUELVE EL VALOR QUE TENIA (NULL SI NO EXISTIA)
    public String guardarSistema(String clave, String valor) throws SQLException{
        try(Connection conn = conectar()){
            String anterior = null;
            try(PreparedStatement ps = conn.prepareStatement("SELECT valor FROM sistema WHERE clave = ?")){
                ps.setString(1, clave);
                try(ResultSet rs = ps.executeQuery()){
                    if(rs.next()){
                        anterior = rs.getString("valor");
                    }
                }
            }
            try(PreparedStatement ps = conn.prepareStatement("""
                    INSERT INTO sistema (clave, valor, actualizado) VALUES (?, ?, ?)
                    ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor, actualizado = excluded.actualizado
                    """)){
                ps.setString(1, clave);
                ps.setString(2, valor);
                ps.setString(3, EsquemaBD.ahora());
                ps.executeUpdate();
            }
            return anterior;
        }
    }

    //CADA VEZ QUE WM_W ENVIA ALGO, SE RENUEVA SU LATIDO
    public void latidoWMW() throws SQLException{
        guardarSistema("wm_w_latido", null);
    }

    public void insertarAuditoria(String fecha, String origen, String ip, String accion, String nivel, String detalle) throws SQLException{
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO auditoria (fecha, modulo, origen, ip, accion, nivel, detalle) VALUES (?, 'API_Central', ?, ?, ?, ?, ?)")){
            ps.setString(1, fecha);
            ps.setString(2, origen);
            ps.setString(3, ip);
            ps.setString(4, accion);
            ps.setString(5, nivel);
            ps.setString(6, detalle);
            ps.executeUpdate();
        }
    }

    //====================================================================================================================================
    //AUXILIARES

    public static Instant fecha(String texto){
        try{
            return Instant.parse(texto);
        }catch(Exception e){
            return Instant.EPOCH;
        }
    }

    public static boolean vivo(String latido, Instant ahora, int segundos){
        return latido != null && Duration.between(fecha(latido), ahora).toSeconds() <= segundos;
    }

    public static Object nulo(String valor){
        return valor == null ? JSONObject.NULL : valor;
    }

    public static Object numeroONulo(ResultSet rs, String columna) throws SQLException{
        double valor = rs.getDouble(columna);
        return rs.wasNull() ? JSONObject.NULL : valor;
    }
}
