package com.watermanagement.api;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;

import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

//SERVIDOR REST DE API_Central. USA EL SERVIDOR HTTP QUE TRAE JAVA, COMO EL PANEL DE CENTRAL
//TODAS LAS RESPUESTAS SON JSON. LOS ERRORES SON {"error": "..."} CON SU CODIGO HTTP
//
//CONSULTAS (LAS USA EL FRONT, Y CUALQUIERA DESDE POSTMAN O EL NAVEGADOR):
//  GET    /api/estado                TODO JUNTO: LO QUE PIDE EL FRONT CADA SEGUNDO (?desde=N: SOLO LA AUDITORIA NUEVA)
//  GET    /api/sistema               SI CENTRAL Y WM_W ESTAN VIVOS Y SI OPENWEATHER RESPONDE
//  GET    /api/estaciones            TODAS LAS ESTACIONES (ESTADO, REGISTRO, TOKEN, CLAVE, CLIMA Y RIEGO)
//  GET    /api/estaciones/{id}       UNA ESTACION (404 SI NO EXISTE)
//  GET    /api/riegos                RIEGOS EN CURSO
//  GET    /api/operarios             OPERARIOS DE CAMPO
//  GET    /api/clima                 CLIMA DE CADA ESTACION QUE VIGILA WM_W
//  GET    /api/alertas               SOLO LAS ESTACIONES CON ALERTA DE CLIMA
//  GET    /api/auditoria             EVENTOS DE AUDITORIA (?desde=N&limite=M)
//  GET    /api/mensajes              MENSAJES DE ESTADO Y ERRORES PARA MOSTRAR
//NOTIFICACIONES DE WM_W:
//  PUT    /api/clima/{id}            {"ciudad", "temperatura", "condicion"}: EL CLIMA DE CADA CONSULTA (Y SU LATIDO)
//  POST   /api/alertas               {"id_estacion", "ciudad", "motivo": BAJO_CERO|LLUVIA, "temperatura", "condicion"}
//  DELETE /api/alertas/{id}          CANCELA LA ALERTA DE UNA ESTACION
//  PUT    /api/openweather           {"estado": "OK"} O {"estado": "ERROR", "detalle": "..."}
public class ServidorAPI{

    public static final Pattern ID_VALIDO = Pattern.compile("[A-Za-z0-9_.-]{1,40}");

    public int puerto;
    public ConsultasBD bd;
    public Auditoria auditoria;
    public String clave;   //NULL: LAS ESCRITURAS NO PIDEN CLAVE
    public HttpServer servidor;

    public ServidorAPI(int puerto, ConsultasBD bd, Auditoria auditoria, String clave){
        this.puerto = puerto;
        this.bd = bd;
        this.auditoria = auditoria;
        this.clave = clave;
    }

    public boolean arrancar(){
        try{
            servidor = HttpServer.create(new InetSocketAddress(puerto), 0);
            servidor.createContext("/", this::atender);
            //VARIOS HILOS: EL FRONT PUEDE ESTAR ABIERTO EN MUCHOS NAVEGADORES A LA VEZ Y WM_W ESCRIBE CADA 4 SEGUNDOS
            servidor.setExecutor(Executors.newFixedThreadPool(8));
            servidor.start();
        }catch(IOException e){
            System.err.println("NO SE HA PODIDO ARRANCAR API_Central EN EL PUERTO " + puerto + "!!");
            System.err.println("Error: " + e.toString());
            return false;
        }
        System.out.println("API_Central ESCUCHANDO EN EL PUERTO " + puerto + ": http://<IP>:" + puerto + "/api/estado");
        return true;
    }

    //====================================================================================================================================
    //ENRUTADOR: DECIDE QUE METODO ATIENDE LA PETICION SEGUN EL METODO HTTP Y LA RUTA
    public void atender(HttpExchange peticion) throws IOException{
        String metodo = peticion.getRequestMethod();
        String ruta = peticion.getRequestURI().getPath();
        //"/api/estaciones/WS-01/" -> ["api", "estaciones", "WS-01"]
        String[] partes = ruta.replaceAll("^/+|/+$", "").split("/");

        try{
            //CORS: EL NAVEGADOR PREGUNTA ANTES DE UN PUT, POST O DELETE DESDE OTRA PAGINA
            if(metodo.equals("OPTIONS")){
                responder(peticion, 204, null);
                return;
            }

            if(ruta.equals("/") || ruta.equals("/api")){
                indice(peticion);
                return;
            }

            if(partes.length < 2 || !partes[0].equals("api")){
                error(peticion, 404, "No existe: " + ruta);
                return;
            }

            String recurso = partes[1];
            String id = partes.length > 2 ? partes[2] : null;
            if(partes.length > 3 || (id != null && !ID_VALIDO.matcher(id).matches())){
                error(peticion, 404, "No existe: " + ruta);
                return;
            }

            switch(metodo + " " + recurso + (id == null ? "" : "/{id}")){
                case "GET estado"           -> estado(peticion);
                case "GET sistema"          -> responder(peticion, 200, bd.sistema());
                case "GET estaciones"       -> responder(peticion, 200, bd.estaciones(null));
                case "GET estaciones/{id}"  -> estacion(peticion, id);
                case "GET riegos"           -> responder(peticion, 200, bd.riegos());
                case "GET operarios"        -> responder(peticion, 200, bd.operarios());
                case "GET clima"            -> responder(peticion, 200, bd.clima(false));
                case "GET alertas"          -> responder(peticion, 200, bd.clima(true));
                case "GET auditoria"        -> verAuditoria(peticion);
                case "GET mensajes"         -> responder(peticion, 200, bd.mensajes(bd.sistema(), bd.estaciones(null)));
                case "PUT clima/{id}"       -> { if(autorizado(peticion)) guardarClima(peticion, id); }
                case "POST alertas"         -> { if(autorizado(peticion)) crearAlerta(peticion); }
                case "DELETE alertas/{id}"  -> { if(autorizado(peticion)) cancelarAlerta(peticion, id); }
                case "PUT openweather"      -> { if(autorizado(peticion)) estadoOpenWeather(peticion); }
                default -> error(peticion, metodo.equals("GET") ? 404 : 405, "Ruta o método no válido: " + metodo + " " + ruta);
            }
        }catch(SQLException e){
            //LA BD NO RESPONDE (POR EJEMPLO, EL VOLUMEN NO ESTA MONTADO): 503, LA API SIGUE VIVA
            System.err.println("ERROR DE LA BD EN " + metodo + " " + ruta + ": " + e.getMessage());
            error(peticion, 503, "Base de datos no disponible: " + e.getMessage());
        }catch(JSONException | IllegalArgumentException e){
            error(peticion, 400, "Petición no válida: " + e.getMessage());
        }catch(Exception e){
            System.err.println("ERROR INESPERADO EN " + metodo + " " + ruta + ": " + e);
            error(peticion, 500, "Error interno: " + e.getMessage());
        }
    }

    //====================================================================================================================================
    //CONSULTAS

    //GET / : LISTA DE RUTAS, PARA SABER QUE HAY SIN ABRIR EL CODIGO
    public void indice(HttpExchange peticion) throws IOException{
        JSONObject info = new JSONObject();
        info.put("modulo", "API_Central");
        info.put("consultas", new JSONArray(new String[]{
            "GET /api/estado", "GET /api/sistema", "GET /api/estaciones", "GET /api/estaciones/{id}", "GET /api/riegos",
            "GET /api/operarios", "GET /api/clima", "GET /api/alertas", "GET /api/auditoria?desde=N&limite=M", "GET /api/mensajes"}));
        info.put("wm_w", new JSONArray(new String[]{
            "PUT /api/clima/{id}", "POST /api/alertas", "DELETE /api/alertas/{id}", "PUT /api/openweather"}));
        responder(peticion, 200, info);
    }

    //GET /api/estado?desde=N : TODO LO QUE NECESITA EL FRONT EN UNA SOLA PETICION
    //desde: ULTIMO EVENTO DE AUDITORIA QUE YA TIENE LA PAGINA (0 LA PRIMERA VEZ: LOS ULTIMOS 50)
    public void estado(HttpExchange peticion) throws IOException, SQLException{
        Map<String, String> parametros = parametros(peticion.getRequestURI().getRawQuery());
        long desde = numero(parametros.get("desde"), 0);

        JSONObject sistema = bd.sistema();
        JSONArray estaciones = bd.estaciones(null);

        JSONObject estado = new JSONObject();
        estado.put("sistema", sistema);
        estado.put("estaciones", estaciones);
        estado.put("riegos", bd.riegos());
        estado.put("operarios", bd.operarios());
        estado.put("clima", bd.clima(false));
        estado.put("mensajes", bd.mensajes(sistema, estaciones));
        estado.put("auditoria", bd.auditoria(desde, 50));
        responder(peticion, 200, estado);
    }

    public void estacion(HttpExchange peticion, String id) throws IOException, SQLException{
        JSONArray lista = bd.estaciones(id);
        if(lista.isEmpty()){
            error(peticion, 404, "La estación " + id + " no está registrada");
            return;
        }
        responder(peticion, 200, lista.getJSONObject(0));
    }

    public void verAuditoria(HttpExchange peticion) throws IOException, SQLException{
        Map<String, String> parametros = parametros(peticion.getRequestURI().getRawQuery());
        long desde = numero(parametros.get("desde"), 0);
        int limite = (int) Math.max(1, Math.min(500, numero(parametros.get("limite"), 100)));
        responder(peticion, 200, bd.auditoria(desde, limite));
    }

    //====================================================================================================================================
    //NOTIFICACIONES DE WM_W

    //PUT /api/clima/{id} : EL CLIMA DE LA CIUDAD DE UNA ESTACION, CON CADA CONSULTA (CADA 4 SEGUNDOS)
    public void guardarClima(HttpExchange peticion, String id) throws IOException, SQLException{
        JSONObject cuerpo = cuerpo(peticion);
        String ciudad = texto(cuerpo, "ciudad", true);
        Double temperatura = decimal(cuerpo, "temperatura");
        String condicion = texto(cuerpo, "condicion", false);

        bd.guardarClima(id, ciudad, temperatura, condicion);
        bd.latidoWMW();
        responder(peticion, 200, ok("Clima de " + id + " actualizado"));
    }

    //POST /api/alertas : WM_W AVISA DE QUE EN LA CIUDAD DE UNA ESTACION HIELA O LLUEVE
    //201 SI LA ALERTA ES NUEVA, 200 SI YA ESTABA (NO SE AUDITA DOS VECES)
    //WM_Central LEE LA COLUMNA alerta Y ENVIA LA PARADA A LA ESTACION
    public void crearAlerta(HttpExchange peticion) throws IOException, SQLException{
        JSONObject cuerpo = cuerpo(peticion);
        String id = texto(cuerpo, "id_estacion", true);
        String ciudad = texto(cuerpo, "ciudad", true);
        String motivo = texto(cuerpo, "motivo", true).toUpperCase(Locale.ROOT);
        Double temperatura = decimal(cuerpo, "temperatura");
        String condicion = texto(cuerpo, "condicion", false);

        if(!ID_VALIDO.matcher(id).matches()){
            error(peticion, 400, "id_estacion no válido: " + id);
            return;
        }
        if(!ConsultasBD.MOTIVOS.contains(motivo)){
            error(peticion, 400, "motivo tiene que ser BAJO_CERO o LLUVIA");
            return;
        }

        String anterior = bd.activarAlerta(id, ciudad, motivo, temperatura, condicion);
        bd.latidoWMW();

        String detalle = id + " en " + ciudad + ": " + motivo
            + (temperatura == null ? "" : String.format(Locale.ROOT, " (%.1f ºC", temperatura) + (condicion == null ? ")" : ", " + condicion + ")"));
        if(anterior == null){
            auditoria.registrar("WM_W", ip(peticion), "ALERTA_CLIMA", "AVISO", detalle);
            responder(peticion, 201, ok("Alerta de clima activada para " + id));
        }else if(!anterior.equals(motivo)){
            auditoria.registrar("WM_W", ip(peticion), "ALERTA_CLIMA", "AVISO", detalle + " (antes " + anterior + ")");
            responder(peticion, 200, ok("Alerta de clima de " + id + " actualizada"));
        }else{
            responder(peticion, 200, ok("La alerta de clima de " + id + " ya estaba activa"));
        }
    }

    //DELETE /api/alertas/{id} : EL CLIMA VUELVE A SER FAVORABLE. SI NO HABIA ALERTA, NO HACE NADA (200 IGUALMENTE)
    public void cancelarAlerta(HttpExchange peticion, String id) throws IOException, SQLException{
        String[] anterior = bd.cancelarAlerta(id);
        bd.latidoWMW();
        if(anterior != null){
            auditoria.registrar("WM_W", ip(peticion), "FIN_ALERTA_CLIMA", "INFO", id + " en " + anterior[0] + ": fin de " + anterior[1]);
            responder(peticion, 200, ok("Alerta de clima de " + id + " cancelada"));
        }else{
            responder(peticion, 200, ok(id + " no tenía alerta de clima"));
        }
    }

    //PUT /api/openweather : SI WM_W CONSIGUE CONSULTAR OPENWEATHER. SOLO SE AUDITAN LOS CAMBIOS (CAIDA Y RECUPERACION)
    public void estadoOpenWeather(HttpExchange peticion) throws IOException, SQLException{
        JSONObject cuerpo = cuerpo(peticion);
        String estado = texto(cuerpo, "estado", true).toUpperCase(Locale.ROOT);
        String valor;
        if(estado.equals("OK")){
            valor = "OK";
        }else if(estado.equals("ERROR")){
            valor = cuerpo.optString("detalle", "").isBlank() ? "Conexión con OpenWeather no disponible" : cuerpo.getString("detalle").trim();
        }else{
            error(peticion, 400, "estado tiene que ser OK o ERROR");
            return;
        }

        String anterior = bd.guardarSistema("openweather", valor);
        bd.latidoWMW();
        boolean antes_ok = anterior == null || anterior.equals("OK");
        if(!valor.equals("OK") && !valor.equals(anterior)){
            auditoria.registrar("WM_W", ip(peticion), "ERROR_OPENWEATHER", "ERROR", valor);
        }else if(valor.equals("OK") && !antes_ok){
            auditoria.registrar("WM_W", ip(peticion), "OPENWEATHER_RESTAURADO", "INFO", "Vuelve a haber conexión con OpenWeather");
        }
        responder(peticion, 200, ok("Estado de OpenWeather: " + valor));
    }

    //SI HAY CLAVE CONFIGURADA, LAS ESCRITURAS LA TIENEN QUE TRAER EN LA CABECERA X-Clave-WMW
    public boolean autorizado(HttpExchange peticion) throws IOException{
        if(clave == null){
            return true;
        }
        String recibida = peticion.getRequestHeaders().getFirst("X-Clave-WMW");
        if(recibida != null && java.security.MessageDigest.isEqual(recibida.getBytes(StandardCharsets.UTF_8), clave.getBytes(StandardCharsets.UTF_8))){
            return true;
        }
        auditoria.registrar("DESCONOCIDO", ip(peticion), "ACCESO_DENEGADO", "AVISO",
            peticion.getRequestMethod() + " " + peticion.getRequestURI().getPath() + " sin la clave de WM_W");
        error(peticion, 401, "Falta la cabecera X-Clave-WMW o no es correcta");
        return false;
    }

    //====================================================================================================================================
    //AUXILIARES

    public void responder(HttpExchange peticion, int codigo, Object json) throws IOException{
        //CORS: EL FRONT (U OTRA PAGINA) PUEDE LLAMAR A LA API DESDE CUALQUIER ORIGEN
        peticion.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        peticion.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, PUT, POST, DELETE, OPTIONS");
        peticion.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type, X-Clave-WMW");
        //EL ESTADO CAMBIA CADA SEGUNDO: NADIE DEBE GUARDARLO
        peticion.getResponseHeaders().set("Cache-Control", "no-store");

        if(json == null){
            peticion.sendResponseHeaders(codigo, -1);
            peticion.close();
            return;
        }
        byte[] cuerpo = json.toString().getBytes(StandardCharsets.UTF_8);
        peticion.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        peticion.sendResponseHeaders(codigo, cuerpo.length);
        try(OutputStream salida = peticion.getResponseBody()){
            salida.write(cuerpo);
        }
    }

    public void error(HttpExchange peticion, int codigo, String texto) throws IOException{
        responder(peticion, codigo, new JSONObject().put("error", texto));
    }

    public JSONObject ok(String texto){
        return new JSONObject().put("resultado", texto);
    }

    //EL CUERPO DE LA PETICION COMO JSON (UN CUERPO VACIO CUENTA COMO {})
    public JSONObject cuerpo(HttpExchange peticion) throws IOException{
        String texto = new String(peticion.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).trim();
        return texto.isEmpty() ? new JSONObject() : new JSONObject(texto);
    }

    //UN CAMPO DE TEXTO DEL JSON. SI ES OBLIGATORIO Y FALTA, ES UNA PETICION NO VALIDA (400)
    public String texto(JSONObject json, String campo, boolean obligatorio){
        String valor = json.optString(campo, "").trim();
        if(valor.isEmpty()){
            if(obligatorio){
                throw new IllegalArgumentException("falta el campo " + campo);
            }
            return null;
        }
        if(valor.length() > 100){
            throw new IllegalArgumentException("el campo " + campo + " es demasiado largo");
        }
        return valor;
    }

    public Double decimal(JSONObject json, String campo){
        if(!json.has(campo) || json.isNull(campo)){
            return null;
        }
        double valor = json.getDouble(campo);
        if(Double.isNaN(valor) || Double.isInfinite(valor)){
            throw new IllegalArgumentException("el campo " + campo + " no es un número");
        }
        return valor;
    }

    public long numero(String texto, long por_defecto){
        try{
            return texto == null ? por_defecto : Long.parseLong(texto.trim());
        }catch(NumberFormatException e){
            return por_defecto;
        }
    }

    //IP DE QUIEN LLAMA. SI HAY UN PROXY DELANTE (RAILWAY, EL FRONT), LA ORIGINAL VIENE EN X-Forwarded-For
    public String ip(HttpExchange peticion){
        String reenviada = peticion.getRequestHeaders().getFirst("X-Forwarded-For");
        if(reenviada != null && !reenviada.isBlank()){
            return reenviada.split(",")[0].trim();
        }
        return peticion.getRemoteAddress().getAddress().getHostAddress();
    }

    //"a=1&b=dos" -> {a=1, b=dos}
    public Map<String, String> parametros(String texto){
        Map<String, String> mapa = new HashMap<>();
        if(texto == null || texto.isEmpty()){
            return mapa;
        }
        String[] partes;
        for(String par : texto.split("&")){
            partes = par.split("=", 2);
            if(partes.length == 2){
                mapa.put(URLDecoder.decode(partes[0], StandardCharsets.UTF_8), URLDecoder.decode(partes[1], StandardCharsets.UTF_8));
            }
        }
        return mapa;
    }
}
