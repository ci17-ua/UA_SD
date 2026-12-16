package com.watermanagement.registry;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.Executors;
import javax.net.ssl.SSLContext;

import com.sun.net.httpserver.*;

import com.watermanagement.registry.auditoria.Auditoria;
import com.watermanagement.registry.db.ConsultasRegistry;
import com.watermanagement.registry.db.EsquemaBD;

//SERVIDOR HTTPS DEL REGISTRY (HttpsServer DEL JDK). TODAS LAS RESPUESTAS SON JSON; LOS ERRORES, {"error": "texto"}
//  POST   /api/estaciones             {"id", "ubicacion"}       -> 201 {"id", "secreto", "token", "caduca"}   400, 409
//  POST   /api/estaciones/{id}/token  (Authorization: Bearer)   -> 200 {"token", "caduca"}                    401, 404
//  GET    /api/estaciones/{id}        (Authorization: Bearer)   -> 200 {"id", "ubicacion", "fecha_alta", "token_caduca"}   401, 404
//  DELETE /api/estaciones/{id}        (Authorization: Bearer)   -> 204                                        401, 404
//SALVO EL ALTA, TODAS LAS RUTAS EXIGEN LA CABECERA "Authorization: Bearer <secreto>" CON EL SECRETO QUE SE ENTREGO EN EL ALTA
//SI LA BD NO RESPONDE: 503 (EL REGISTRY SIGUE VIVO Y LO VUELVE A INTENTAR EN LA SIGUIENTE PETICION)
//CADA OPERACION QUEDA EN LA AUDITORIA CON LA IP DEL CLIENTE
public class ServidorRegistry{

    public static final String RUTA = "/api/estaciones";

    public ConsultasRegistry bd;
    public long minutos_token;          //CUANTO DURA UN TOKEN
    public SecureRandom aleatorio;      //GENERADOR DE NUMEROS ALEATORIOS PARA CRIPTOGRAFIA (Random NO VALE: SE PUEDE PREDECIR)

    public ServidorRegistry(ConsultasRegistry bd, long minutos_token){
        this.bd = bd;
        this.minutos_token = minutos_token;
        this.aleatorio = new SecureRandom();
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //ARRANQUE: HTTPS CON EL CERTIFICADO DEL ALMACEN PKCS12 (EL MISMO QUE USARA EL SOCKET DE CENTRAL EN LA CAPA 6)
    //CADA PETICION SE ATIENDE EN SU PROPIO HILO VIRTUAL: VARIOS MONITORS Y POSTMAN A LA VEZ
    public void arrancar(int puerto, SSLContext ssl) throws IOException{
        HttpsServer servidor = HttpsServer.create(new InetSocketAddress(puerto), 0);
        servidor.setHttpsConfigurator(new HttpsConfigurator(ssl));
        servidor.createContext(RUTA, this::atender);
        servidor.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        servidor.start();
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //REPARTE CADA PETICION SEGUN EL METODO Y LA RUTA
    public void atender(HttpExchange peticion){
        String ip = peticion.getRemoteAddress().getAddress().getHostAddress();
        String metodo = peticion.getRequestMethod();

        try{
            //LO QUE VA DESPUES DE /api/estaciones, SIN BARRAS SOBRANTES: "", "WS-01" O "WS-01/token"
            String resto = peticion.getRequestURI().getPath().substring(RUTA.length());
            while(resto.startsWith("/")){
                resto = resto.substring(1);
            }
            while(resto.endsWith("/")){
                resto = resto.substring(0, resto.length() - 1);
            }
            String[] partes = resto.isEmpty() ? new String[0] : resto.split("/");

            if(partes.length == 0){
                if(metodo.equals("POST")){
                    alta(peticion, ip);
                }else{
                    metodoNoPermitido(peticion, "POST");
                }
            }else if(partes.length == 1){
                switch(metodo){
                    case "GET":    consulta(peticion, ip, partes[0]); break;
                    case "DELETE": baja(peticion, ip, partes[0]);     break;
                    default:       metodoNoPermitido(peticion, "GET, DELETE");
                }
            }else if(partes.length == 2 && partes[1].equals("token")){
                if(metodo.equals("POST")){
                    token(peticion, ip, partes[0]);
                }else{
                    metodoNoPermitido(peticion, "POST");
                }
            }else{
                responder(peticion, 404, Json.objeto("error", "Ruta no encontrada"));
            }

        }catch(SQLException e){
            System.err.println("ERROR DE LA BBDD EN " + metodo + " " + peticion.getRequestURI() + ": " + e.getMessage());
            responderSinFallar(peticion, 503, Json.objeto("error", "Base de datos no disponible"));
        }catch(Exception e){
            System.err.println("ERROR EN " + metodo + " " + peticion.getRequestURI() + ": " + e.toString());
            responderSinFallar(peticion, 500, Json.objeto("error", "Error interno del Registry"));
        }finally{
            peticion.close();
        }
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //POST /api/estaciones {"id", "ubicacion"}: ALTA DE UNA ESTACION
    //SE ENTREGAN EL SECRETO (PERMANENTE: SOLO SE DA AQUI, UNA VEZ) Y UN PRIMER TOKEN
    public void alta(HttpExchange peticion, String ip) throws IOException, SQLException{
        String cuerpo = leerCuerpo(peticion);
        String id = Json.campo(cuerpo, "id");
        String ubicacion = Json.campo(cuerpo, "ubicacion");

        String error = validarId(id);
        if(error == null){
            error = validarTexto(ubicacion, "ubicacion", 100);
        }
        if(error != null){
            Auditoria.registrar(id != null ? id : "DESCONOCIDO", ip, "ALTA_KO", Auditoria.AVISO, error);
            responder(peticion, 400, Json.objeto("error", error));
            return;
        }
        id = id.trim();
        ubicacion = ubicacion.trim();

        String secreto = aleatorio();
        String token = aleatorio();
        String emitido = EsquemaBD.ahora();
        String caduca = caducidad();

        if(!bd.alta(id, ubicacion, sha256(secreto), sha256(token), emitido, caduca)){
            System.out.println("ALTA RECHAZADA: LA ESTACION " + id + " YA ESTA REGISTRADA (" + ip + ")");
            Auditoria.registrar(id, ip, "ALTA_KO", Auditoria.AVISO, "YA_REGISTRADA");
            responder(peticion, 409, Json.objeto("error", "La estacion " + id + " ya esta registrada"));
            return;
        }

        System.out.println("ALTA DE LA ESTACION " + id + " EN " + ubicacion + " (" + ip + "): TOKEN HASTA " + caduca);
        Auditoria.registrar(id, ip, "ALTA", Auditoria.INFO, ubicacion);
        responder(peticion, 201, Json.objeto("id", id, "secreto", secreto, "token", token, "caduca", caduca));
    }

    //POST /api/estaciones/{id}/token: TOKEN NUEVO (EL ANTERIOR DEJA DE VALER)
    public void token(HttpExchange peticion, String ip, String id) throws IOException, SQLException{
        if(!autorizado(peticion, ip, id, "TOKEN")){
            return;
        }

        String token = aleatorio();
        String caduca = caducidad();
        bd.nuevoToken(id, sha256(token), EsquemaBD.ahora(), caduca);

        System.out.println("TOKEN NUEVO PARA " + id + " (" + ip + "): HASTA " + caduca);
        Auditoria.registrar(id, ip, "TOKEN_EMITIDO", Auditoria.INFO, "CADUCA " + caduca);
        responder(peticion, 200, Json.objeto("token", token, "caduca", caduca));
    }

    //GET /api/estaciones/{id}: CONSULTA (NUNCA SE DEVUELVE EL TOKEN: SOLO HASTA CUANDO VALE)
    public void consulta(HttpExchange peticion, String ip, String id) throws IOException, SQLException{
        if(!autorizado(peticion, ip, id, "CONSULTA")){
            return;
        }

        String[] datos = bd.consulta(id);
        if(datos == null){
            responder(peticion, 404, Json.objeto("error", "La estacion " + id + " no esta registrada"));
            return;
        }
        responder(peticion, 200, Json.objeto("id", id, "ubicacion", datos[0], "fecha_alta", datos[1], "token_caduca", datos[2]));
    }

    //DELETE /api/estaciones/{id}: BAJA. CENTRAL SE ENTERA AL MIRAR LA BD Y DESCONECTA LA ESTACION (CAPA 5, PARTE DE CENTRAL)
    public void baja(HttpExchange peticion, String ip, String id) throws IOException, SQLException{
        if(!autorizado(peticion, ip, id, "BAJA")){
            return;
        }

        if(!bd.baja(id)){
            responder(peticion, 404, Json.objeto("error", "La estacion " + id + " no esta registrada"));
            return;
        }

        System.out.println("BAJA DE LA ESTACION " + id + " (" + ip + ")");
        Auditoria.registrar(id, ip, "BAJA", Auditoria.AVISO, null);
        responder(peticion, 204, null);
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //CREDENCIALES

    //COMPRUEBA "Authorization: Bearer <secreto>" CONTRA EL SHA-256 GUARDADO. SI NO VALE, RESPONDE 404 O 401 Y DEVUELVE FALSE
    //MessageDigest.isEqual COMPARA SIEMPRE ENTERO (TARDA LO MISMO ACIERTE O FALLE): ASI NO SE PUEDE ADIVINAR EL HASH POR LO QUE TARDA
    public boolean autorizado(HttpExchange peticion, String ip, String id, String operacion) throws IOException, SQLException{
        String guardado = bd.secretoHash(id);
        if(guardado == null){
            responder(peticion, 404, Json.objeto("error", "La estacion " + id + " no esta registrada"));
            return false;
        }

        String cabecera = peticion.getRequestHeaders().getFirst("Authorization");
        String secreto = null;
        if(cabecera != null && cabecera.startsWith("Bearer ")){
            secreto = cabecera.substring("Bearer ".length()).trim();
        }

        if(secreto == null || secreto.isEmpty()
           || !MessageDigest.isEqual(sha256(secreto).getBytes(StandardCharsets.US_ASCII), guardado.getBytes(StandardCharsets.US_ASCII))){
            System.out.println("CREDENCIALES INCORRECTAS PARA " + id + " (" + operacion + ", " + ip + ")");
            Auditoria.registrar(id, ip, "CREDENCIALES_KO", Auditoria.AVISO, operacion + (secreto == null ? ": SIN CABECERA Authorization" : ": SECRETO INCORRECTO"));
            peticion.getResponseHeaders().set("WWW-Authenticate", "Bearer");
            responder(peticion, 401, Json.objeto("error", "Credenciales incorrectas"));
            return false;
        }
        return true;
    }

    //32 BYTES ALEATORIOS (256 BITS) EN BASE64 URL SIN RELLENO: 43 CARACTERES QUE SE PUEDEN PONER EN UNA CABECERA O EN UNA TRAMA
    public String aleatorio(){
        byte[] bytes = new byte[32];
        aleatorio.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    //SHA-256 EN HEXADECIMAL: LO QUE SE GUARDA EN LA BD EN LUGAR DEL SECRETO Y DEL TOKEN
    //(LA MISMA FUNCION QUE USARA CENTRAL PARA COMPROBAR EL TOKEN DE AUTENTICAR)
    public static String sha256(String texto){
        try{
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(texto.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        }catch(NoSuchAlgorithmException e){
            throw new IllegalStateException("SHA-256 NO DISPONIBLE", e);
        }
    }

    //CUANDO CADUCA UN TOKEN QUE SE EMITE AHORA
    public String caducidad(){
        return EsquemaBD.FORMATO.format(Instant.now().plus(minutos_token, ChronoUnit.MINUTES));
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //VALIDACIONES: EL ID Y LA UBICACION VIAJAN DESPUES EN TRAMAS SEPARADAS POR #, ASI QUE NO PUEDEN LLEVAR #

    //NULL SI EL ID ES VALIDO, O EL TEXTO DEL ERROR
    public static String validarId(String id){
        if(id == null || id.isBlank()){
            return "Falta el campo id";
        }
        if(!id.trim().matches("[A-Za-z0-9_-]{1,32}")){
            return "El id solo puede tener letras, numeros, - y _ (como mucho 32)";
        }
        return null;
    }

    public static String validarTexto(String texto, String campo, int maximo){
        if(texto == null || texto.isBlank()){
            return "Falta el campo " + campo;
        }
        if(texto.contains("#")){
            return "El campo " + campo + " no puede contener #";
        }
        if(texto.trim().length() > maximo){
            return "El campo " + campo + " es demasiado largo (como mucho " + maximo + ")";
        }
        return null;
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //AUXILIARES HTTP

    public static String leerCuerpo(HttpExchange peticion) throws IOException{
        try(InputStream entrada = peticion.getRequestBody()){
            return new String(entrada.readNBytes(16 * 1024), StandardCharsets.UTF_8);
        }
    }

    //cuerpo NULL: RESPUESTA SIN CUERPO (204)
    public static void responder(HttpExchange peticion, int codigo, String cuerpo) throws IOException{
        if(cuerpo == null){
            peticion.sendResponseHeaders(codigo, -1);
            return;
        }
        byte[] bytes = cuerpo.getBytes(StandardCharsets.UTF_8);
        peticion.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        peticion.sendResponseHeaders(codigo, bytes.length);
        try(OutputStream salida = peticion.getResponseBody()){
            salida.write(bytes);
        }
    }

    //PARA LOS ERRORES: SI YA SE HABIA EMPEZADO A RESPONDER, NO SE PUEDE MANDAR OTRA RESPUESTA (SE IGNORA)
    public static void responderSinFallar(HttpExchange peticion, int codigo, String cuerpo){
        try{
            responder(peticion, codigo, cuerpo);
        }catch(IOException | IllegalStateException e){
            //YA SE HABIA RESPONDIDO
        }
    }

    public static void metodoNoPermitido(HttpExchange peticion, String permitidos) throws IOException{
        peticion.getResponseHeaders().set("Allow", permitidos);
        responder(peticion, 405, Json.objeto("error", "Metodo no permitido (se admite " + permitidos + ")"));
    }
}
