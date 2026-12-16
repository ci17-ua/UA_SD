package com.watermanagement.ws.monitor;

import java.io.*;
import java.net.URI;
import java.net.http.*;
import java.security.KeyStore;
import java.security.cert.*;
import java.time.Duration;
import javax.net.ssl.*;

//CLIENTE HTTPS DEL MONITOR CONTRA WM_Registry (HttpClient DEL JDK)
//SOLO CONFIA EN EL CERTIFICADO DE LA NUBE (servidor.crt): SI ALGUIEN SE HACE PASAR POR EL REGISTRY CON OTRO CERTIFICADO,
//LA CONEXION FALLA. ADEMAS JAVA COMPRUEBA QUE LA DIRECCION A LA QUE SE CONECTA ESTA EN EL CERTIFICADO (SAN)
//  POST   /api/estaciones             {"id", "ubicacion"}        -> 201 {"id", "secreto", "token", "caduca"}
//  POST   /api/estaciones/{id}/token  (Authorization: Bearer)    -> 200 {"token", "caduca"}
//  GET    /api/estaciones/{id}        (Authorization: Bearer)    -> 200 {"id", "ubicacion", "fecha_alta", "token_caduca"}
//  DELETE /api/estaciones/{id}        (Authorization: Bearer)    -> 204
//SI EL REGISTRY NO RESPONDE, LOS METODOS LANZAN IOException: QUIEN LLAMA MUESTRA "WM_REGISTRY NO RESPONDE" Y LO REINTENTA
public class ClienteRegistry{

    public static final Duration MAX_ESPERA = Duration.ofSeconds(5);

    public String url;          //https://<IP>:8443/api/estaciones
    public HttpClient cliente;

    //RESPUESTA DEL REGISTRY: CODIGO HTTP Y CUERPO JSON
    public static class Respuesta{
        public int codigo;
        public String cuerpo;

        public Respuesta(int codigo, String cuerpo){
            this.codigo = codigo;
            this.cuerpo = cuerpo;
        }

        public String campo(String nombre){
            return Json.campo(cuerpo, nombre);
        }

        //EL MENSAJE DE ERROR DEL REGISTRY ({"error": "..."}), O EL CODIGO SI NO LO HAY
        public String error(){
            String error = Json.campo(cuerpo, "error");
            if(error == null){
                return "HTTP " + codigo;
            }
            return error + " (HTTP " + codigo + ")";
        }
    }

    //direccion: https://<IP>:8443 (LO QUE VA EN WM_REGISTRY_URL)
    //certificado: EL FICHERO servidor.crt (PEM)
    public ClienteRegistry(String direccion, String certificado) throws Exception{
        String base = direccion.trim();
        while(base.endsWith("/")){
            base = base.substring(0, base.length() - 1);
        }
        this.url = base + "/api/estaciones";

        //ALMACEN DE CONFIANZA CON UN UNICO CERTIFICADO: EL DE LA NUBE (NI SIQUIERA LOS DE LAS AUTORIDADES DE INTERNET)
        X509Certificate cert;
        try(InputStream entrada = new FileInputStream(certificado)){
            cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(entrada);
        }
        KeyStore confianza = KeyStore.getInstance(KeyStore.getDefaultType());
        confianza.load(null, null);
        confianza.setCertificateEntry("watermanagement", cert);

        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(confianza);
        SSLContext ssl = SSLContext.getInstance("TLS");
        ssl.init(null, tmf.getTrustManagers(), null);

        cliente = HttpClient.newBuilder().sslContext(ssl).connectTimeout(MAX_ESPERA).build();
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //OPERACIONES

    public Respuesta alta(String id, String ubicacion) throws IOException{
        HttpRequest peticion = HttpRequest.newBuilder(URI.create(url))
                                          .timeout(MAX_ESPERA)
                                          .header("Content-Type", "application/json")
                                          .POST(HttpRequest.BodyPublishers.ofString(Json.objeto("id", id, "ubicacion", ubicacion)))
                                          .build();
        return enviar(peticion);
    }

    public Respuesta token(String id, String secreto) throws IOException{
        return enviar(conSecreto(url + "/" + id + "/token", secreto).POST(HttpRequest.BodyPublishers.noBody()).build());
    }

    public Respuesta consulta(String id, String secreto) throws IOException{
        return enviar(conSecreto(url + "/" + id, secreto).GET().build());
    }

    public Respuesta baja(String id, String secreto) throws IOException{
        return enviar(conSecreto(url + "/" + id, secreto).DELETE().build());
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //AUXILIARES

    //PETICION CON LA CABECERA Authorization: Bearer <secreto>
    public HttpRequest.Builder conSecreto(String direccion, String secreto){
        return HttpRequest.newBuilder(URI.create(direccion))
                          .timeout(MAX_ESPERA)
                          .header("Authorization", "Bearer " + secreto);
    }

    //UN FALLO DE RED, DE TLS (CERTIFICADO QUE NO ES EL NUESTRO) O UN TIEMPO AGOTADO LLEGAN COMO IOException
    public Respuesta enviar(HttpRequest peticion) throws IOException{
        try{
            HttpResponse<String> respuesta = cliente.send(peticion, HttpResponse.BodyHandlers.ofString());
            return new Respuesta(respuesta.statusCode(), respuesta.body());
        }catch(InterruptedException e){
            Thread.currentThread().interrupt();
            throw new IOException("INTERRUMPIDO", e);
        }
    }
}
