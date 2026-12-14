package com.watermanagement.weather;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.json.JSONObject;

//LAS NOTIFICACIONES DE WM_W A API_Central (docs/API_Central.md):
//  PUT    /api/clima/{id}      EL CLIMA DE CADA CONSULTA (TAMBIEN SIRVE DE LATIDO DE WM_W)
//  POST   /api/alertas         HIELA O LLUEVE: LA ESTACION NO PUEDE REGAR
//  DELETE /api/alertas/{id}    EL CLIMA VUELVE A SER FAVORABLE
//  PUT    /api/openweather     SI OPENWEATHER RESPONDE O NO
//CADA METODO DEVUELVE TRUE SI API_Central HA RESPONDIDO 2xx; SI NO, LANZA ErrorAPI CON EL MOTIVO
public class ClienteAPICentral{

    public static class ErrorAPI extends Exception{
        public ErrorAPI(String mensaje){
            super(mensaje);
        }
    }

    public String url_base;   //http://IP:8081 (SIN / AL FINAL)
    public String clave;      //CABECERA X-Clave-WMW (NULL SI API_Central NO LA PIDE)
    public HttpClient http;

    public ClienteAPICentral(String url_base, String clave){
        this.url_base = url_base.replaceAll("/+$", "");
        this.clave = clave;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    }

    public void enviarClima(String id, String ciudad, ClienteOpenWeather.Clima clima) throws ErrorAPI{
        JSONObject cuerpo = new JSONObject();
        cuerpo.put("ciudad", ciudad);
        cuerpo.put("temperatura", clima.temperatura);
        cuerpo.put("condicion", clima.condicion);
        enviar("PUT", "/api/clima/" + codificar(id), cuerpo);
    }

    public void enviarAlerta(String id, String ciudad, String motivo, ClienteOpenWeather.Clima clima) throws ErrorAPI{
        JSONObject cuerpo = new JSONObject();
        cuerpo.put("id_estacion", id);
        cuerpo.put("ciudad", ciudad);
        cuerpo.put("motivo", motivo);
        cuerpo.put("temperatura", clima.temperatura);
        cuerpo.put("condicion", clima.condicion);
        enviar("POST", "/api/alertas", cuerpo);
    }

    public void cancelarAlerta(String id) throws ErrorAPI{
        enviar("DELETE", "/api/alertas/" + codificar(id), null);
    }

    //error == null: OPENWEATHER RESPONDE
    public void enviarEstadoOpenWeather(String error) throws ErrorAPI{
        JSONObject cuerpo = new JSONObject();
        cuerpo.put("estado", error == null ? "OK" : "ERROR");
        if(error != null){
            cuerpo.put("detalle", error);
        }
        enviar("PUT", "/api/openweather", cuerpo);
    }

    public void enviar(String metodo, String ruta, JSONObject cuerpo) throws ErrorAPI{
        HttpRequest.Builder peticion = HttpRequest.newBuilder(URI.create(url_base + ruta))
            .timeout(Duration.ofSeconds(3))
            .header("Content-Type", "application/json")
            .method(metodo, cuerpo == null ? HttpRequest.BodyPublishers.noBody()
                                           : HttpRequest.BodyPublishers.ofString(cuerpo.toString(), StandardCharsets.UTF_8));
        if(clave != null){
            peticion.header("X-Clave-WMW", clave);
        }

        HttpResponse<String> respuesta;
        try{
            respuesta = http.send(peticion.build(), HttpResponse.BodyHandlers.ofString());
        }catch(IOException e){
            throw new ErrorAPI("Imposible conectar con API_Central (" + url_base + ")");
        }catch(InterruptedException e){
            Thread.currentThread().interrupt();
            throw new ErrorAPI("Envío interrumpido");
        }
        if(respuesta.statusCode() / 100 != 2){
            String detalle = respuesta.body();
            try{
                detalle = new JSONObject(detalle).optString("error", detalle);
            }catch(Exception e){
                //NO ERA JSON: SE ENSEÑA TAL CUAL
            }
            throw new ErrorAPI("API_Central ha respondido " + respuesta.statusCode() + " a " + metodo + " " + ruta + ": " + detalle);
        }
    }

    public static String codificar(String texto){
        return URLEncoder.encode(texto, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
