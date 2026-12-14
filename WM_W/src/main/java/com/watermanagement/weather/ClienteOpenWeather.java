package com.watermanagement.weather;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

//CONSULTA EL CLIMA ACTUAL DE UNA CIUDAD EN OPENWEATHER (ENDPOINT "Current weather data"):
//  GET https://api.openweathermap.org/data/2.5/weather?q=Alicante,ES&appid=API_KEY&units=metric
//DE LA RESPUESTA SE USAN main.temp (ºC, POR units=metric) Y weather[].id / weather[].main (EL TIEMPO QUE HACE)
public class ClienteOpenWeather{

    //RESULTADO DE UNA CONSULTA
    public static class Clima{
        public double temperatura;
        public String condicion;     //weather[0].main: Clear, Clouds, Rain, Snow...
        public boolean precipitacion; //LLUEVE, LLOVIZNA, HAY TORMENTA O NIEVA

        //EL MOTIVO DE LA ALERTA, O NULL SI SE PUEDE REGAR. SI HIELA Y LLUEVE A LA VEZ, MANDA BAJO_CERO
        public String motivoAlerta(){
            if(temperatura < 0){
                return "BAJO_CERO";
            }
            return precipitacion ? "LLUVIA" : null;
        }
    }

    //ERROR AL CONSULTAR. de_ciudad = TRUE SI EL PROBLEMA ES SOLO DE ESA CIUDAD (NO EXISTE), FALSE SI ES DE OPENWEATHER
    public static class ErrorOpenWeather extends Exception{
        public boolean de_ciudad;
        public ErrorOpenWeather(String mensaje, boolean de_ciudad){
            super(mensaje);
            this.de_ciudad = de_ciudad;
        }
    }

    public String url_base;
    public volatile String api_key;   //volatile: SE PUEDE CAMBIAR DESDE EL MENU MIENTRAS EL HILO CONSULTA
    public HttpClient http;

    public ClienteOpenWeather(String url_base, String api_key){
        this.url_base = url_base;
        this.api_key = api_key;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    }

    public Clima consultar(String ciudad) throws ErrorOpenWeather{
        if(api_key == null || api_key.isBlank()){
            throw new ErrorOpenWeather("Falta el API key de OpenWeather (OPENWEATHER_API_KEY o el menú)", false);
        }

        String url = url_base + "?q=" + URLEncoder.encode(ciudad, StandardCharsets.UTF_8)
                   + "&appid=" + URLEncoder.encode(api_key, StandardCharsets.UTF_8) + "&units=metric";
        HttpRequest peticion = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3)).GET().build();

        HttpResponse<String> respuesta;
        try{
            respuesta = http.send(peticion, HttpResponse.BodyHandlers.ofString());
        }catch(IOException e){
            throw new ErrorOpenWeather("Conexión con OpenWeather no disponible", false);
        }catch(InterruptedException e){
            Thread.currentThread().interrupt();
            throw new ErrorOpenWeather("Consulta interrumpida", false);
        }

        switch(respuesta.statusCode()){
            case 200: break;
            case 401: throw new ErrorOpenWeather("API key de OpenWeather no válido", false);
            case 404: throw new ErrorOpenWeather("Ciudad no encontrada en OpenWeather: " + ciudad, true);
            case 429: throw new ErrorOpenWeather("Demasiadas consultas a OpenWeather (límite del plan gratuito)", false);
            default:  throw new ErrorOpenWeather("OpenWeather ha respondido " + respuesta.statusCode(), false);
        }

        try{
            JSONObject json = new JSONObject(respuesta.body());
            Clima clima = new Clima();
            clima.temperatura = json.getJSONObject("main").getDouble("temp");

            //CODIGOS DE weather[].id DE OPENWEATHER: 2xx TORMENTA, 3xx LLOVIZNA, 5xx LLUVIA, 6xx NIEVE
            JSONArray tiempo = json.optJSONArray("weather");
            clima.condicion = "Desconocida";
            if(tiempo != null && !tiempo.isEmpty()){
                clima.condicion = tiempo.getJSONObject(0).optString("main", "Desconocida");
                int codigo;
                for(int i = 0; i < tiempo.length(); i++){
                    codigo = tiempo.getJSONObject(i).optInt("id", 800);
                    if(codigo >= 200 && codigo < 700){
                        clima.precipitacion = true;
                    }
                }
            }
            return clima;
        }catch(JSONException e){
            throw new ErrorOpenWeather("Respuesta de OpenWeather no comprensible", false);
        }
    }
}
