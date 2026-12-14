package com.watermanagement.weather;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

//WM_W (WEATHER CONTROL OFFICE): DECIDE SI SE PUEDE REGAR SEGUN EL CLIMA DE LA CIUDAD DE CADA ESTACION
//CADA 4 SEGUNDOS CONSULTA OPENWEATHER (Hilo_Clima) Y AVISA A WM_Central A TRAVES DE API_Central
//SI HIELA (TEMPERATURA BAJO 0 ºC) O LLUEVE. CUANDO EL CLIMA VUELVE A SER FAVORABLE, CANCELA LA ALERTA
//EL MENU PERMITE CAMBIAR LAS CIUDADES Y EL API KEY SIN REINICIAR NADA
//
//CONFIGURACION (VARIABLES DE ENTORNO, EN DOCKER VIENEN DEL FICHERO .env):
//  API_CENTRAL_URL       DIRECCION DE API_Central (http://IP:8081). OBLIGATORIA
//  OPENWEATHER_API_KEY   API KEY DE OPENWEATHER. SI NO ESTA, SE LEE DE config/apikey.txt (O SE PONE DESDE EL MENU)
//  API_CENTRAL_CLAVE     CLAVE PARA ESCRIBIR EN API_Central (CABECERA X-Clave-WMW), SI API_Central LA PIDE
//  WM_W_CIUDADES         FICHERO DE CIUDADES (POR DEFECTO config/ciudades.txt)
//  WM_W_INTERVALO        SEGUNDOS ENTRE CONSULTAS (POR DEFECTO 4)
//  OPENWEATHER_URL       ENDPOINT "Current weather data" (POR DEFECTO EL DE OPENWEATHER)
public class WM_W{

    public static final String OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather";

    public static Ciudades ciudades;
    public static ClienteOpenWeather openweather;
    public static Hilo_Clima hilo;
    public static Path fichero_apikey;

    public static void main(String[] args) throws InterruptedException{
        String url_api = entorno("API_CENTRAL_URL", null);
        if(url_api == null){
            System.err.println("FALTA LA VARIABLE API_CENTRAL_URL (http://IP_API_CENTRAL:8081)");
            System.exit(1);
        }
        String ruta_ciudades = entorno("WM_W_CIUDADES", "config/ciudades.txt");
        fichero_apikey = Paths.get(ruta_ciudades).resolveSibling("apikey.txt");
        int intervalo = 4;
        try{
            intervalo = Math.max(1, Integer.parseInt(entorno("WM_W_INTERVALO", "4")));
        }catch(NumberFormatException e){
            System.err.println("WM_W_INTERVALO NO ES UN NUMERO: SE USAN 4 SEGUNDOS");
        }

        String api_key = entorno("OPENWEATHER_API_KEY", null);
        if(api_key == null){
            api_key = leerApiKey();
        }

        ciudades = new Ciudades(ruta_ciudades);
        ciudades.recargarSiCambia();
        openweather = new ClienteOpenWeather(entorno("OPENWEATHER_URL", OPENWEATHER_URL), api_key);
        ClienteAPICentral api = new ClienteAPICentral(url_api, entorno("API_CENTRAL_CLAVE", null));

        System.out.println("=====================================================");
        System.out.println("        WM_W - WEATHER CONTROL OFFICE");
        System.out.println("=====================================================");
        System.out.println("API_Central:   " + api.url_base);
        System.out.println("OPENWEATHER:   " + openweather.url_base);
        System.out.println("API KEY:       " + ocultar(api_key));
        System.out.println("CIUDADES:      " + ciudades.fichero + " " + ciudades.copia());
        System.out.println("CONSULTA CADA: " + intervalo + " s");

        hilo = new Hilo_Clima(ciudades, openweather, api, intervalo);
        hilo.start();

        menu();

        //SIN TERMINAL (docker run SIN -it) EL MENU TERMINA ENSEGUIDA: WM_W SIGUE CONSULTANDO EL CLIMA
        hilo.join();
    }

    //====================================================================================================================================
    //MENU

    public static void menu(){
        Scanner teclado = new Scanner(System.in, StandardCharsets.UTF_8);
        String opcion;
        while(true){
            System.out.println();
            System.out.println("------------------- MENU WM_W -------------------");
            System.out.println(" 1. Ver el clima de las estaciones");
            System.out.println(" 2. Añadir o cambiar la ciudad de una estación");
            System.out.println(" 3. Quitar una estación");
            System.out.println(" 4. Cambiar el API key de OpenWeather");
            System.out.println(" 0. Salir");
            System.out.print("Opción: ");

            if(!teclado.hasNextLine()){
                System.out.println("SIN TERMINAL: WM_W SIGUE FUNCIONANDO SIN MENU (EDITA " + ciudades.fichero + " PARA CAMBIAR CIUDADES)");
                return;
            }
            opcion = teclado.nextLine().trim();
            try{
                switch(opcion){
                    case "1" -> verClima();
                    case "2" -> cambiarCiudad(teclado);
                    case "3" -> quitarEstacion(teclado);
                    case "4" -> cambiarApiKey(teclado);
                    case "0" -> { System.out.println("WM_W TERMINADO"); System.exit(0); }
                    case ""  -> {}
                    default  -> System.out.println("OPCION NO VALIDA");
                }
            }catch(NoSuchElementException e){
                return;
            }
        }
    }

    public static void verClima(){
        Map<String, String> actuales = ciudades.copia();
        if(actuales.isEmpty()){
            System.out.println("NO HAY ESTACIONES. AÑADE UNA CON LA OPCION 2 O EN " + ciudades.fichero);
            return;
        }
        System.out.printf("%-8s %-22s %8s %-14s %-10s %s%n", "ESTACION", "CIUDAD", "TEMP", "TIEMPO", "ALERTA", "HORA");
        Hilo_Clima.Ultimo u;
        for(Map.Entry<String, String> e : actuales.entrySet()){
            u = hilo.ultimos.get(e.getKey());
            if(u == null || !u.ciudad.equals(e.getValue())){
                System.out.printf("%-8s %-22s %8s %-14s %-10s %s%n", e.getKey(), e.getValue(), "-", "(pendiente)", "-", "-");
            }else if(u.clima == null){
                System.out.printf("%-8s %-22s %8s %-14s %-10s %s  %s%n", e.getKey(), u.ciudad, "-", "ERROR", "-",
                    u.hora.format(Hilo_Clima.HORA), u.error);
            }else{
                String motivo = u.clima.motivoAlerta();
                System.out.printf(Locale.ROOT, "%-8s %-22s %6.1fºC %-14s %-10s %s%n", e.getKey(), u.ciudad, u.clima.temperatura,
                    u.clima.condicion, motivo == null ? "NO" : motivo, u.hora.format(Hilo_Clima.HORA));
            }
        }
    }

    public static void cambiarCiudad(Scanner teclado){
        System.out.print("ID de la estación (ej. WS-01): ");
        String id = teclado.nextLine().trim();
        if(!id.matches("[A-Za-z0-9_.-]{1,40}")){
            System.out.println("ID NO VALIDO");
            return;
        }
        System.out.print("Ciudad como la busca OpenWeather (ej. Alicante,ES / Yakutsk,RU / London,GB): ");
        String ciudad = teclado.nextLine().trim();
        if(ciudad.isEmpty() || ciudad.contains("=")){
            System.out.println("CIUDAD NO VALIDA");
            return;
        }
        try{
            String anterior = ciudades.poner(id, ciudad);
            System.out.println(anterior == null ? "ESTACION " + id + " AÑADIDA EN " + ciudad
                                                : "ESTACION " + id + ": " + anterior + " -> " + ciudad);
            System.out.println("SE APLICA EN LA PROXIMA CONSULTA");
        }catch(IOException e){
            System.out.println("NO SE HA PODIDO GUARDAR " + ciudades.fichero + ": " + e.getMessage());
        }
    }

    public static void quitarEstacion(Scanner teclado){
        System.out.print("ID de la estación: ");
        String id = teclado.nextLine().trim();
        try{
            String anterior = ciudades.quitar(id);
            System.out.println(anterior == null ? "NO EXISTE " + id : "ESTACION " + id + " (" + anterior + ") QUITADA. SI TENIA ALERTA, SE CANCELA");
        }catch(IOException e){
            System.out.println("NO SE HA PODIDO GUARDAR " + ciudades.fichero + ": " + e.getMessage());
        }
    }

    public static void cambiarApiKey(Scanner teclado){
        System.out.print("Nuevo API key de OpenWeather: ");
        String api_key = teclado.nextLine().trim();
        if(api_key.isEmpty()){
            System.out.println("API KEY VACIO: NO SE CAMBIA");
            return;
        }
        openweather.api_key = api_key;
        try{
            Files.createDirectories(fichero_apikey.toAbsolutePath().getParent());
            Files.writeString(fichero_apikey, api_key + System.lineSeparator(), StandardCharsets.UTF_8);
            System.out.println("API KEY CAMBIADO (" + ocultar(api_key) + ") Y GUARDADO EN " + fichero_apikey);
        }catch(IOException e){
            System.out.println("API KEY CAMBIADO SOLO HASTA QUE SE CIERRE WM_W (NO SE PUDO GUARDAR: " + e.getMessage() + ")");
        }
    }

    //====================================================================================================================================
    //AUXILIARES

    public static String leerApiKey(){
        try{
            if(Files.exists(fichero_apikey)){
                String texto = Files.readString(fichero_apikey, StandardCharsets.UTF_8).trim();
                return texto.isEmpty() ? null : texto;
            }
        }catch(IOException e){
            System.err.println("NO SE PUEDE LEER " + fichero_apikey + ": " + e.getMessage());
        }
        return null;
    }

    //EL API KEY NO SE ENSEÑA ENTERO EN PANTALLA
    public static String ocultar(String api_key){
        if(api_key == null){
            return "(NO CONFIGURADO: OPCION 4 DEL MENU)";
        }
        return api_key.length() <= 4 ? "****" : api_key.substring(0, 4) + "****";
    }

    public static String entorno(String nombre, String por_defecto){
        String valor = System.getenv(nombre);
        return (valor == null || valor.isBlank()) ? por_defecto : valor.trim();
    }
}
