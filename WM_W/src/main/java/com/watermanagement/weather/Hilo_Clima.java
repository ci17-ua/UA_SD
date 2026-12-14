package com.watermanagement.weather;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

//HILO QUE CADA intervalo SEGUNDOS (4 POR DEFECTO):
//  1. VUELVE A LEER config/ciudades.txt SI HA CAMBIADO
//  2. CONSULTA EN OPENWEATHER CADA CIUDAD DISTINTA (UNA SOLA VEZ AUNQUE TENGA VARIAS ESTACIONES)
//  3. ENVIA A API_Central EL ESTADO DE OPENWEATHER Y EL CLIMA DE CADA ESTACION
//  4. SI UNA ESTACION PASA A TENER ALERTA (BAJO CERO O LLUVIA), LA NOTIFICA (POST /api/alertas);
//     SI DEJA DE TENERLA, NOTIFICA LA CANCELACION (DELETE /api/alertas/{id})
//SOLO SE NOTIFICAN LOS CAMBIOS. CADA 15 CICLOS (1 MINUTO) SE VUELVEN A ENVIAR TODAS LAS ALERTAS POR SI API_Central
//O SU BD SE HAN REINICIADO ENTRE MEDIAS (API_Central NO AUDITA DOS VECES LA MISMA ALERTA)
//SI OPENWEATHER O API_Central FALLAN, SE AVISA UNA VEZ Y SE SIGUE INTENTANDO EN EL SIGUIENTE CICLO
public class Hilo_Clima extends Thread{

    public static final int CICLOS_RESINCRONIZAR = 15;
    public static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("HH:mm:ss");

    //LO ULTIMO QUE SE SABE DE CADA ESTACION (LO ENSEÑA LA OPCION 1 DEL MENU)
    public static class Ultimo{
        public String ciudad;
        public ClienteOpenWeather.Clima clima;   //NULL SI LA ULTIMA CONSULTA FALLO
        public String error;
        public LocalTime hora;
    }

    public Ciudades ciudades;
    public ClienteOpenWeather openweather;
    public ClienteAPICentral api;
    public int intervalo;

    //ALERTA QUE API_Central YA TIENE DE CADA ESTACION: EL MOTIVO, O "" SI SABE QUE NO HAY ALERTA. SIN ENTRADA: NO SE SABE
    public Map<String, String> alertas_enviadas = new HashMap<>();
    public Map<String, Ultimo> ultimos = new ConcurrentHashMap<>();
    public String error_openweather = null;   //PARA AVISAR SOLO CUANDO CAMBIA
    public String error_api = null;
    public long ciclos = 0;
    public boolean reenviar_todo = false;     //TRAS UNA CAIDA DE API_Central SE VUELVE A ENVIAR TODO EN EL SIGUIENTE CICLO

    public Hilo_Clima(Ciudades ciudades, ClienteOpenWeather openweather, ClienteAPICentral api, int intervalo){
        super("Hilo_Clima");
        setDaemon(true);
        this.ciudades = ciudades;
        this.openweather = openweather;
        this.api = api;
        this.intervalo = intervalo;
    }

    @Override
    public void run(){
        long inicio, espera;
        while(!isInterrupted()){
            inicio = System.currentTimeMillis();
            try{
                ciclo();
            }catch(Exception e){
                //NADA PUEDE PARAR EL HILO: SE ENSEÑA Y SE SIGUE EN EL SIGUIENTE CICLO
                aviso("ERROR INESPERADO: " + e);
            }
            espera = intervalo * 1000L - (System.currentTimeMillis() - inicio);
            try{
                Thread.sleep(Math.max(espera, 200));
            }catch(InterruptedException e){
                return;
            }
        }
    }

    public void ciclo(){
        ciclos++;
        if(ciudades.recargarSiCambia() && ciclos > 1){
            aviso("CIUDADES RECARGADAS DE " + ciudades.fichero + ": " + ciudades.copia());
        }
        boolean reenviar = reenviar_todo || ciclos % CICLOS_RESINCRONIZAR == 0;

        Map<String, String> actuales = ciudades.copia();

        try{
            //ESTACIONES QUE SE HAN QUITADO DEL FICHERO: SI TENIAN ALERTA, SE CANCELA PARA QUE NO SE QUEDEN PARADAS
            for(String id : new ArrayList<>(alertas_enviadas.keySet())){
                if(!actuales.containsKey(id)){
                    if(!alertas_enviadas.get(id).isEmpty()){
                        api.cancelarAlerta(id);
                        aviso("ESTACION " + id + " QUITADA: SE CANCELA SU ALERTA");
                    }
                    alertas_enviadas.remove(id);
                }
            }
            ultimos.keySet().retainAll(actuales.keySet());

            //CONSULTA DE CADA CIUDAD DISTINTA
            Map<String, ClienteOpenWeather.Clima> climas = new HashMap<>();
            Map<String, String> errores = new HashMap<>();
            String error_general = null;
            for(String ciudad : new TreeSet<>(actuales.values())){
                if(error_general != null){
                    errores.put(ciudad, error_general);   //OPENWEATHER NO RESPONDE: NO SE PIERDE TIEMPO CON LAS DEMAS
                    continue;
                }
                try{
                    climas.put(ciudad, openweather.consultar(ciudad));
                }catch(ClienteOpenWeather.ErrorOpenWeather e){
                    errores.put(ciudad, e.getMessage());
                    if(!e.de_ciudad){
                        error_general = e.getMessage();
                    }
                }
            }

            //ESTADO DE OPENWEATHER: EL ERROR GENERAL, O EL DE LA PRIMERA CIUDAD QUE NO EXISTE, O NULL SI TODO BIEN
            String estado = error_general != null ? error_general : (errores.isEmpty() ? null : errores.values().iterator().next());
            if(!Objects.equals(estado, error_openweather)){
                aviso(estado == null ? "OPENWEATHER RESPONDE CORRECTAMENTE" : "OPENWEATHER: " + estado);
                error_openweather = estado;
            }
            api.enviarEstadoOpenWeather(estado);   //TAMBIEN ES EL LATIDO DE WM_W AUNQUE NO HAYA ESTACIONES

            //CLIMA Y ALERTA DE CADA ESTACION
            for(Map.Entry<String, String> e : actuales.entrySet()){
                procesarEstacion(e.getKey(), e.getValue(), climas.get(e.getValue()), errores.get(e.getValue()), reenviar);
            }

            reenviar_todo = false;
            if(error_api != null){
                aviso("CONEXION CON API_Central RESTABLECIDA");
                error_api = null;
            }
        }catch(ClienteAPICentral.ErrorAPI e){
            //API_Central NO RESPONDE: NO SE SABE QUE ALERTAS LE HAN LLEGADO, SE VOLVERAN A ENVIAR TODAS
            reenviar_todo = true;
            if(!e.getMessage().equals(error_api)){
                aviso(e.getMessage());
                error_api = e.getMessage();
            }
        }
    }

    //reenviar: SE ENVIA LA ALERTA (O SU CANCELACION) AUNQUE NO HAYA CAMBIADO, SIN VOLVER A ENSEÑARLA
    public void procesarEstacion(String id, String ciudad, ClienteOpenWeather.Clima clima, String error, boolean reenviar) throws ClienteAPICentral.ErrorAPI{
        Ultimo ultimo = new Ultimo();
        ultimo.ciudad = ciudad;
        ultimo.clima = clima;
        ultimo.error = error;
        ultimo.hora = LocalTime.now();
        ultimos.put(id, ultimo);

        //SIN CLIMA NO SE CAMBIA LA ALERTA: SE QUEDA COMO ESTABA HASTA QUE OPENWEATHER VUELVA A RESPONDER
        if(clima == null){
            return;
        }

        api.enviarClima(id, ciudad, clima);

        String motivo = clima.motivoAlerta();
        String anterior = alertas_enviadas.get(id);
        if(motivo != null && (reenviar || !motivo.equals(anterior))){
            api.enviarAlerta(id, ciudad, motivo, clima);
            alertas_enviadas.put(id, motivo);
            if(!motivo.equals(anterior)) aviso(String.format(Locale.ROOT, "ALERTA %s (%s): %s, %.1f ºC, %s. NO SE PUEDE REGAR",
                id, ciudad, motivo.equals("BAJO_CERO") ? "BAJO CERO" : "LLUVIA", clima.temperatura, clima.condicion));
        }else if(motivo == null && (reenviar || !"".equals(anterior))){
            api.cancelarAlerta(id);
            alertas_enviadas.put(id, "");
            if(anterior != null && !anterior.isEmpty()){
                aviso(String.format(Locale.ROOT, "FIN DE LA ALERTA %s (%s): %.1f ºC, %s. YA SE PUEDE REGAR",
                    id, ciudad, clima.temperatura, clima.condicion));
            }
        }
    }

    public static void aviso(String texto){
        System.out.println("[" + LocalTime.now().format(HORA) + "] " + texto);
    }
}
