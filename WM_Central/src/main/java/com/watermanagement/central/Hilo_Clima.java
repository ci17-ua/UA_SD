package com.watermanagement.central;

import java.sql.SQLException;
import java.text.Normalizer;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import com.watermanagement.central.auditoria.Auditoria;
import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.kafka.ProductorKafka;

//HILO QUE CADA SEGUNDO MIRA EN LA BD LAS ALERTAS DE CLIMA (TABLA clima, COLUMNA alerta)
//LA TABLA LA ESCRIBE API_Central CON LO QUE LE ENVIA WM_W: CENTRAL NO HABLA NI CON WM_W NI CON API_Central
//CUANDO LA ALERTA DE UNA ESTACION CAMBIA:
//  - EMPIEZA: LA ESTACION QUEDA FUERA DE SERVICIO (SI ESTA REGANDO, AL TERMINAR EL RIEGO) Y SE ENVIA ALERTA_CLIMA AL ENGINE
//  - TERMINA: LA ESTACION VUELVE A DISPONIBLE (SI NO HAY OTRO MOTIVO) Y SE ENVIA FIN_ALERTA AL ENGINE
//SI LA BD NO RESPONDE O WM_W SE CAE, CADA ESTACION SE QUEDA CON LA ULTIMA SITUACION CONOCIDA: EL RIEGO SIGUE FUNCIONANDO
//ADEMAS VIGILA SI WM_W SIGUE VIVO Y SI PUEDE CONSULTAR OPENWEATHER (TABLA sistema) Y LO AVISA CUANDO CAMBIA:
//  "IMPOSIBLE ACCEDER AL CLIMA. CONEXION CON OPENWEATHER NO DISPONIBLE", "WM_W NO RESPONDE" Y SUS RESTAURACIONES
public class Hilo_Clima extends Thread{

    public static final long CADA_LECTURA = 1000;

    //SEGUNDOS SIN SABER NADA DE WM_W PARA DARLO POR CAIDO (CONSULTA CADA 4: TRES CICLOS. EL MISMO LIMITE QUE API_Central)
    public static final int WMW_SIN_LATIDO = 12;

    //ESTADO DEL SERVICIO DE CLIMA PARA LA OPCION 1 DEL MENU (LO ESCRIBE ESTE HILO, LO LEE EL MENU)
    public static volatile String texto_servicio = "SIN DATOS TODAVIA";

    //ULTIMO ESTADO AVISADO: "SIN_DATOS", "WMW_CAIDO", "OK" O "ERROR:<detalle>". NULL AL ARRANCAR
    public String servicio_avisado = null;

    public Map<String, Estacion> registro;
    public ProductorKafka productor;
    public DatabaseManager dbmg;

    public Hilo_Clima(Map<String, Estacion> registro, ProductorKafka productor, DatabaseManager dbmg){
        this.registro = registro;
        this.productor = productor;
        this.dbmg = dbmg;
    }

    public void run(){
        System.out.println("SE HA CREADO EL HILO DEL CLIMA CORRECTAMENTE");

        //PARA AVISAR DE UN FALLO DE LA BD UNA SOLA VEZ (Y DE QUE SE HA RECUPERADO), NO CADA SEGUNDO
        boolean fallo_bd = false;
        Map<String, DatabaseManager.Clima> clima;

        while(true){
            try{
                try{
                    clima = dbmg.leerClima();
                    if(fallo_bd){
                        System.out.println("SE VUELVEN A LEER LAS ALERTAS DE CLIMA DE LA BBDD");
                        fallo_bd = false;
                    }
                }catch(SQLException e){
                    if(!fallo_bd){
                        System.err.println("NO SE PUEDEN LEER LAS ALERTAS DE CLIMA DE LA BBDD: LAS ESTACIONES SIGUEN CON LA ULTIMA SITUACION CONOCIDA");
                        System.err.println("Error: " + e.toString());
                        fallo_bd = true;
                    }
                    clima = null;
                }

                if(clima != null){
                    for(Estacion e : registro.values()){
                        revisar(e, clima.get(e.idEstacion));
                    }
                    revisarServicio();
                }

                Thread.sleep(CADA_LECTURA);
            }catch(InterruptedException e){
                return;
            }catch(Exception e){
                //UN FALLO CON UNA ESTACION NO PUEDE MATAR EL HILO
                System.err.println("ERROR EN EL HILO DEL CLIMA!!");
                System.err.println("Error: " + e.toString());
            }
        }
    }

    //COMPARA LA ALERTA DE LA BD CON LA QUE TIENE LA ESTACION Y, SI HA CAMBIADO, ACTUA
    //c: EL CLIMA DE LA ESTACION EN LA BD (NULL SI NO TIENE FILA: SIN ALERTA)
    public void revisar(Estacion e, DatabaseManager.Clima c){
        boolean alerta = c != null && c.alerta;

        if(alerta){
            String motivo = c.motivo;
            if(motivo == null){
                motivo = "CLIMA_ADVERSO";
            }
            if(!e.ponerAlertaClima(motivo)){
                return;
            }

            System.out.println("ALERTA DE CLIMA EN " + e.idEstacion + " (" + motivo + " EN " + c.ciudad + "): LA ESTACION QUEDA FUERA DE SERVICIO");
            guardarEstado(e);
            Auditoria.registrar("WM_W", null, "ALERTA_CLIMA", Auditoria.AVISO, e.idEstacion + ": " + motivo + " EN " + c.ciudad);
            enviarAlerta(e);

            //SI ESTA REGANDO, EL RIEGO TERMINA CON NORMALIDAD: SOLO SE AVISA AL OPERARIO
            Riego riego = e.getRiego();
            if(riego != null){
                Hilo_Kafka_Central.avisar(productor, dbmg, "PASO", riego.idPeticion, riego.idOperario,
                                          "ALERTA DE CLIMA EN LA ESTACION " + e.idEstacion + " (" + motivo + "): EL RIEGO TERMINA Y DESPUES QUEDA FUERA DE SERVICIO");
            }

        }else{
            if(!e.quitarAlertaClima()){
                return;
            }

            System.out.println("FIN DE LA ALERTA DE CLIMA EN " + e.idEstacion + ": " + e.getEstado());
            guardarEstado(e);
            Auditoria.registrar("WM_W", null, "FIN_ALERTA_CLIMA", Auditoria.INFO, e.idEstacion + ": " + e.getEstado());

            //FIN_ALERTA#ID_ESTACION (CLAVE: LA ESTACION, PARA QUE LLEGUE DETRAS DE SUS ORDENES ANTERIORES)
            if(CanalWS.enviar(e, "FIN_ALERTA#" + e.idEstacion)){
                System.out.println("ORDEN FIN_ALERTA ENVIADA A " + e.idEstacion);
            }
        }
    }

    //ESTADO DE WM_W Y DE OPENWEATHER: SE MUESTRA SOLO CUANDO CAMBIA (Y AL ARRANCAR)
    //LA CAIDA Y LA VUELTA DE WM_W SE AUDITAN AQUI; LOS ERRORES DE OPENWEATHER YA LOS AUDITA API_Central
    public void revisarServicio(){
        DatabaseManager.EstadoClima estado;
        try{
            estado = dbmg.leerEstadoClima();
        }catch(SQLException e){
            return;   //EL FALLO DE LA BD YA SE HA AVISADO AL LEER LAS ALERTAS
        }

        String actual;
        String detalle = null;
        if(estado.latido_wmw == null){
            actual = "SIN_DATOS";
        }else if(!vivo(estado.latido_wmw)){
            actual = "WMW_CAIDO";
        }else if(estado.openweather != null && !estado.openweather.equals("OK")){
            detalle = sinTildes(estado.openweather).toUpperCase(Locale.ROOT);
            actual = "ERROR:" + detalle;
        }else{
            actual = "OK";
        }

        if(actual.equals(servicio_avisado)){
            return;
        }
        String anterior = servicio_avisado;
        servicio_avisado = actual;

        switch(actual){
            case "SIN_DATOS":
                texto_servicio = "WM_W TODAVIA NO HA ENVIADO NADA";
                System.out.println("CLIMA: WM_W TODAVIA NO HA ENVIADO NADA. NO SE ESTA VIGILANDO EL CLIMA");
            break;

            case "WMW_CAIDO":
                texto_servicio = "WM_W NO RESPONDE (SE MANTIENEN LAS ULTIMAS ALERTAS)";
                System.out.println("WM_W NO RESPONDE: NO SE ESTA VIGILANDO EL CLIMA. LAS ESTACIONES SE QUEDAN CON LA ULTIMA ALERTA CONOCIDA");
                if(anterior != null){
                    Auditoria.registrar("CENTRAL", null, "WM_W_NO_RESPONDE", Auditoria.AVISO, "SIN NOTICIAS DE WM_W EN " + WMW_SIN_LATIDO + " SEGUNDOS");
                }
            break;

            case "OK":
                texto_servicio = "WM_W Y OPENWEATHER FUNCIONANDO";
                if(anterior == null || anterior.equals("SIN_DATOS")){
                    System.out.println("CLIMA: WM_W Y OPENWEATHER FUNCIONANDO");
                }else if(anterior.equals("WMW_CAIDO")){
                    System.out.println("WM_W VUELVE A RESPONDER: SE VIGILA DE NUEVO EL CLIMA");
                    Auditoria.registrar("CENTRAL", null, "WM_W_RESTAURADO", Auditoria.INFO, null);
                }else{
                    System.out.println("CONEXION CON OPENWEATHER RESTABLECIDA: SE VIGILA DE NUEVO EL CLIMA");
                }
            break;

            default:
                //WM_W ESTA VIVO PERO NO PUEDE CONSULTAR OPENWEATHER (SIN RED, API KEY MAL, LIMITE DEL PLAN GRATUITO...)
                texto_servicio = "IMPOSIBLE ACCEDER AL CLIMA (" + detalle + ")";
                if(detalle.contains("CONEXION CON OPENWEATHER NO DISPONIBLE")){
                    System.out.println("IMPOSIBLE ACCEDER AL CLIMA. CONEXION CON OPENWEATHER NO DISPONIBLE");
                }else{
                    System.out.println("IMPOSIBLE ACCEDER AL CLIMA. CONEXION CON OPENWEATHER NO DISPONIBLE (" + detalle + ")");
                }
                if("WMW_CAIDO".equals(anterior)){
                    Auditoria.registrar("CENTRAL", null, "WM_W_RESTAURADO", Auditoria.INFO, null);
                }
                System.out.println("LAS ESTACIONES SE QUEDAN CON LA ULTIMA ALERTA CONOCIDA");
        }
    }

    //TRUE SI EL ULTIMO LATIDO DE WM_W ES DE HACE COMO MUCHO WMW_SIN_LATIDO SEGUNDOS
    public static boolean vivo(String latido){
        try{
            return Duration.between(Instant.parse(latido), Instant.now()).toSeconds() <= WMW_SIN_LATIDO;
        }catch(Exception e){
            return false;
        }
    }

    //LA TERMINAL DE CENTRAL EN DOCKER NO SIEMPRE MUESTRA BIEN LAS TILDES: "Conexión" -> "Conexion"
    public static String sinTildes(String texto){
        return Normalizer.normalize(texto, Normalizer.Form.NFD).replaceAll("\\p{M}", "");
    }

    //ALERTA_CLIMA#ID_ESTACION#MOTIVO AL ENGINE DE LA ESTACION
    //ES static PORQUE Hilo_Central TAMBIEN LA REENVIA CUANDO EL ENGINE VUELVE (UN ENGINE REINICIADO NO LEE LAS ORDENES ANTIGUAS)
    public static void enviarAlerta(Estacion e){
        String motivo = e.getMotivoAlerta();
        if(motivo == null){
            motivo = "CLIMA_ADVERSO";
        }
        if(CanalWS.enviar(e, "ALERTA_CLIMA#" + e.idEstacion + "#" + motivo)){
            System.out.println("ORDEN ALERTA_CLIMA ENVIADA A " + e.idEstacion + " (" + motivo + ")");
        }
    }

    //GUARDA EN LA BBDD EL ESTADO DE LA ESTACION Y SUS INDICADORES (alerta_clima). UN FALLO AL GUARDAR NO PARA NADA
    public void guardarEstado(Estacion e){
        try{
            dbmg.guardarEstacion(e);
        }catch(SQLException ex){
            System.err.println("NO SE HA PODIDO GUARDAR EL ESTADO DE LA ESTACION " + e.idEstacion + " EN LA BBDD!!");
            System.err.println("Error: " + ex.toString());
        }
    }
}
