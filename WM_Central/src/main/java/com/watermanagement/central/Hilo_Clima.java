package com.watermanagement.central;

import java.sql.SQLException;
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
public class Hilo_Clima extends Thread{

    public static final long CADA_LECTURA = 1000;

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
            enviarAlerta(productor, e);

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
            if(productor.enviar("ordenes-ws", e.idEstacion, "FIN_ALERTA#" + e.idEstacion)){
                System.out.println("ORDEN FIN_ALERTA ENVIADA A " + e.idEstacion);
            }
        }
    }

    //ALERTA_CLIMA#ID_ESTACION#MOTIVO AL ENGINE DE LA ESTACION
    //ES static PORQUE Hilo_Central TAMBIEN LA REENVIA CUANDO EL ENGINE VUELVE (UN ENGINE REINICIADO NO LEE LAS ORDENES ANTIGUAS)
    public static void enviarAlerta(ProductorKafka productor, Estacion e){
        String motivo = e.getMotivoAlerta();
        if(motivo == null){
            motivo = "CLIMA_ADVERSO";
        }
        if(productor.enviar("ordenes-ws", e.idEstacion, "ALERTA_CLIMA#" + e.idEstacion + "#" + motivo)){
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
