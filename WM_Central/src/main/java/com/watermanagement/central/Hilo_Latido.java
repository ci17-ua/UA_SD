package com.watermanagement.central;

import java.sql.SQLException;
import java.util.*;

import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.kafka.ProductorKafka;

//HILO QUE CADA 2 SEGUNDOS:
//  - PUBLICA EN estado-estaciones UN LATIDO, PARA QUE LOS FO SEPAN QUE CENTRAL SIGUE VIVA (AUNQUE NO HAYA NINGUNA ESTACION),
//    Y UN ESTADO#ID_ESTACION#UBICACION#ESTADO POR ESTACION, PARA LA LISTA DE ESTACIONES DE LOS FO
//  - GUARDA EL LATIDO EN LA TABLA sistema (central_latido), PARA QUE API_Central SEPA QUE CENTRAL SIGUE VIVA
//  - ENVIA LATIDO#ID CIFRADO A CADA ENGINE CONECTADO (ordenes-ws), PARA QUE DETECTE ENSEGUIDA UNA CLAVE QUE NO COINCIDE
//Y CADA MEDIO SEGUNDO DENIEGA LOS RIEGOS RESERVADOS QUE LLEVAN MAS DE 5 SEGUNDOS SIN INICIADO (ENGINE CAIDO O LENTO)
public class Hilo_Latido extends Thread{

    public static final long CADA_LATIDO = 2000;
    public static final long MAX_SIN_INICIADO = 5000;

    public Map<String, Estacion> registro;
    public ProductorKafka productor;
    public DatabaseManager dbmg;

    public Hilo_Latido(Map<String, Estacion> registro, ProductorKafka productor, DatabaseManager dbmg){
        this.registro = registro;
        this.productor = productor;
        this.dbmg = dbmg;
    }

    public void run(){
        System.out.println("SE HA CREADO EL HILO DEL LATIDO CORRECTAMENTE");

        long ultimo_latido = 0;
        Riego riego;

        while(true){
            //UN FALLO (POR EJEMPLO, KAFKA CAIDO) NO PUEDE MATAR EL HILO
            try{
                //------------------------------------------------------------------------------------------------------------------------
                //RESERVAS SIN INICIADO EN 5 SEGUNDOS: SE DENIEGAN PARA QUE EL OPERARIO NO ESPERE PARA SIEMPRE
                for(Estacion e : registro.values()){
                    riego = e.reservaCaducada(MAX_SIN_INICIADO);
                    if(riego != null){
                        System.out.println("LA ESTACION " + e.idEstacion + " NO HA RESPONDIDO A LA ORDEN DE RIEGO EN 5 SEGUNDOS");
                        try{
                            dbmg.borrarRiego(e.idEstacion, riego.idPeticion);
                        }catch(SQLException ex){
                            System.err.println("NO SE HA PODIDO BORRAR EL RIEGO DE LA ESTACION " + e.idEstacion + " DE LA BBDD!!");
                            System.err.println("Error: " + ex.toString());
                        }
                        Hilo_Kafka_Central.avisar(productor, dbmg, "DENEGADO", riego.idPeticion, riego.idOperario, "ESTACION_NO_RESPONDE");
                    }
                }

                //------------------------------------------------------------------------------------------------------------------------
                //LATIDO Y ESTADO DE CADA ESTACION
                if(System.currentTimeMillis() - ultimo_latido >= CADA_LATIDO){
                    ultimo_latido = System.currentTimeMillis();
                    productor.enviar("estado-estaciones", null, "LATIDO");
                    for(Estacion e : registro.values()){
                        productor.enviar("estado-estaciones", null, "ESTADO#" + e.idEstacion + "#" + e.ubicacion + "#" + e.getEstado());

                        //LATIDO CIFRADO A CADA ENGINE CONECTADO: SI EL ENGINE NO LO PUEDE DESCIFRAR, SABE QUE LAS CLAVES NO COINCIDEN
                        //(Y AL VOLVER A COINCIDIR, LO SABE EN EL SIGUIENTE LATIDO, SIN ESPERAR A QUE HAYA UNA ORDEN)
                        if(e.getEstado() != EstadoWS.DESCONECTADA && e.clave != null){
                            CanalWS.enviar(e, "LATIDO#" + e.idEstacion);
                        }
                    }

                    //LATIDO EN LA BD: SI LA BD FALLA, EL LATIDO DE KAFKA SIGUE SALIENDO
                    try{
                        dbmg.guardarSistema("central_latido", "OK");
                    }catch(SQLException ex){
                        System.err.println("NO SE HA PODIDO GUARDAR EL LATIDO DE CENTRAL EN LA BBDD!!");
                        System.err.println("Error: " + ex.toString());
                    }
                }

                Thread.sleep(500);
            }catch(InterruptedException e){
                return;
            }catch(Exception e){
                System.err.println("ERROR EN EL HILO DEL LATIDO!!");
                System.err.println("Error: " + e.toString());
            }
        }
    }
}