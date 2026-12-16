package com.watermanagement.central;

import java.sql.SQLException;
import java.util.*;

import com.watermanagement.central.auditoria.Auditoria;
import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.kafka.ProductorKafka;

//HILO QUE CADA 2 SEGUNDOS COMPARA LAS ESTACIONES QUE CENTRAL TIENE EN MEMORIA CON LAS DE LA BD (TABLA estaciones)
//LAS ALTAS Y LAS BAJAS LAS HACE WM_Registry EN LA BD: CENTRAL NO HABLA CON EL REGISTRY
//  - ALTA:  UNA ESTACION QUE ESTA EN LA BD Y NO EN MEMORIA SE CARGA (DESCONECTADA HASTA QUE SE AUTENTIQUE)
//           (SI SU MONITOR SE AUTENTICA ANTES, Hilo_Central YA LA HA CARGADO)
//  - BAJA:  UNA ESTACION QUE ESTA EN MEMORIA Y YA NO EN LA BD SE QUITA. SI ESTA CONECTADA, SU Hilo_Central CORTA LA CONEXION
//           EN EL SIGUIENTE VIDA, Y SI ESTA REGANDO SE PARA EL RIEGO
//SI LA BD NO RESPONDE, NO SE CAMBIA NADA: CENTRAL SIGUE CON LAS ESTACIONES QUE TENIA
public class Hilo_Registro extends Thread{

    public static final long CADA_LECTURA = 2000;

    public Map<String, Estacion> registro;
    public ProductorKafka productor;
    public DatabaseManager dbmg;

    public Hilo_Registro(Map<String, Estacion> registro, ProductorKafka productor, DatabaseManager dbmg){
        this.registro = registro;
        this.productor = productor;
        this.dbmg = dbmg;
    }

    public void run(){
        System.out.println("SE HA CREADO EL HILO QUE VIGILA LAS ALTAS Y BAJAS DE WM_REGISTRY CORRECTAMENTE");

        //PARA AVISAR DE UN FALLO DE LA BD UNA SOLA VEZ, NO CADA 2 SEGUNDOS
        boolean fallo_bd = false;

        while(true){
            try{
                try{
                    revisar(dbmg.idsEstaciones());
                    if(fallo_bd){
                        System.out.println("SE VUELVEN A LEER LAS ALTAS Y BAJAS DE LA BBDD");
                        fallo_bd = false;
                    }
                }catch(SQLException e){
                    if(!fallo_bd){
                        System.err.println("NO SE PUEDEN LEER LAS ALTAS Y BAJAS DE LA BBDD: CENTRAL SIGUE CON LAS ESTACIONES QUE TENIA");
                        System.err.println("Error: " + e.toString());
                        fallo_bd = true;
                    }
                }
                Thread.sleep(CADA_LECTURA);
            }catch(InterruptedException e){
                return;
            }catch(Exception e){
                //UN FALLO CON UNA ESTACION NO PUEDE MATAR EL HILO
                System.err.println("ERROR EN EL HILO DE ALTAS Y BAJAS!!");
                System.err.println("Error: " + e.toString());
            }
        }
    }

    //ids: LAS ESTACIONES REGISTRADAS EN LA BD AHORA MISMO
    public void revisar(Set<String> ids) throws SQLException{
        //ALTAS
        for(String id : ids){
            if(registro.containsKey(id)){
                continue;
            }
            Estacion nueva = dbmg.cargarEstacion(id);
            if(nueva != null && registro.putIfAbsent(id, nueva) == null){
                System.out.println("NUEVA ESTACION DADA DE ALTA EN WM_REGISTRY: " + id + " (" + nueva.ubicacion + ")");
            }
        }

        //BAJAS (SE RECORRE UNA COPIA: NO SE PUEDE QUITAR DEL MAPA MIENTRAS SE RECORRE)
        for(Estacion e : new ArrayList<>(registro.values())){
            if(ids.contains(e.idEstacion)){
                continue;
            }
            if(!registro.remove(e.idEstacion, e)){
                continue;
            }
            e.dadaDeBaja = true;
            System.out.println("LA ESTACION " + e.idEstacion + " SE HA DADO DE BAJA EN WM_REGISTRY");
            Auditoria.registrar(e.idEstacion, e.getIp(), "DESCONEXION", Auditoria.AVISO, "DADA DE BAJA EN WM_REGISTRY");

            //SI ESTABA REGANDO, SE PARA EL RIEGO (EL FIN DEL ENGINE LLEGARA Y EL OPERARIO RECIBIRA SU RESUMEN)
            Riego riego = e.getRiego();
            if(riego != null){
                productor.enviar("ordenes-ws", e.idEstacion, "PARAR#" + e.idEstacion + "#BAJA");
                System.out.println("ORDEN PARAR ENVIADA A " + e.idEstacion);
                Hilo_Kafka_Central.avisar(productor, dbmg, "PASO", riego.idPeticion, riego.idOperario,
                                          "LA ESTACION " + e.idEstacion + " SE HA DADO DE BAJA: SE PARA EL RIEGO");
            }
        }
    }
}
