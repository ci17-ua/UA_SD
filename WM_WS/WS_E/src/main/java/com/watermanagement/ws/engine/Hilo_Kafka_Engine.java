package com.watermanagement.ws.engine;

import java.security.GeneralSecurityException;
import java.util.*;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import com.watermanagement.ws.engine.kafka.ConsumidorKafka;

//HILO QUE LEE DE KAFKA LAS ORDENES DE CENTRAL PARA ESTA ESTACION (ordenes-ws)
//LAS ORDENES VAN CIFRADAS CON LA CLAVE AES DE LA ESTACION: SOLO SE DESCIFRAN LAS NUESTRAS (CLAVE DEL MENSAJE = NUESTRO ID)
//SI NO SE PUEDEN DESCIFRAR (CLAVES DISTINTAS), SE AVISA: "MENSAJES CON WM_CENTRAL NO COMPRENSIBLES". SE RECUPERA SOLO
//LO QUE HACE CADA ORDEN ESTA EN LOS METODOS synchronized DE WM_WS_E (LOS USAN TAMBIEN EL MENU Y EL HILO DEL MONITOR)
public class Hilo_Kafka_Engine extends Thread{

    public String servidor_kafka;
    public String id_estacion;

    //SE CREA DENTRO DE run() (KafkaConsumer NO SE PUEDE COMPARTIR ENTRE HILOS)
    //ES volatile PORQUE EL HILO QUE RESPONDE A SALUD LO CONSULTA CON estaListo()
    public volatile ConsumidorKafka consumidor;

    public Hilo_Kafka_Engine(String servidor_kafka, String id_estacion){
        this.servidor_kafka = servidor_kafka;
        this.id_estacion = id_estacion;
        this.consumidor = null;
    }

    //TRUE CUANDO EL CONSUMIDOR YA PUEDE RECIBIR ORDENES
    //HASTA ENTONCES EL ENGINE RESPONDE KO A SALUD: SI NO, CENTRAL PODRIA ENVIARLE UN INICIAR QUE NUNCA LEERIA
    public boolean estaListo(){
        ConsumidorKafka c = consumidor;
        return c != null && c.listo;
    }

    public void run(){
        //GRUPO NUEVO EN CADA ARRANQUE: CON latest NO SE LEEN LAS ORDENES QUE LLEGARON MIENTRAS EL ENGINE ESTABA CAIDO
        String grupo = "ws-" + id_estacion + "-" + UUID.randomUUID();
        consumidor = new ConsumidorKafka(servidor_kafka, grupo, List.of("ordenes-ws"));
        System.out.println("SE HA CREADO EL HILO CONSUMIDOR DE KAFKA CORRECTAMENTE");

        String cadena;
        String[] split;

        while(true){
            for(ConsumerRecord<String, String> mensaje : consumidor.recibir()){
                //LA CLAVE DEL MENSAJE (EN CLARO) ES EL ID DE LA ESTACION: SOLO NOS INTERESAN LAS NUESTRAS
                if(!id_estacion.equals(mensaje.key())){
                    continue;
                }

                String clave = WM_WS_E.claveEnUso();
                if(clave == null){
                    continue;
                }
                try{
                    cadena = Cifrado.descifrar(mensaje.value(), clave, id_estacion);
                }catch(GeneralSecurityException e){
                    if(!WM_WS_E.error_cifrado){
                        WM_WS_E.error_cifrado = true;
                        System.out.println("MENSAJES CON WM_CENTRAL NO COMPRENSIBLES (" + e.getMessage() + ")");
                    }
                    continue;
                }
                if(WM_WS_E.error_cifrado){
                    WM_WS_E.error_cifrado = false;
                    System.out.println("COMUNICACION CON WM_CENTRAL RESTABLECIDA: SUS MENSAJES VUELVEN A SER COMPRENSIBLES");
                }
                split = cadena.split("#");

                //EL ID DE DENTRO TIENE QUE SER EL NUESTRO
                if(split.length < 2 || !split[1].equals(id_estacion)){
                    continue;
                }

                //UN MENSAJE MAL FORMADO NO PUEDE MATAR EL HILO
                try{
                    switch(split[0]){
                        case "LATIDO":
                            //LATIDO#ID_ESTACION CADA 2 SEGUNDOS: SOLO SIRVE PARA COMPROBAR QUE NOS SEGUIMOS ENTENDIENDO (YA HECHO ARRIBA)
                        break;

                        case "REVOCAR":
                            //REVOCAR#ID_ESTACION: CENTRAL RESTAURA LAS CLAVES DE ESTA ESTACION
                            System.out.println("ORDEN DE CENTRAL: REVOCAR LAS CLAVES");
                            WM_WS_E.revocar();
                        break;

                        case "INICIAR":
                            //INICIAR#ID_ESTACION#ID_PETICION#ID_OPERARIO#DURACION
                            System.out.println("ORDEN DE CENTRAL: REGAR " + split[4] + " SEGUNDOS (PETICION DE " + split[3] + ")");
                            int duracion;
                            try{
                                duracion = Integer.parseInt(split[4]);
                            }catch(NumberFormatException e){
                                duracion = 0;
                            }
                            WM_WS_E.iniciarRiego(split[2], split[3], duracion);
                        break;

                        case "PARAR":
                            //PARAR#ID_ESTACION#MOTIVO (CENTRAL SOLO LA ENVIA CUANDO HAY UNA FUGA EN MITAD DE UN RIEGO)
                            System.out.println("ORDEN DE CENTRAL: PARAR EL RIEGO (" + split[2] + ")");
                            if(!WM_WS_E.terminarRiego(split[2])){
                                System.out.println("NO HABIA NINGUN RIEGO EN MARCHA");
                            }
                        break;

                        case "BLOQUEAR":
                            //BLOQUEAR#ID_ESTACION
                            System.out.println("ORDEN DE CENTRAL: BLOQUEAR LA ESTACION");
                            WM_WS_E.bloquear();
                        break;

                        case "ACTIVAR":
                            //ACTIVAR#ID_ESTACION
                            System.out.println("ORDEN DE CENTRAL: ACTIVAR LA ESTACION");
                            WM_WS_E.activar();
                        break;

                        case "ALERTA_CLIMA":
                            //ALERTA_CLIMA#ID_ESTACION#MOTIVO (BAJO_CERO O LLUVIA)
                            System.out.println("ORDEN DE CENTRAL: ALERTA DE CLIMA (" + split[2] + ")");
                            WM_WS_E.alertaClima(split[2]);
                        break;

                        case "FIN_ALERTA":
                            //FIN_ALERTA#ID_ESTACION
                            System.out.println("ORDEN DE CENTRAL: FIN DE LA ALERTA DE CLIMA");
                            WM_WS_E.finAlerta();
                        break;

                        default:
                            System.out.println("ORDEN DESCONOCIDA: " + cadena);
                    }
                }catch(Exception e){
                    System.err.println("ERROR AL PROCESAR LA ORDEN: " + cadena);
                    System.err.println("Error: " + e.toString());
                }
            }
        }
    }
}