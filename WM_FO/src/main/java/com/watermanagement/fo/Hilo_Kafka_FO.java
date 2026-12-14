package com.watermanagement.fo;

import java.util.*;
import java.util.concurrent.*;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;

import com.watermanagement.fo.kafka.ConsumidorKafka;

//HILO QUE LEE DE KAFKA:
//  - LAS RESPUESTAS DE CENTRAL PARA ESTE OPERARIO Y LOS DATOS DE SUS RIEGOS, QUE CENTRAL LE REENVIA (respuestas-fo)
//  - EL LATIDO DE CENTRAL Y EL ESTADO DE TODAS LAS ESTACIONES (estado-estaciones)
//YA NO LEE telemetria-ws: ESE TOPIC ES ENTRE CENTRAL Y LOS ENGINES (EN LA RELEASE 2 VA CIFRADO)
//LO QUE LLEGA LO MUESTRA ESTE HILO. AL HILO PRINCIPAL SOLO LE PASA LAS RESPUESTAS DE LA PETICION QUE ESTA ESPERANDO
public class Hilo_Kafka_FO extends Thread{

    public String servidor_kafka;
    public String id_operario;

    //SE CREA DENTRO DE run() (KafkaConsumer NO SE PUEDE COMPARTIR ENTRE HILOS)
    //ES volatile PORQUE EL HILO PRINCIPAL LO CONSULTA CON estaListo()
    public volatile ConsumidorKafka consumidor;

    //------------------------------------------------------------------------------------------------------------------------------------
    //LO QUE COMPARTE CON EL HILO PRINCIPAL DEL FO

    //PETICION EN CURSO: LA PONE EL HILO PRINCIPAL ANTES DE ENVIAR LA PETICION (NULL SI NO HAY NINGUNA)
    //LO QUE LLEGA DE OTRA PETICION DE ESTE OPERARIO (POR EJEMPLO, TRAS RELANZAR EL FO) SE MARCA COMO ANTERIOR
    public volatile String id_peticion_actual;
    public volatile String id_estacion_actual;

    //AQUI SE DEJAN EL AUTORIZADO, EL DENEGADO O EL RESUMEN DE LA PETICION EN CURSO
    //EL HILO PRINCIPAL LOS ESPERA CON respuestas.poll(TIEMPO, UNIDAD), QUE DEVUELVE NULL SI NO LLEGA NADA A TIEMPO
    public BlockingQueue<String> respuestas;

    //ULTIMO ESTADO DE CADA ESTACION: ID -> "UBICACION#ESTADO". PARA "VER ESTACIONES"
    public Map<String, String> estaciones;

    //HORA DEL ULTIMO LATIDO O ESTADO RECIBIDO. SI PASAN MAS DE 6 SEGUNDOS SIN NINGUNO, CENTRAL HA CAIDO
    public volatile long ultimo_latido;

    //EL HILO PRINCIPAL LO PONE A FALSE AL SALIR DEL FO, PARA QUE ESTE HILO CIERRE EL CONSUMIDOR
    public volatile boolean activo;

    public Hilo_Kafka_FO(String servidor_kafka, String id_operario){
        this.servidor_kafka = servidor_kafka;
        this.id_operario = id_operario;
        this.consumidor = null;
        this.id_peticion_actual = null;
        this.id_estacion_actual = null;
        this.respuestas = new LinkedBlockingQueue<>();
        this.estaciones = new ConcurrentHashMap<>();
        this.ultimo_latido = System.currentTimeMillis();
        this.activo = true;
    }

    //TRUE CUANDO EL CONSUMIDOR YA TIENE PARTICIONES ASIGNADAS
    //HASTA ENTONCES NO SE DEBE PEDIR NINGUN RIEGO: LA RESPUESTA DE CENTRAL PODRIA LLEGAR ANTES DE QUE ESTEMOS ESCUCHANDO
    public boolean estaListo(){
        ConsumidorKafka c = consumidor;
        return c != null && c.listo;
    }

    public void run(){
        //GRUPO FIJO: AL RELANZAR EL FO, KAFKA LE ENTREGA LO QUE SE PUBLICO MIENTRAS ESTABA CERRADO
        //ASI VE EL RIEGO QUE SIGUE EN CURSO Y EL RESUMEN DE UN RIEGO QUE TERMINO CON EL FO CERRADO, COMO PIDE LA GUIA
        consumidor = new ConsumidorKafka(servidor_kafka, "fo-" + id_operario,
                                         List.of("respuestas-fo", "estado-estaciones"));
        System.out.println("SE HA CREADO EL HILO CONSUMIDOR DE KAFKA CORRECTAMENTE");

        String cadena;
        String[] split;
        ConsumerRecords<String, String> mensajes;
        Map<String, Long> ultimo_dato;
        Long offset_ultimo;

        try{
            while(activo){
                mensajes = consumidor.recibir();
                ultimo_dato = ultimosDatos(mensajes);

                for(ConsumerRecord<String, String> mensaje : mensajes){
                    cadena = mensaje.value();
                    split = cadena.split("#");

                    //UN MENSAJE MAL FORMADO NO PUEDE MATAR EL HILO
                    try{
                        switch(split[0]){
                            //------------------------------------------------------------------------------------------------------------
                            //respuestas-fo: SOLO LAS DE ESTE OPERARIO (EL ID DEL OPERARIO VA EN EL TERCER CAMPO)
                            case "PASO":
                                //PASO#ID_PETICION#ID_OPERARIO#TEXTO
                                if(split[2].equals(id_operario)){
                                    System.out.println("CENTRAL: " + split[3] + anterior(split[1]));
                                }
                            break;

                            case "AUTORIZADO":
                                //AUTORIZADO#ID_PETICION#ID_OPERARIO
                                if(split[2].equals(id_operario)){
                                    System.out.println("RIEGO AUTORIZADO!!" + anterior(split[1]));
                                    avisarSiEsLaActual(split[1], cadena);
                                }
                            break;

                            case "DENEGADO":
                                //DENEGADO#ID_PETICION#ID_OPERARIO#MOTIVO
                                if(split[2].equals(id_operario)){
                                    System.out.println("RIEGO DENEGADO POR: " + split[3] + anterior(split[1]));
                                    avisarSiEsLaActual(split[1], cadena);
                                }
                            break;

                            case "RESUMEN":
                                //RESUMEN#ID_PETICION#ID_OPERARIO#VOLUMEN#DURACION#MOTIVO
                                if(split[2].equals(id_operario)){
                                    System.out.println("RIEGO TERMINADO: " + split[3] + " LITROS EN " + split[4] + " SEGUNDOS (" + split[5] + ")" + anterior(split[1]));
                                    avisarSiEsLaActual(split[1], cadena);
                                }
                            break;

                            case "DATOS":
                                //DATOS#ID_ESTACION#ID_PETICION#ID_OPERARIO#CAUDAL#VOLUMEN (CENTRAL LOS REENVIA CADA SEGUNDO)
                                //SOLO LOS DE ESTE OPERARIO (EL ID DEL OPERARIO VA EN EL CUARTO CAMPO), DE CUALQUIERA DE SUS PETICIONES
                                //DE CADA PETICION SOLO SE MUESTRA EL ULTIMO DE LA TANDA: AL RELANZAR EL FO LLEGAN DE GOLPE
                                //TODOS LOS DE CUANDO ESTABA CERRADO, Y BASTA CON EL MAS RECIENTE
                                offset_ultimo = ultimo_dato.get(split[2]);
                                if(split[3].equals(id_operario) && offset_ultimo != null && offset_ultimo == mensaje.offset()){
                                    System.out.println("ESTACION " + split[1] + ": " + split[4] + " L/MIN, " + split[5] + " LITROS" + anterior(split[2]));
                                }
                            break;

                            //------------------------------------------------------------------------------------------------------------
                            //estado-estaciones: TODOS LOS MENSAJES. CADA UNO ES ADEMAS UN LATIDO DE CENTRAL
                            case "LATIDO":
                                //LATIDO (CADA 2 SEGUNDOS, AUNQUE CENTRAL NO TENGA NINGUNA ESTACION)
                                ultimo_latido = System.currentTimeMillis();
                            break;

                            case "ESTADO":
                                //ESTADO#ID_ESTACION#UBICACION#ESTADO
                                estaciones.put(split[1], split[2] + "#" + split[3]);
                                ultimo_latido = System.currentTimeMillis();
                            break;

                            default:
                                System.out.println("MENSAJE DE KAFKA DESCONOCIDO: " + cadena);
                        }
                    }catch(Exception e){
                        System.err.println("ERROR AL PROCESAR EL MENSAJE DE KAFKA: " + cadena);
                        System.err.println("Error: " + e.toString());
                    }
                }
            }
        }finally{
            //AVISA A KAFKA DE QUE ESTE FO SE VA: AL RELANZARLO ENTRA EN SU GRUPO SIN ESPERAS
            consumidor.cerrar();
        }
    }

    //PARA CADA PETICION DE ESTE OPERARIO, EL OFFSET DEL ULTIMO DATOS QUE HA LLEGADO EN ESTA TANDA
    //(respuestas-fo TIENE UNA SOLA PARTICION: LOS OFFSETS NO SE REPITEN Y EL ORDEN ES EL DE PUBLICACION)
    public Map<String, Long> ultimosDatos(ConsumerRecords<String, String> mensajes){
        Map<String, Long> ultimo = new HashMap<>();
        String[] split;

        for(ConsumerRecord<String, String> mensaje : mensajes){
            split = mensaje.value().split("#");
            if(split.length == 6 && split[0].equals("DATOS") && split[3].equals(id_operario)){
                ultimo.put(split[2], mensaje.offset());
            }
        }
        return ultimo;
    }

    //SI EL MENSAJE ES DE UNA PETICION QUE NO ES LA ACTUAL (UN RESUMEN QUE LLEGA TARDE O LO QUE SE PUBLICO
    //MIENTRAS EL FO ESTABA CERRADO), SE MARCA PARA QUE NO SE CONFUNDA CON LA PETICION EN CURSO
    public String anterior(String id_peticion){
        if(id_peticion.equals(id_peticion_actual)){
            return "";
        }
        return " [PETICION ANTERIOR " + id_peticion + "]";
    }

    //AL HILO PRINCIPAL SOLO SE LE PASA LO QUE ES DE LA PETICION QUE ESTA ESPERANDO
    //(TRAS RELANZAR EL FO PUEDE LLEGAR EL RESUMEN DE UNA PETICION ANTERIOR: ESE SOLO SE MUESTRA)
    public void avisarSiEsLaActual(String id_peticion, String cadena){
        if(id_peticion.equals(id_peticion_actual)){
            respuestas.offer(cadena);
        }
    }
}