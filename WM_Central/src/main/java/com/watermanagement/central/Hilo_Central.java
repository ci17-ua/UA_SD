package com.watermanagement.central;

import java.net.*;
import java.sql.SQLException;
import java.util.*;

import com.watermanagement.central.auditoria.Auditoria;
import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.kafka.ProductorKafka;

import java.io.*;

public class Hilo_Central extends Thread{

    public Socket socket_cliente;
    public DatabaseManager dbmg;
    public Map<String, Estacion> registro;
    public ProductorKafka productor; //PARA ENVIAR PARAR Y BLOQUEAR AL ENGINE Y PASO AL OPERARIO
    public Estacion estacion; //ESTACION QUE HA CONECTADO ESTE HILO (NULL HASTA QUE SE AUTENTICA)
    public String ip;         //IP DEL MONITOR QUE SE HA CONECTADO (PARA LA BD Y LA AUDITORIA)

    public Hilo_Central(Socket socket_cliente, DatabaseManager dbmg, Map<String, Estacion> registro, ProductorKafka productor){
        this.socket_cliente = socket_cliente;
        this.dbmg = dbmg;
        this.registro = registro;
        this.productor = productor;
        this.estacion = null;
        this.ip = socket_cliente.getInetAddress().getHostAddress();
    }

    //CADA MENSAJE VIAJA EN UNA TRAMA <STX><DATOS><ETX><LRC> Y SE CONFIRMA CON ACK O NACK (CLASE Trama)
    //LAS EXCEPCIONES NO SE CAPTURAN AQUI: SI EL MONITOR SE CAE, run() TIENE QUE ENTERARSE
    public static void escribeSocket(Socket socket, String cadena) throws IOException{
        Trama.enviar(socket, cadena);
    }

    public static String leeSocket(Socket socket) throws IOException{
        return Trama.recibir(socket);
    }

    public void run(){
        String cadena;
        String[] split;

        try{
            //SI EN 3 SEGUNDOS NO LLEGA NINGUN MENSAJE, leeSocket LANZA SocketTimeoutException
            //VALE PARA EL ALTA, LA AUTENTICACION Y LOS MENSAJES DE VIDA
            socket_cliente.setSoTimeout(3000);

            //EL MONITOR ABRE LA COMUNICACION CON ENQ Y CENTRAL LE CONTESTA ACK
            Trama.esperarEnq(socket_cliente);

            cadena = leeSocket(socket_cliente);
            split = cadena.split("#");

            switch(split[0]){
                case "ALTA":
                    //ALTA Y DESPUES AUTENTICACION
                    if(!alta(split)){
                        break;
                    }
                    cadena = leeSocket(socket_cliente);
                    split = cadena.split("#");
                    if(!split[0].equals("AUTENTICAR")){
                        System.out.println("MENSAJE INVALIDO DESPUES DEL ALTA: " + cadena);
                        Auditoria.registrar("DESCONOCIDO", ip, "AUTENTICACION_KO", Auditoria.AVISO, "MENSAJE_INVALIDO: " + cadena);
                        escribeSocket(socket_cliente, "KO#MENSAJE_INVALIDO");
                        break;
                    }
                    autenticar(split);
                break;

                case "AUTENTICAR":
                    autenticar(split);
                break;

                default:
                    System.out.println("MENSAJE INVALIDO: " + cadena);
                    Auditoria.registrar("DESCONOCIDO", ip, "AUTENTICACION_KO", Auditoria.AVISO, "MENSAJE_INVALIDO: " + cadena);
                    escribeSocket(socket_cliente, "KO#MENSAJE_INVALIDO");
            }

            //SI SE HA AUTENTICADO, SE QUEDA ATENDIENDO SUS MENSAJES DE VIDA
            if(estacion != null){
                vida();
            }

        }catch(SocketTimeoutException e){
            if(estacion != null){
                System.out.println("LA ESTACION " + estacion.idEstacion + " LLEVA 3 SEGUNDOS SIN ENVIAR VIDA");
            }
        }catch(IOException e){
            //EL MONITOR HA CERRADO LA CONEXION O SE HA CAIDO
        }finally{
            if(estacion != null){
                estacion.desconectar();
                guardarEstado();
                System.out.println("LA ESTACION " + estacion.idEstacion + " SE HA DESCONECTADO");
                Auditoria.registrar(estacion.idEstacion, ip, "DESCONEXION", Auditoria.AVISO, null);

                //SI ESTABA REGANDO, SE AVISA AL OPERARIO. EL ENGINE, SIN MONITOR, PARA SOLO Y ENVIA SU FIN (Y CON EL, EL RESUMEN)
                Riego riego = estacion.getRiego();
                if(riego != null){
                    Hilo_Kafka_Central.avisar(productor, dbmg, "PASO", riego.idPeticion, riego.idOperario,
                                              "SE HA PERDIDO LA CONEXION CON LA ESTACION " + estacion.idEstacion);
                }
            }
            try{
                socket_cliente.close();
            }catch(IOException e){
                System.err.println("Error: " + e.toString());
            }
        }
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //ALTA#ID#UBICACION
    //DEVUELVE FALSE SI HAY QUE CORTAR LA CONEXION. YA REGISTRADA NO ES UN ERROR: EL MONITOR SIGUE CON AUTENTICAR
    public boolean alta(String[] split) throws IOException{
        //MENSAJE MAL FORMADO
        if(split.length != 3){
            Auditoria.registrar("DESCONOCIDO", ip, "ALTA_KO", Auditoria.AVISO, "MENSAJE_INVALIDO");
            escribeSocket(socket_cliente, "KO#MENSAJE_INVALIDO");
            return false;
        }

        //HASTA LA CAPA 5 EL ALTA LA HACE CENTRAL; DESPUES, WM_Registry
        Estacion e = new Estacion(split[1], split[2]);

        //YA REGISTRADA
        //putIfAbsent COMPRUEBA Y AÑADE A LA VEZ: DEVUELVE NULL SI LA HA AÑADIDO O LA ESTACION QUE YA ESTABA
        if(registro.putIfAbsent(split[1], e) != null){
            System.out.println("LA ESTACION " + split[1] + " YA ESTABA REGISTRADA");
            escribeSocket(socket_cliente, "KO#YA_REGISTRADA");
            return true;
        }

        //REGISTRO NUEVO
        try{
            dbmg.insertarEstacion(e);
        }catch(SQLException ex){
            //SE DESHACE PARA QUE LA MEMORIA Y LA BBDD DIGAN LO MISMO
            registro.remove(split[1], e);
            System.err.println("NO SE HA PODIDO INSERTAR LA ESTACION EN LA BBDD!!");
            System.err.println("Error: " + ex.toString());
            Auditoria.registrar(split[1], ip, "ALTA_KO", Auditoria.ERROR, "ERROR_BD: " + ex.getMessage());
            escribeSocket(socket_cliente, "KO#ERROR_BD");
            return false;
        }

        System.out.println("SE HA REGISTRADO CORRECTAMENTE LA ESTACION " + split[1] + " EN " + split[2]);
        Auditoria.registrar(split[1], ip, "ALTA", Auditoria.INFO, split[2]);
        escribeSocket(socket_cliente, "OK");
        return true;
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //AUTENTICAR#ID
    //SI VA BIEN, LA ESTACION QUEDA GUARDADA EN this.estacion
    public void autenticar(String[] split) throws IOException{
        //MENSAJE MAL FORMADO
        if(split.length != 2){
            Auditoria.registrar("DESCONOCIDO", ip, "AUTENTICACION_KO", Auditoria.AVISO, "MENSAJE_INVALIDO");
            escribeSocket(socket_cliente, "KO#MENSAJE_INVALIDO");
            return;
        }

        Estacion e = registro.get(split[1]);

        //NO REGISTRADA
        if(e == null){
            System.out.println("LA ESTACION " + split[1] + " NO ESTA REGISTRADA");
            Auditoria.registrar(split[1], ip, "AUTENTICACION_KO", Auditoria.AVISO, "NO_REGISTRADA");
            escribeSocket(socket_cliente, "KO#NO_REGISTRADA");
            return;
        }

        //YA CONECTADA
        //autenticar() COMPRUEBA Y CAMBIA EL ESTADO A LA VEZ, Y GUARDA LA IP DEL MONITOR
        if(!e.autenticar(ip)){
            System.out.println("YA HAY UNA ESTACION " + split[1] + " CONECTADA");
            Auditoria.registrar(split[1], ip, "AUTENTICACION_KO", Auditoria.AVISO, "YA_CONECTADA");
            escribeSocket(socket_cliente, "KO#YA_CONECTADA");
            return;
        }

        //REGISTRADA Y DESCONECTADA: A PARTIR DE AQUI, SI LA CONEXION SE CORTA, EL finally LA DESCONECTA
        estacion = e;
        guardarEstado();

        System.out.println("AUTENTICACION CORRECTA DE " + split[1] + " DESDE " + ip + ": " + e.getEstado());
        Auditoria.registrar(split[1], ip, "AUTENTICACION_OK", Auditoria.INFO, e.getEstado().name());
        escribeSocket(socket_cliente, "OK");

        //UN ENGINE REINICIADO NO RECUERDA QUE ESTABA BLOQUEADO NI QUE HABIA ALERTA DE CLIMA (NO LEE LAS ORDENES ANTIGUAS):
        //SE LE VUELVE A DECIR
        reenviarOrdenes();
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //VIDA#ID#OK O VIDA#ID#KO, CADA SEGUNDO. CENTRAL RESPONDE OK A CADA UNO
    //SI PASAN 3 SEGUNDOS SIN MENSAJE (setSoTimeout DE run()), leeSocket LANZA SocketTimeoutException
    //Y EL finally DE run() DESCONECTA LA ESTACION
    public void vida() throws IOException{
        String cadena;
        String[] split;
        Riego riego;

        while(true){
            cadena = leeSocket(socket_cliente);
            split = cadena.split("#");

            //MENSAJE MAL FORMADO O CON EL ID DE OTRA ESTACION
            if(split.length != 3 || !split[0].equals("VIDA") || !split[1].equals(estacion.idEstacion)){
                System.out.println("MENSAJE INVALIDO DE " + estacion.idEstacion + ": " + cadena);
                escribeSocket(socket_cliente, "KO#MENSAJE_INVALIDO");
                continue;
            }

            switch(split[2]){
                case "KO":
                    //EL MOTOR NO RESPONDE O HA RESPONDIDO KO: FUGA (SOLO SE AVISA Y SE GUARDA AL CAMBIAR)
                    if(estacion.marcarFuga()){
                        System.out.println("LA ESTACION " + estacion.idEstacion + " TIENE UNA FUGA O UNA AVERIA!!");
                        guardarEstado();
                        Auditoria.registrar(estacion.idEstacion, ip, "FUGA", Auditoria.ERROR, null);

                        //SI ESTABA REGANDO, SE PARA EL RIEGO Y SE AVISA AL OPERARIO
                        //(SI EL ENGINE ESTA VIVO, PARA Y ENVIA FIN; SI ESTA CAIDO, ENVIARA EL FIN AL VOLVER)
                        riego = estacion.getRiego();
                        if(riego != null){
                            productor.enviar("ordenes-ws", estacion.idEstacion, "PARAR#" + estacion.idEstacion + "#FUGA");
                            System.out.println("ORDEN PARAR ENVIADA A " + estacion.idEstacion);
                            Hilo_Kafka_Central.avisar(productor, dbmg, "PASO", riego.idPeticion, riego.idOperario,
                                                      "LA ESTACION " + estacion.idEstacion + " TIENE UNA FUGA O UNA AVERIA: SE PARA EL RIEGO");
                        }
                    }
                break;

                case "OK":
                    //SI ESTABA EN FUGA, SE HA RESUELTO
                    if(estacion.fugaResuelta()){
                        System.out.println("LA ESTACION " + estacion.idEstacion + " SE HA RECUPERADO: " + estacion.getEstado());
                        guardarEstado();
                        Auditoria.registrar(estacion.idEstacion, ip, "FUGA_RESUELTA", Auditoria.INFO, estacion.getEstado().name());

                        //EL ENGINE PUEDE HABERSE REINICIADO: SI ESTA BLOQUEADA O CON ALERTA DE CLIMA, SE LE VUELVE A DECIR
                        reenviarOrdenes();
                    }
                break;

                default:
                    System.out.println("MENSAJE INVALIDO DE " + estacion.idEstacion + ": " + cadena);
                    escribeSocket(socket_cliente, "KO#MENSAJE_INVALIDO");
                    continue;
            }

            escribeSocket(socket_cliente, "OK");
        }
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //LO QUE EL ENGINE TIENE QUE SABER Y PUEDE HABER OLVIDADO AL REINICIARSE:
    //  - BLOQUEAR#ID SI ESTA BLOQUEADA
    //  - ALERTA_CLIMA#ID#MOTIVO SI HAY ALERTA DE CLIMA
    public void reenviarOrdenes(){
        if(estacion.estaBloqueada()){
            if(productor.enviar("ordenes-ws", estacion.idEstacion, "BLOQUEAR#" + estacion.idEstacion)){
                System.out.println("ORDEN BLOQUEAR REENVIADA A " + estacion.idEstacion + " (SIGUE FUERA DE SERVICIO)");
            }
        }
        if(estacion.tieneAlertaClima()){
            Hilo_Clima.enviarAlerta(productor, estacion);
        }
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //GUARDA EN LA BBDD EL ESTADO DE LA ESTACION (CON SUS INDICADORES Y SU IP). UN FALLO AL GUARDAR NO CORTA LA CONEXION
    public void guardarEstado(){
        try{
            dbmg.guardarEstacion(estacion);
        }catch(SQLException e){
            System.err.println("NO SE HA PODIDO GUARDAR EL ESTADO DE LA ESTACION " + estacion.idEstacion + " EN LA BBDD!!");
            System.err.println("Error: " + e.toString());
        }
    }
}
