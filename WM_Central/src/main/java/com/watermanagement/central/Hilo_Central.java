package com.watermanagement.central;

import java.net.*;
import java.sql.SQLException;
import java.util.*;

import com.watermanagement.central.auditoria.Auditoria;
import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.kafka.ProductorKafka;
import com.watermanagement.central.seguridad.ClavesAES;
import com.watermanagement.central.seguridad.Tokens;

import java.io.*;
import javax.net.ssl.SSLException;

//HILO QUE ATIENDE A UN MONITOR (UNO POR CONEXION), POR UN SOCKET TLS
//  - AUTENTICAR#ID#TOKEN: EL TOKEN LO HA DADO WM_Registry Y CENTRAL LO COMPRUEBA EN LA BD (TABLA credenciales)
//    SI ES CORRECTO RESPONDE OK#<clave>: LA CLAVE AES DE LA ESTACION, QUE EL MONITOR LE PASA A SU ENGINE
//  - DESPUES, UN VIDA CADA SEGUNDO HASTA QUE EL MONITOR SE VA, SE CAE O LA ESTACION SE DA DE BAJA
//EL ALTA YA NO VA POR AQUI: SE HACE EN WM_Registry POR HTTPS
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
            //VALE PARA LA AUTENTICACION Y LOS MENSAJES DE VIDA
            socket_cliente.setSoTimeout(3000);

            //EL MONITOR ABRE LA COMUNICACION CON ENQ Y CENTRAL LE CONTESTA ACK
            Trama.esperarEnq(socket_cliente);

            cadena = leeSocket(socket_cliente);
            split = cadena.split("#");

            //EL PRIMER MENSAJE TIENE QUE SER AUTENTICAR (UN ALTA DE LA RELEASE 1 CAE AQUI COMO MENSAJE INVALIDO)
            if(split[0].equals("AUTENTICAR")){
                autenticar(split);
            }else{
                System.out.println("MENSAJE INVALIDO (EL ALTA SE HACE EN WM_Registry): " + cadena);
                Auditoria.registrar("DESCONOCIDO", ip, "AUTENTICACION_KO", Auditoria.AVISO, "MENSAJE_INVALIDO: " + split[0]);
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
        }catch(SSLException e){
            //EL CLIENTE NO HABLA TLS, O NO HA ACEPTADO NUESTRO CERTIFICADO
            System.out.println("CONEXION RECHAZADA DESDE " + ip + ": NO SE HA PODIDO ESTABLECER EL CANAL SEGURO (" + e.getMessage() + ")");
            if(estacion == null){
                Auditoria.registrar("DESCONOCIDO", ip, "AUTENTICACION_KO", Auditoria.AVISO, "SIN TLS: " + e.getMessage());
            }
        }catch(IOException e){
            //EL MONITOR HA CERRADO LA CONEXION O SE HA CAIDO
        }finally{
            if(estacion != null){
                estacion.desconectar();
                guardarEstado();
                System.out.println("LA ESTACION " + estacion.idEstacion + " SE HA DESCONECTADO");
                Auditoria.registrar(estacion.idEstacion, ip, "DESCONEXION", Auditoria.AVISO, null);

                //SI ESTABA REGANDO, SE AVISA AL OPERARIO. EL ENGINE SIGUE VIVO: TERMINA EL RIEGO Y ENVIA SU FIN POR KAFKA (Y CON EL, EL RESUMEN)
                //SI EL ENGINE TAMBIEN HA CAIDO, EL RIEGO SE CIERRA CUANDO VUELVA (SU FICHERO riego-<ID>.txt)
                Riego riego = estacion.getRiego();
                if(riego != null){
                    Hilo_Kafka_Central.avisar(productor, dbmg, "PASO", riego.idPeticion, riego.idOperario,
                                              "SE HA PERDIDO LA CONEXION CON EL MONITOR DE " + estacion.idEstacion
                                              + ": EL RIEGO EN CURSO SIGUE HASTA SU FIN");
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
    //AUTENTICAR#ID#TOKEN
    //RESPUESTAS: OK, KO#NO_REGISTRADA, KO#TOKEN_INVALIDO, KO#TOKEN_CADUCADO, KO#YA_CONECTADA, KO#ERROR_BD O KO#MENSAJE_INVALIDO
    //CON TOKEN_CADUCADO O TOKEN_INVALIDO EL MONITOR PIDE OTRO AL REGISTRY CON SU SECRETO Y LO VUELVE A INTENTAR
    //SI VA BIEN, LA ESTACION QUEDA GUARDADA EN this.estacion
    public void autenticar(String[] split) throws IOException{
        //MENSAJE MAL FORMADO
        if(split.length != 3){
            Auditoria.registrar("DESCONOCIDO", ip, "AUTENTICACION_KO", Auditoria.AVISO, "MENSAJE_INVALIDO");
            escribeSocket(socket_cliente, "KO#MENSAJE_INVALIDO");
            return;
        }
        String id = split[1];
        String token = split[2];

        //LAS CREDENCIALES Y, SI HACE FALTA, LA ESTACION SE LEEN DE LA BD
        //(UNA ESTACION DADA DE ALTA EN EL REGISTRY HACE UN MOMENTO PUEDE NO ESTAR TODAVIA EN MEMORIA: SE CARGA AHORA)
        String[] credenciales;
        Estacion e;
        try{
            credenciales = dbmg.credenciales(id);
            e = registro.get(id);
            if(e == null && credenciales != null){
                Estacion nueva = dbmg.cargarEstacion(id);
                if(nueva != null){
                    e = registro.putIfAbsent(id, nueva);
                    if(e == null){
                        e = nueva;
                        System.out.println("NUEVA ESTACION DADA DE ALTA EN WM_REGISTRY: " + id + " (" + nueva.ubicacion + ")");
                    }
                }
            }
        }catch(SQLException ex){
            System.err.println("NO SE PUEDEN COMPROBAR LAS CREDENCIALES DE " + id + " EN LA BBDD!!");
            System.err.println("Error: " + ex.toString());
            Auditoria.registrar(id, ip, "AUTENTICACION_KO", Auditoria.ERROR, "ERROR_BD");
            escribeSocket(socket_cliente, "KO#ERROR_BD");
            return;
        }

        //NO REGISTRADA (O DADA DE ALTA EN LA RELEASE 1, SIN CREDENCIALES)
        if(e == null || credenciales == null){
            System.out.println("LA ESTACION " + id + " NO ESTA REGISTRADA EN WM_REGISTRY");
            Auditoria.registrar(id, ip, "AUTENTICACION_KO", Auditoria.AVISO, "NO_REGISTRADA");
            escribeSocket(socket_cliente, "KO#NO_REGISTRADA");
            return;
        }

        //TOKEN QUE NO ES EL ULTIMO QUE DIO EL REGISTRY
        if(!Tokens.coincide(token, credenciales[0])){
            System.out.println("TOKEN INVALIDO DE " + id + " (" + ip + ")");
            Auditoria.registrar(id, ip, "AUTENTICACION_KO", Auditoria.AVISO, "TOKEN_INVALIDO");
            escribeSocket(socket_cliente, "KO#TOKEN_INVALIDO");
            return;
        }

        //TOKEN CORRECTO PERO CADUCADO
        if(Tokens.caducado(credenciales[1])){
            System.out.println("TOKEN CADUCADO DE " + id + " (CADUCO " + credenciales[1] + ")");
            Auditoria.registrar(id, ip, "AUTENTICACION_KO", Auditoria.AVISO, "TOKEN_CADUCADO");
            escribeSocket(socket_cliente, "KO#TOKEN_CADUCADO");
            return;
        }

        //CLAVE AES DE LA ESTACION: LA QUE YA TENIA EN LA BD, O UNA NUEVA (LA PRIMERA VEZ O DESPUES DE REVOCARLA)
        //SE OBTIENE ANTES DE CONECTARLA: SIN CLAVE NO PODRIA ENTENDERSE CON SU ENGINE
        String clave;
        try{
            clave = dbmg.clave(id);
            if(clave == null){
                clave = ClavesAES.nueva();
                dbmg.guardarClave(id, clave);
                System.out.println("CLAVE AES NUEVA PARA " + id);
                Auditoria.registrar(id, ip, "CLAVE_GENERADA", Auditoria.INFO, "AES-256");
            }
        }catch(SQLException ex){
            System.err.println("NO SE PUEDE OBTENER LA CLAVE AES DE " + id + " DE LA BBDD!!");
            System.err.println("Error: " + ex.toString());
            Auditoria.registrar(id, ip, "AUTENTICACION_KO", Auditoria.ERROR, "ERROR_BD (CLAVE)");
            escribeSocket(socket_cliente, "KO#ERROR_BD");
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

        //REGISTRADA, CON TOKEN VALIDO Y DESCONECTADA: A PARTIR DE AQUI, SI LA CONEXION SE CORTA, EL finally LA DESCONECTA
        estacion = e;
        e.clave = clave;

        //SI TENIA LAS CLAVES REVOCADAS, YA TIENE UNA NUEVA (LA ANTERIOR SE BORRO AL REVOCARLA): VUELVE A ESTAR EN SERVICIO
        if(e.claveNueva()){
            e.claveAnterior = null;
            System.out.println("LA ESTACION " + id + " TENIA LAS CLAVES REVOCADAS: SE LE HA DADO UNA CLAVE NUEVA");
            Auditoria.registrar(id, ip, "CLAVES_RENOVADAS", Auditoria.INFO, null);
        }
        guardarEstado();

        System.out.println("AUTENTICACION CORRECTA DE " + id + " DESDE " + ip + ": " + e.getEstado());
        Auditoria.registrar(id, ip, "AUTENTICACION_OK", Auditoria.INFO, e.getEstado().name());

        //OK#<clave>: LA CLAVE VIAJA DENTRO DEL CANAL TLS, NUNCA EN CLARO
        escribeSocket(socket_cliente, "OK#" + clave);

        //UN ENGINE REINICIADO NO RECUERDA QUE ESTABA BLOQUEADO NI QUE HABIA ALERTA DE CLIMA (NO LEE LAS ORDENES ANTIGUAS):
        //SE LE VUELVE A DECIR
        reenviarOrdenes();
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //VIDA#ID#OK O VIDA#ID#KO, CADA SEGUNDO. CENTRAL RESPONDE OK A CADA UNO
    //SI PASAN 3 SEGUNDOS SIN MENSAJE (setSoTimeout DE run()), leeSocket LANZA SocketTimeoutException
    //Y EL finally DE run() DESCONECTA LA ESTACION
    //SI LA ESTACION SE HA DADO DE BAJA EN EL REGISTRY, SE RESPONDE KO#NO_REGISTRADA Y SE CORTA LA CONEXION
    public void vida() throws IOException{
        String cadena;
        String[] split;
        Riego riego;

        while(true){
            cadena = leeSocket(socket_cliente);
            split = cadena.split("#");

            if(estacion.dadaDeBaja){
                System.out.println("LA ESTACION " + estacion.idEstacion + " SE HA DADO DE BAJA EN WM_REGISTRY: SE CORTA LA CONEXION");
                escribeSocket(socket_cliente, "KO#NO_REGISTRADA");
                return;
            }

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
                            CanalWS.enviar(estacion, "PARAR#" + estacion.idEstacion + "#FUGA");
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

            //CON LAS CLAVES REVOCADAS SE RESPONDE KO#CLAVES_REVOCADAS: EL MONITOR TIENE QUE VOLVER A AUTENTICARSE
            if(estacion.tieneClavesRevocadas()){
                escribeSocket(socket_cliente, "KO#CLAVES_REVOCADAS");
            }else{
                escribeSocket(socket_cliente, "OK");
            }
        }
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //LO QUE EL ENGINE TIENE QUE SABER Y PUEDE HABER OLVIDADO AL REINICIARSE:
    //  - BLOQUEAR#ID SI ESTA BLOQUEADA
    //  - ALERTA_CLIMA#ID#MOTIVO SI HAY ALERTA DE CLIMA
    public void reenviarOrdenes(){
        if(estacion.estaBloqueada()){
            if(CanalWS.enviar(estacion, "BLOQUEAR#" + estacion.idEstacion)){
                System.out.println("ORDEN BLOQUEAR REENVIADA A " + estacion.idEstacion + " (SIGUE FUERA DE SERVICIO)");
            }
        }
        if(estacion.tieneAlertaClima()){
            Hilo_Clima.enviarAlerta(estacion);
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