package com.watermanagement.ws.monitor;

import java.io.*;
import java.net.*;
import javax.net.ssl.*;

//HILO QUE MANTIENE LA CONEXION DEL MONITOR CON CENTRAL
//  1. SI EL MONITOR NO TIENE SECRETO: EN MODO AUTOMATICO (SE PASO LA UBICACION) SE DA DE ALTA EN WM_Registry;
//     SI NO, SE PARA Y HAY QUE DARSE DE ALTA DESDE EL MENU
//  2. SI NO TIENE TOKEN O LE HA CADUCADO, PIDE UNO NUEVO AL REGISTRY CON SU SECRETO
//  3. SE CONECTA A CENTRAL POR UN SOCKET TLS CON AUTENTICAR#ID#TOKEN. SI VA BIEN, CENTRAL LE DA LA CLAVE AES (OK#<clave>)
//     Y EL MONITOR LE ENVIA VIDA CADA SEGUNDO
//SI CENTRAL O EL REGISTRY NO RESPONDEN, LO AVISA Y LO VUELVE A INTENTAR CADA 3 SEGUNDOS
//SE PARA SOLO SI LA ESTACION SE DA DE BAJA, O DESDE EL MENU (DESCONECTAR O BAJA)
public class Hilo_Conexion extends Thread{

    public static final long ESPERA = 3000;

    public String ip_central;
    public int puerto_central;
    public String ubicacion;                  //NULL: SIN ALTA AUTOMATICA (SE HACE DESDE EL MENU)

    public volatile boolean activo;           //FALSE: EL HILO TERMINA EN CUANTO PUEDA
    public volatile boolean conectada;        //TRUE MIENTRAS CENTRAL ACEPTA LOS VIDA
    public volatile Socket socket;            //EL SOCKET CON CENTRAL, PARA PODER CERRARLO DESDE EL MENU

    public Hilo_Conexion(String ip_central, int puerto_central, String ubicacion){
        this.ip_central = ip_central;
        this.puerto_central = puerto_central;
        this.ubicacion = ubicacion;
        this.activo = true;
        this.conectada = false;
        this.socket = null;
    }

    //DESDE EL MENU: PARA EL HILO Y CIERRA LA CONEXION CON CENTRAL (CENTRAL VE LA ESTACION DESCONECTADA)
    public void parar(){
        activo = false;
        Socket s = socket;
        if(s != null){
            //FIN ORDENADO DE LA COMUNICACION (SI CENTRAL YA NO ESTA, enviarEot NO HACE NADA)
            Trama.enviarEot(s);
            try{
                s.close();
            }catch(IOException e){
                //YA ESTABA CERRADO
            }
        }
        interrupt();
    }

    public void run(){
        String error;

        while(activo){
            try{
                //1. SECRETO
                if(!WM_WS_M.tieneSecreto()){
                    if(ubicacion == null){
                        System.out.println("LA ESTACION NO ESTA DADA DE ALTA EN WM_REGISTRY: USA LA OPCION 1 DEL MENU");
                        break;
                    }
                    error = WM_WS_M.darDeAlta(ubicacion);
                    if("YA_REGISTRADA".equals(error)){
                        System.out.println("LA ESTACION " + WM_WS_M.id_estacion + " YA ESTA REGISTRADA EN WM_REGISTRY, PERO ESTE MONITOR NO TIENE SU SECRETO");
                        System.out.println("HAY QUE DARLA DE BAJA (POR EJEMPLO DESDE POSTMAN) O USAR OTRO ID");
                        break;
                    }
                    if(error != null){
                        System.out.println("NO SE HA PODIDO DAR DE ALTA LA ESTACION: " + error);
                        esperar();
                        continue;
                    }
                }

                //2. TOKEN
                if(!WM_WS_M.tokenVigente()){
                    error = WM_WS_M.pedirToken();
                    if("NO_REGISTRADA".equals(error)){
                        System.out.println("WM_REGISTRY YA NO RECONOCE LA ESTACION (SE HA DADO DE BAJA): HAY QUE DARLA DE ALTA OTRA VEZ");
                        break;
                    }
                    if(error != null){
                        System.out.println("NO SE HA PODIDO OBTENER UN TOKEN: " + error);
                        esperar();
                        continue;
                    }
                }

            }catch(IOException e){
                //EL REGISTRY NO RESPONDE: LAS ESTACIONES YA CONECTADAS SIGUEN; ESTA LO VUELVE A INTENTAR
                System.out.println("WM_REGISTRY NO RESPONDE (" + e.getMessage() + "): SE REINTENTA EN 3 SEGUNDOS");
                esperar();
                continue;
            }

            //3. CENTRAL. SI DEVUELVE TRUE, SE REINTENTA EN EL ACTO (TOKEN CADUCADO: YA SE HA PEDIDO OTRO)
            if(!central()){
                esperar();
            }
        }

        activo = false;
        conectada = false;
        System.out.println("CONEXION CON CENTRAL PARADA");
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //UNA CONEXION CON CENTRAL: AUTENTICAR#ID#TOKEN Y, SI VA BIEN, VIDA CADA SEGUNDO HASTA QUE SE CORTA
    //DEVUELVE TRUE SI HAY QUE REINTENTAR SIN ESPERAR (EL TOKEN NO VALIA)
    public boolean central(){
        String cadena;
        String id = WM_WS_M.id_estacion;

        //try-with-resources: EL SOCKET SE CIERRA SOLO AL SALIR DEL try, PASE LO QUE PASE
        //SOCKET TLS: SOLO SE ACEPTA EL CERTIFICADO DE LA NUBE, Y TIENE QUE SER PARA LA DIRECCION A LA QUE NOS CONECTAMOS
        //(setEndpointIdentificationAlgorithm("HTTPS"): COMPRUEBA QUE ip_central ESTA EN EL SAN DEL CERTIFICADO, COMO HACE HTTPS)
        try(SSLSocket s = (SSLSocket) WM_WS_M.ssl.getSocketFactory().createSocket(ip_central, puerto_central)){
            socket = s;

            //SI CENTRAL TARDA MAS DE 3 SEGUNDOS EN RESPONDER, leeSocket LANZA SocketTimeoutException (TAMBIEN EN EL SALUDO TLS)
            s.setSoTimeout(3000);

            SSLParameters parametros = s.getSSLParameters();
            parametros.setEndpointIdentificationAlgorithm("HTTPS");
            s.setSSLParameters(parametros);
            s.startHandshake();

            //EL MONITOR ES EL CLIENTE: ABRE LA COMUNICACION CON ENQ Y CENTRAL LE CONTESTA ACK
            Trama.enviarEnq(s);

            WM_WS_M.escribeSocket(s, "AUTENTICAR#" + id + "#" + WM_WS_M.getToken());
            cadena = WM_WS_M.leeSocket(s);

            //OK#<clave>: AUTENTICADA. LA CLAVE AES SE GUARDA PARA PASARSELA AL MOTOR (SI LAS HABIAN REVOCADO, ES UNA NUEVA)
            if(cadena.startsWith("OK#") && cadena.length() > 3){
                WM_WS_M.clave = cadena.substring(3);
                WM_WS_M.claves_revocadas = false;
                cadena = "OK";
            }

            switch(cadena){
                case "OK":
                break;

                case "KO#TOKEN_CADUCADO":
                case "KO#TOKEN_INVALIDO":
                    //SE PIDE OTRO TOKEN AL REGISTRY Y SE VUELVE A INTENTAR
                    System.out.println("CENTRAL NO ACEPTA EL TOKEN (" + cadena.substring(3) + "): SE PIDE UNO NUEVO A WM_REGISTRY");
                    WM_WS_M.olvidarToken();
                    Trama.enviarEot(s);
                    return true;

                case "KO#NO_REGISTRADA":
                    System.out.println("CENTRAL DICE QUE LA ESTACION NO ESTA REGISTRADA (SE HA DADO DE BAJA): HAY QUE DARLA DE ALTA OTRA VEZ");
                    WM_WS_M.olvidarCredenciales();
                    activo = false;
                    Trama.enviarEot(s);
                    return false;

                case "KO#YA_CONECTADA":
                    System.out.println("CENTRAL DICE QUE YA HAY UNA ESTACION " + id + " CONECTADA: SE REINTENTA EN 3 SEGUNDOS");
                    Trama.enviarEot(s);
                    return false;

                default:
                    System.out.println("ERROR EN LA AUTENTICACION: " + cadena + " (SE REINTENTA EN 3 SEGUNDOS)");
                    Trama.enviarEot(s);
                    return false;
            }

            conectada = true;
            System.out.println("AUTENTICACION CORRECTA EN CENTRAL (CANAL TLS: " + s.getSession().getProtocol() + ")!!");
            if(WM_WS_M.clave != null){
                System.out.println("CLAVE AES RECIBIDA DE CENTRAL: SE LE PASA AL MOTOR");
            }

            //BUCLE DE VIDA: CADA SEGUNDO SE ENVIA VIDA#ID#OK O VIDA#ID#KO SEGUN EL MOTOR Y SE ESPERA EL OK DE CENTRAL
            //EL ESTADO SOLO SE MUESTRA POR PANTALLA CUANDO CAMBIA, PARA NO LLENARLA CADA SEGUNDO
            String ultimo_estado = "";
            String estado;

            while(activo){
                if(WM_WS_M.engine_ok){
                    estado = "OK";
                }else{
                    estado = "KO";
                }

                WM_WS_M.escribeSocket(s, "VIDA#" + id + "#" + estado);
                cadena = WM_WS_M.leeSocket(s);

                //LA ESTACION SE HA DADO DE BAJA EN EL REGISTRY MIENTRAS ESTABA CONECTADA
                if(cadena.equals("KO#NO_REGISTRADA")){
                    System.out.println("LA ESTACION SE HA DADO DE BAJA EN WM_REGISTRY: CENTRAL HA CORTADO LA CONEXION");
                    WM_WS_M.olvidarCredenciales();
                    activo = false;
                    return false;
                }
                //CENTRAL HA REVOCADO LAS CLAVES: LA ESTACION SIGUE CONECTADA PERO FUERA DE SERVICIO HASTA QUE SE REAUTENTIQUE
                //SE AVISA UNA SOLA VEZ (CENTRAL LO REPITE EN CADA VIDA). LA CLAVE ANTIGUA YA NO VALE: SE OLVIDA
                if(cadena.equals("KO#CLAVES_REVOCADAS")){
                    if(!WM_WS_M.claves_revocadas){
                        WM_WS_M.claves_revocadas = true;
                        WM_WS_M.clave = null;
                        System.out.println("CENTRAL HA REVOCADO LAS CLAVES DE LA ESTACION: QUEDA FUERA DE SERVICIO");
                        System.out.println("USA LA OPCION 6 DEL MENU (REAUTENTICAR) PARA CONSEGUIR UNA CLAVE NUEVA");
                    }
                }else if(!cadena.equals("OK")){
                    System.out.println("RESPUESTA INESPERADA DE CENTRAL: " + cadena);
                }

                if(!estado.equals(ultimo_estado)){
                    if(estado.equals("OK")){
                        System.out.println("ESTADO ENVIADO A CENTRAL: OK (MOTOR FUNCIONANDO)");
                    }else{
                        System.out.println("ESTADO ENVIADO A CENTRAL: KO (MOTOR CAIDO O AVERIADO)");
                    }
                    ultimo_estado = estado;
                }

                Thread.sleep(1000);
            }

        }catch(SSLException e){
            //EL SERVIDOR NO TIENE NUESTRO CERTIFICADO (O NO ES PARA ESA DIRECCION): NO ES CENTRAL, O NO HABLA TLS
            if(activo){
                System.err.println("NO SE HA PODIDO ESTABLECER EL CANAL SEGURO CON WM_CENTRAL!! (" + e.getMessage() + ")");
            }
        }catch(IOException e){
            if(!activo){
                //LO HA CERRADO EL MENU: NO ES UN ERROR
            }else if(conectada){
                System.err.println("SE HA PERDIDO LA CONEXION CON WM_CENTRAL!!");
            }else{
                System.err.println("IMPOSIBLE CONECTAR CON WM_CENTRAL!!");
                System.err.println("Error: " + e.toString());
            }
        }catch(InterruptedException e){
            //LO HA PARADO EL MENU
        }finally{
            conectada = false;
            socket = null;
        }

        //ESPERAR 3 SEGUNDOS ANTES DE REINTENTAR: CENTRAL TARDA HASTA 3 SEGUNDOS EN DARSE CUENTA
        //DE QUE NOS HEMOS IDO, Y SI VOLVEMOS ANTES RESPONDERIA KO#YA_CONECTADA
        if(activo){
            System.out.println("REINTENTANDO EN 3 SEGUNDOS...");
        }
        return false;
    }

    public void esperar(){
        try{
            Thread.sleep(ESPERA);
        }catch(InterruptedException e){
            //LO HA PARADO EL MENU: EL BUCLE LO VE EN activo
        }
    }
}
