package com.watermanagement.central;

import java.io.IOException;
import java.net.Socket;
import java.util.Map;
import javax.net.ssl.*;

import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.kafka.ProductorKafka;

//HILO QUE ACEPTA LAS CONEXIONES DE LOS MONITORS. CADA MONITOR SE ATIENDE EN SU PROPIO Hilo_Central:
//ASI CENTRAL ES UN SERVIDOR CONCURRENTE Y SIGUE ACEPTANDO ESTACIONES MIENTRAS ATIENDE A LAS DEMAS
//EL SOCKET ES TLS (SSLServerSocket CON EL CERTIFICADO DE LA NUBE): TODO LO QUE VIAJA (TOKEN, CLAVE AES, VIDA) VA CIFRADO
//LAS TRAMAS <STX><DATOS><ETX><LRC> NO CAMBIAN: VAN POR DENTRO DEL CANAL CIFRADO
public class Hilo_Acept_Sock extends Thread{

    public int puerto;
    public DatabaseManager dbmg;
    public Map<String, Estacion> registro;
    public ProductorKafka productor; //SE LO PASA A CADA Hilo_Central (PARA ENVIAR PARAR, BLOQUEAR Y PASO)
    public SSLContext ssl;           //EL CERTIFICADO DE LA NUBE (seguridad.AlmacenTLS)

    public Hilo_Acept_Sock(int puerto, DatabaseManager dbmg, Map<String, Estacion> registro, ProductorKafka productor, SSLContext ssl){
        this.puerto = puerto;
        this.dbmg = dbmg;
        this.registro = registro;
        this.productor = productor;
        this.ssl = ssl;
    }

    public void run(){
        SSLServerSocket socket_servidor;

        //SI EL PUERTO ESTA OCUPADO, NINGUN MONITOR PUEDE CONECTARSE: SE TERMINA EL PROGRAMA
        //EL SALUDO TLS NO SE HACE AQUI SINO CON LA PRIMERA LECTURA, EN EL Hilo_Central DE CADA MONITOR:
        //ASI UN CLIENTE LENTO O QUE NO HABLA TLS NO BLOQUEA AL ACEPTADOR
        try{
            socket_servidor = (SSLServerSocket) ssl.getServerSocketFactory().createServerSocket(puerto);
        }catch(IOException e){
            System.err.println("NO SE PUEDE ESCUCHAR A LOS MONITORS EN EL PUERTO " + puerto + "!!");
            System.err.println("Error: " + e.toString());
            System.exit(1);
            return;
        }

        System.out.println("SE HA CREADO EL HILO ACEPTADOR CORRECTAMENTE Y ESTOY A LA ESPERA DE NUEVAS CONEXIONES (TLS)");

        while(true){
            //UN FALLO AL ACEPTAR UNA CONEXION NO PUEDE DEJAR A CENTRAL SIN ACEPTAR LAS SIGUIENTES
            try{
                Socket socket_cliente = socket_servidor.accept();
                System.out.println("SE ACABA DE CREAR UNA CONEXION!!");
                Thread hilo = new Hilo_Central(socket_cliente, dbmg, registro, productor);
                hilo.start();
            }catch(IOException e){
                System.err.println("Error: " + e.toString());
            }
        }
    }
}
