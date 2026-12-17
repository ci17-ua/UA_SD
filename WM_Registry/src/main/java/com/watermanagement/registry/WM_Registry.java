package com.watermanagement.registry;

import java.io.*;
import java.security.KeyStore;
import java.sql.SQLException;
import javax.net.ssl.*;

import com.watermanagement.registry.auditoria.Auditoria;
import com.watermanagement.registry.db.ConsultasRegistry;
import com.watermanagement.registry.db.EsquemaBD;

//WM_REGISTRY: ALTA, BAJA, CONSULTA Y TOKENS DE LAS ESTACIONES, POR HTTPS (PUERTO 8443 POR DEFECTO)
//NO HABLA CON CENTRAL: ESCRIBE EN LA BD COMPARTIDA (TABLAS estaciones Y credenciales) Y CENTRAL LO LEE DE AHI
//SI EL REGISTRY SE CAE, EL RIEGO SIGUE: LAS ESTACIONES YA AUTENTICADAS NO LO NECESITAN
//
//CONFIGURACION (NADA FIJO EN EL CODIGO):
//  primer argumento         PUERTO (POR DEFECTO 8443)
//  WM_DB_PATH               BD COMPARTIDA (POR DEFECTO watermanagement.db; EN DOCKER /data/watermanagement.db)
//  WM_AUDITORIA_PATH        FICHERO DE AUDITORIA (POR DEFECTO auditoria_WM_Registry.jsonl)
//  WM_KEYSTORE              ALMACEN PKCS12 CON EL CERTIFICADO Y SU CLAVE PRIVADA (POR DEFECTO servidor.p12)
//  WM_KEYSTORE_PASSWORD     SU CONTRASEÑA (OBLIGATORIA: VA EN secretos.env, QUE NO SE SUBE A GITHUB)
//  WM_TOKEN_MINUTOS         MINUTOS QUE DURA UN TOKEN (POR DEFECTO 5)
//  WM_CERTIFICADO_OBLIGATORIO  true: EL ALTA EXIGE EL CERTIFICADO DE LA ESTACION (POR DEFECTO false: POSTMAN PUEDE DAR ALTAS SIN EL)
public class WM_Registry{

    public static final int PUERTO = 8443;
    public static final long MINUTOS_TOKEN = 5;

    public static void main(String args[]){

        //--------------------------------------------------------------------------------------------------------------------------------
        //CONFIGURACION
        int puerto = PUERTO;
        long minutos_token = MINUTOS_TOKEN;
        try{
            if(args.length >= 1){
                puerto = Integer.parseInt(args[0]);
            }
            String minutos = System.getenv("WM_TOKEN_MINUTOS");
            if(minutos != null && !minutos.isBlank()){
                minutos_token = Long.parseLong(minutos.trim());
            }
        }catch(NumberFormatException e){
            System.err.println("EL PUERTO Y WM_TOKEN_MINUTOS TIENEN QUE SER NUMEROS!!");
            System.err.println("USO: [/puerto (por defecto " + PUERTO + ")]");
            System.exit(1);
        }

        String ruta_bd = System.getenv().getOrDefault("WM_DB_PATH", "watermanagement.db");
        String ruta_auditoria = System.getenv().getOrDefault("WM_AUDITORIA_PATH", "auditoria_WM_Registry.jsonl");
        String ruta_almacen = System.getenv().getOrDefault("WM_KEYSTORE", "servidor.p12");
        String clave_almacen = System.getenv("WM_KEYSTORE_PASSWORD");
        boolean certificado_obligatorio = "true".equalsIgnoreCase(System.getenv().getOrDefault("WM_CERTIFICADO_OBLIGATORIO", "false").trim());

        System.out.println("El registry escucha por HTTPS en el puerto: " + puerto);
        System.out.println("Base de datos: " + ruta_bd);
        System.out.println("Fichero de auditoria: " + ruta_auditoria);
        System.out.println("Certificado: " + ruta_almacen);
        System.out.println("Los tokens duran " + minutos_token + " minutos");
        System.out.println("Certificado de la estacion en el alta: " + (certificado_obligatorio ? "OBLIGATORIO" : "OPCIONAL (si se presenta, se fija)"));

        //--------------------------------------------------------------------------------------------------------------------------------
        //CERTIFICADO: SIN EL NO HAY HTTPS, ASI QUE SI FALTA O LA CONTRASEÑA NO ES CORRECTA EL REGISTRY NO ARRANCA
        SSLContext ssl = null;
        if(clave_almacen == null || clave_almacen.isEmpty()){
            System.err.println("FALTA LA VARIABLE WM_KEYSTORE_PASSWORD CON LA CONTRASEÑA DEL CERTIFICADO!! (VA EN secretos.env)");
            System.exit(1);
        }
        try{
            ssl = crearSSL(ruta_almacen, clave_almacen.toCharArray());
        }catch(Exception e){
            System.err.println("NO SE HA PODIDO CARGAR EL CERTIFICADO " + ruta_almacen + "!! (¿EXISTE? ¿ES CORRECTA LA CONTRASEÑA?)");
            System.err.println("Error: " + e.toString());
            System.exit(1);
        }

        //--------------------------------------------------------------------------------------------------------------------------------
        //BD COMPARTIDA: CREA LAS TABLAS QUE FALTEN (CUALQUIER MODULO PUEDE SER EL PRIMERO EN ABRIRLA)
        //SI AHORA NO RESPONDE, EL REGISTRY ARRANCA IGUAL: CADA PETICION LO VUELVE A INTENTAR (Y RESPONDE 503 MIENTRAS TANTO)
        try{
            EsquemaBD.crear(ruta_bd);
            System.out.println("SE HA ABIERTO LA BASE DE DATOS CORRECTAMENTE!!");
        }catch(SQLException e){
            System.err.println("LA BASE DE DATOS NO RESPONDE: SE VOLVERA A INTENTAR CON CADA PETICION");
            System.err.println("Error: " + e.toString());
        }
        Auditoria.iniciar(ruta_bd, ruta_auditoria);

        //--------------------------------------------------------------------------------------------------------------------------------
        //SERVIDOR HTTPS (SUS PROPIOS HILOS ATIENDEN LAS PETICIONES: EL main PUEDE TERMINAR)
        try{
            ServidorRegistry servidor = new ServidorRegistry(new ConsultasRegistry(ruta_bd), minutos_token);
            servidor.certificado_obligatorio = certificado_obligatorio;
            servidor.arrancar(puerto, ssl);
        }catch(IOException e){
            System.err.println("NO SE PUEDE ESCUCHAR EN EL PUERTO " + puerto + "!!");
            System.err.println("Error: " + e.toString());
            System.exit(1);
        }
        System.out.println("WM_REGISTRY ESPERANDO PETICIONES EN https://<IP>:" + puerto + ServidorRegistry.RUTA);
    }

    //SSLContext CON EL CERTIFICADO Y LA CLAVE PRIVADA DEL ALMACEN PKCS12 (LO GENERA keytool, VER certificados/LEEME.md)
    //Y LA CONFIANZA EN LOS CERTIFICADOS AUTOFIRMADOS DE LAS ESTACIONES (EXTRA: CertificadoCliente)
    public static SSLContext crearSSL(String ruta, char[] clave) throws Exception{
        KeyStore almacen = KeyStore.getInstance("PKCS12");
        try(InputStream entrada = new FileInputStream(ruta)){
            almacen.load(entrada, clave);
        }

        KeyManagerFactory claves = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        claves.init(almacen, clave);

        SSLContext ssl = SSLContext.getInstance("TLS");
        ssl.init(claves.getKeyManagers(), new TrustManager[]{new CertificadoCliente.ConfianzaEstaciones()}, null);
        return ssl;
    }
}
