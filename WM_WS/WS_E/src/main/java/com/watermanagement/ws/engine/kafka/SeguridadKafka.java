package com.watermanagement.ws.engine.kafka;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.Base64;
import java.util.Properties;

//EXTRA: SEGURIDAD DE KAFKA EN LA PUERTA EXTERNA (LA DE LOS PCs DEL LABORATORIO). ES IGUAL EN ENGINE Y FO: SOLO CAMBIA EL package
//  - SSL/TLS: LA CONEXION CON KAFKA VA CIFRADA Y SOLO SE CONFIA EN EL CERTIFICADO DE LA NUBE (servidor.crt, EL MISMO DEL
//    REGISTRY Y DE CENTRAL). JAVA COMPRUEBA ADEMAS QUE LA DIRECCION DE KAFKA ESTA EN EL CERTIFICADO
//  - SASL/PLAIN: CADA CLIENTE SE AUTENTICA CON UN USUARIO Y UNA CONTRASEÑA (estacion PARA LOS ENGINES, operario PARA LOS FO)
//  - ACL (EN EL BROKER): CADA USUARIO SOLO PUEDE LEER Y ESCRIBIR SUS TOPICS (UN FO NO PUEDE ENVIAR ORDENES A UNA ESTACION)
//SE ACTIVA SOLO SI ESTAN WM_KAFKA_USUARIO Y WM_KAFKA_CLAVE (FICHERO secretos.env DE LA CARPETA, QUE NO SE SUBE A GITHUB)
//SIN ELLAS, TODO VA COMO ANTES (PLAINTEXT)
//  WM_KAFKA_USUARIO   estacion U operario
//  WM_KAFKA_CLAVE     SU CONTRASEÑA (LA MISMA QUE EN secretos.env DE LA NUBE)
//  WM_KAFKA_CA        CERTIFICADO EN EL QUE SE CONFIA (POR DEFECTO servidor.crt; EN DOCKER /certificados/servidor.crt)
public class SeguridadKafka{

    private static boolean avisado = false;

    //AÑADE A LAS PROPIEDADES DE UN PRODUCTOR, CONSUMIDOR O Admin LO NECESARIO PARA SASL_SSL (SI ESTA CONFIGURADO)
    //SI FALTA EL CERTIFICADO, EL PROGRAMA NO PUEDE CONECTAR: SE AVISA Y SE TERMINA (MEJOR QUE REINTENTAR SIN FIN)
    public static synchronized void aplicar(Properties props){
        String usuario = entorno("WM_KAFKA_USUARIO");
        String clave = entorno("WM_KAFKA_CLAVE");
        if(usuario == null || clave == null){
            if(!avisado){
                System.out.println("KAFKA SIN SEGURIDAD (PLAINTEXT): NO ESTAN WM_KAFKA_USUARIO Y WM_KAFKA_CLAVE");
                System.out.println("(SI KAFKA TIENE LA SEGURIDAD ACTIVADA, FALTA EL FICHERO secretos.env DE ESTA CARPETA Y NO SE PODRA CONECTAR)");
                avisado = true;
            }
            return;
        }

        String ruta_ca = entorno("WM_KAFKA_CA");
        if(ruta_ca == null){
            ruta_ca = "servidor.crt";
        }
        String pem;
        try{
            pem = pem(Path.of(ruta_ca));
        }catch(IOException e){
            System.err.println("NO SE PUEDE LEER EL CERTIFICADO DE KAFKA " + ruta_ca + "!! (WM_KAFKA_CA)");
            System.err.println("Error: " + e.toString());
            System.exit(1);
            return;
        }

        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.mechanism", "PLAIN");
        props.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"" + escapar(usuario)
                                      + "\" password=\"" + escapar(clave) + "\";");
        props.put("ssl.truststore.type", "PEM");
        props.put("ssl.truststore.certificates", pem);

        if(!avisado){
            System.out.println("KAFKA CON SEGURIDAD: SASL_SSL COMO " + usuario + ", CONFIANDO SOLO EN " + ruta_ca);
            avisado = true;
        }
    }

    //EL CERTIFICADO EN FORMATO PEM (servidor.crt SE EXPORTA CON -rfc; SI ESTUVIERA EN BINARIO (DER) SE CONVIERTE)
    public static String pem(Path ruta) throws IOException{
        byte[] bytes = Files.readAllBytes(ruta);
        String texto = new String(bytes, StandardCharsets.US_ASCII);
        if(texto.contains("-----BEGIN CERTIFICATE-----")){
            return texto.substring(texto.indexOf("-----BEGIN CERTIFICATE-----")).trim();
        }
        return "-----BEGIN CERTIFICATE-----\n" + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(bytes)
               + "\n-----END CERTIFICATE-----";
    }

    private static String entorno(String nombre){
        String valor = System.getenv(nombre);
        return (valor == null || valor.isBlank()) ? null : valor.trim();
    }

    //DENTRO DE LA CONFIGURACION JAAS, LAS COMILLAS Y LAS BARRAS DE LA CONTRASEÑA SE ESCAPAN
    private static String escapar(String texto){
        return texto.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
