package com.watermanagement.central.seguridad;

import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import javax.crypto.KeyGenerator;

//CLAVES SIMETRICAS AES-256 DE LAS ESTACIONES: UNA DISTINTA POR ESTACION
//LA GENERA CENTRAL LA PRIMERA VEZ QUE LA ESTACION SE AUTENTICA, LA GUARDA EN LA BD (TABLA claves) Y SE LA ENTREGA AL MONITOR
//DENTRO DEL SOCKET TLS (OK#<clave>). LA CLAVE NUNCA VA EN EL CODIGO, NI EN CLARO POR LA RED, NI A LA AUDITORIA
//EN LA CAPA 7 CIFRA LOS MENSAJES DE KAFKA ENTRE CENTRAL Y EL ENGINE DE ESA ESTACION
public class ClavesAES{

    //CLAVE NUEVA: 256 BITS ALEATORIOS (KeyGenerator USA UN GENERADOR SEGURO) EN BASE64 (44 CARACTERES, SIN #)
    public static String nueva(){
        try{
            KeyGenerator generador = KeyGenerator.getInstance("AES");
            generador.init(256);
            return Base64.getEncoder().encodeToString(generador.generateKey().getEncoded());
        }catch(NoSuchAlgorithmException e){
            throw new IllegalStateException("AES NO DISPONIBLE", e);
        }
    }
}
