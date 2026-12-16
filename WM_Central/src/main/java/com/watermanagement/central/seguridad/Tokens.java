package com.watermanagement.central.seguridad;

import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.Instant;
import java.util.HexFormat;

//COMPROBACION DEL TOKEN QUE PRESENTA EL MONITOR EN AUTENTICAR#ID#TOKEN
//EL TOKEN LO EMITE WM_Registry, QUE SOLO GUARDA EN LA BD SU SHA-256 Y CUANDO CADUCA (TABLA credenciales):
//CENTRAL CALCULA EL SHA-256 DEL TOKEN RECIBIDO Y LO COMPARA CON EL GUARDADO (LA MISMA FUNCION QUE EN EL REGISTRY)
public class Tokens{

    //SHA-256 EN HEXADECIMAL
    public static String sha256(String texto){
        try{
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(texto.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        }catch(NoSuchAlgorithmException e){
            throw new IllegalStateException("SHA-256 NO DISPONIBLE", e);
        }
    }

    //TRUE SI EL TOKEN CORRESPONDE AL HASH GUARDADO
    //MessageDigest.isEqual COMPARA SIEMPRE ENTERO (TARDA LO MISMO ACIERTE O FALLE): ASI NO SE PUEDE ADIVINAR EL HASH POR LO QUE TARDA
    public static boolean coincide(String token, String hash_guardado){
        if(token == null || hash_guardado == null){
            return false;
        }
        return MessageDigest.isEqual(sha256(token).getBytes(StandardCharsets.US_ASCII),
                                     hash_guardado.getBytes(StandardCharsets.US_ASCII));
    }

    //TRUE SI LA FECHA DE CADUCIDAD (FORMATO DE LA BD) YA HA PASADO. UNA FECHA QUE NO SE PUEDE LEER CUENTA COMO CADUCADA
    public static boolean caducado(String caduca){
        try{
            return !Instant.parse(caduca).isAfter(Instant.now());
        }catch(RuntimeException e){
            return true;
        }
    }
}
