package com.watermanagement.central.seguridad;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.Base64;
import javax.crypto.*;
import javax.crypto.spec.*;

//CIFRADO SIMETRICO DE LOS MENSAJES DE KAFKA ENTRE CENTRAL Y CADA ENGINE: AES-256 EN MODO GCM
//LA MISMA CLASE ESTA EN EL ENGINE (SOLO CAMBIA LA LINEA package)
//
//POR QUE AES-GCM:
//  - AES ES EL ESTANDAR DE CIFRADO SIMETRICO (RAPIDO Y SIN DEBILIDADES CONOCIDAS CON CLAVES DE 256 BITS)
//  - GCM ADEMAS AUTENTICA: CADA MENSAJE LLEVA UNA ETIQUETA DE 128 BITS. SI EL MENSAJE SE HA MODIFICADO O SE HA CIFRADO
//    CON OTRA CLAVE, AL DESCIFRAR FALLA (AEADBadTagException) EN VEZ DE DEVOLVER BASURA. ASI SE DETECTA UNA CLAVE CAMBIADA
//  - EL ID DE LA ESTACION VA COMO "DATOS ADICIONALES AUTENTICADOS" (AAD): NO SE CIFRA, PERO FORMA PARTE DE LA ETIQUETA.
//    UN MENSAJE DE WS-01 NO SE PUEDE HACER PASAR POR UNO DE WS-02 AUNQUE ALGUIEN CAMBIE LA CLAVE DEL MENSAJE DE KAFKA
//  - CADA MENSAJE USA UN IV (VECTOR DE INICIALIZACION) ALEATORIO DE 12 BYTES: EL MISMO TEXTO CIFRADO DOS VECES DA DOS
//    RESULTADOS DISTINTOS, Y NUNCA SE REPITE EL PAR CLAVE + IV (CONDICION PARA QUE GCM SEA SEGURO)
//
//FORMATO DEL VALOR DEL MENSAJE: Base64( IV (12 BYTES) + TEXTO CIFRADO + ETIQUETA (16 BYTES) )
//LA CLAVE DEL MENSAJE DE KAFKA (EL ID DE LA ESTACION) VA EN CLARO: ASI SE SABE CON QUE CLAVE AES HAY QUE DESCIFRARLO
public class Cifrado{

    public static final String ALGORITMO = "AES/GCM/NoPadding";
    public static final int BYTES_IV = 12;
    public static final int BITS_ETIQUETA = 128;

    private static final SecureRandom aleatorio = new SecureRandom();

    //clave: LA CLAVE AES EN BASE64. id: LA ESTACION (AAD)
    public static String cifrar(String texto, String clave, String id) throws GeneralSecurityException{
        byte[] iv = new byte[BYTES_IV];
        aleatorio.nextBytes(iv);

        Cipher cifrador = Cipher.getInstance(ALGORITMO);
        cifrador.init(Cipher.ENCRYPT_MODE, claveAES(clave), new GCMParameterSpec(BITS_ETIQUETA, iv));
        cifrador.updateAAD(id.getBytes(StandardCharsets.UTF_8));
        byte[] cifrado = cifrador.doFinal(texto.getBytes(StandardCharsets.UTF_8));

        return Base64.getEncoder().encodeToString(ByteBuffer.allocate(iv.length + cifrado.length).put(iv).put(cifrado).array());
    }

    //LANZA GeneralSecurityException SI NO SE PUEDE DESCIFRAR: OTRA CLAVE, MENSAJE MODIFICADO, OTRA ESTACION O NO ES BASE64
    public static String descifrar(String valor, String clave, String id) throws GeneralSecurityException{
        byte[] datos;
        try{
            datos = Base64.getDecoder().decode(valor);
        }catch(IllegalArgumentException e){
            throw new GeneralSecurityException("EL MENSAJE NO ESTA EN BASE64");
        }
        if(datos.length < BYTES_IV + BITS_ETIQUETA / 8){
            throw new GeneralSecurityException("MENSAJE DEMASIADO CORTO");
        }

        Cipher descifrador = Cipher.getInstance(ALGORITMO);
        descifrador.init(Cipher.DECRYPT_MODE, claveAES(clave), new GCMParameterSpec(BITS_ETIQUETA, datos, 0, BYTES_IV));
        descifrador.updateAAD(id.getBytes(StandardCharsets.UTF_8));
        byte[] texto = descifrador.doFinal(datos, BYTES_IV, datos.length - BYTES_IV);
        return new String(texto, StandardCharsets.UTF_8);
    }

    //UNA CLAVE AES-256 ALEATORIA EN BASE64 (EL ENGINE LA USA PARA SIMULAR UNA CLAVE CAMBIADA)
    public static String claveAleatoria(){
        byte[] bytes = new byte[32];
        aleatorio.nextBytes(bytes);
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static SecretKey claveAES(String clave) throws GeneralSecurityException{
        byte[] bytes;
        try{
            bytes = Base64.getDecoder().decode(clave);
        }catch(IllegalArgumentException e){
            throw new GeneralSecurityException("LA CLAVE NO ESTA EN BASE64");
        }
        if(bytes.length != 32){
            throw new GeneralSecurityException("LA CLAVE NO ES DE 256 BITS");
        }
        return new SecretKeySpec(bytes, "AES");
    }
}
