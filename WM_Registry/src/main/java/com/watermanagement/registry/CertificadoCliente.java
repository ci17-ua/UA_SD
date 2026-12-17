package com.watermanagement.registry;

import java.security.*;
import java.security.cert.*;
import java.util.HexFormat;
import javax.naming.ldap.LdapName;
import javax.naming.ldap.Rdn;
import javax.net.ssl.*;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsExchange;

//EXTRA: IDENTIFICACION DE LAS ESTACIONES CON UN CERTIFICADO AUTOFIRMADO (TLS MUTUO)
//CADA MONITOR TIENE SU PROPIO PAR DE CLAVES Y UN CERTIFICADO AUTOFIRMADO CON SUS DATOS (CN = ID DE LA ESTACION)
//EN EL HANDSHAKE HTTPS EL REGISTRY SE LO PIDE (SIN OBLIGAR: POSTMAN PUEDE SEGUIR ENTRANDO SIN CERTIFICADO)
//  - EN EL ALTA SE COMPRUEBA QUE EL CN ES EL ID QUE SE DA DE ALTA Y SE GUARDA SU HUELLA SHA-256 (TABLA certificados_ws)
//  - DESDE ENTONCES, TOKEN, CONSULTA Y BAJA DE ESA ESTACION EXIGEN EL SECRETO Y ADEMAS ESE MISMO CERTIFICADO:
//    QUIEN ROBE EL SECRETO NO PUEDE USARLO SIN LA CLAVE PRIVADA DE LA ESTACION, QUE NUNCA SALE DE SU PC
//COMO LOS CERTIFICADOS SON AUTOFIRMADOS NO HAY UNA AUTORIDAD QUE LOS AVALE: SE CONFIA EN EL PRIMERO QUE PRESENTA CADA
//ESTACION AL DARSE DE ALTA (COMO SSH CON known_hosts) Y SE FIJA SU HUELLA
public class CertificadoCliente{

    //------------------------------------------------------------------------------------------------------------------------------------
    //CONFIANZA EN LOS CERTIFICADOS DE LAS ESTACIONES DURANTE EL HANDSHAKE
    //SOLO ACEPTA UN CERTIFICADO AUTOFIRMADO, CON LA FIRMA CORRECTA Y DENTRO DE SU FECHA. QUE SEA EL DE ESA ESTACION
    //SE COMPRUEBA DESPUES, EN CADA PETICION, CONTRA LA HUELLA GUARDADA
    public static class ConfianzaEstaciones implements X509TrustManager{

        @Override
        public void checkClientTrusted(X509Certificate[] cadena, String tipo) throws CertificateException{
            if(cadena == null || cadena.length == 0){
                throw new CertificateException("SIN CERTIFICADO");
            }
            X509Certificate cert = cadena[0];
            cert.checkValidity();
            try{
                cert.verify(cert.getPublicKey());
            }catch(GeneralSecurityException e){
                throw new CertificateException("EL CERTIFICADO NO ESTA FIRMADO CON SU PROPIA CLAVE", e);
            }
        }

        //EL REGISTRY NO SE CONECTA A NADIE COMO CLIENTE
        @Override
        public void checkServerTrusted(X509Certificate[] cadena, String tipo) throws CertificateException{
            throw new CertificateException("NO SE USA");
        }

        //LISTA VACIA: EL CLIENTE PUEDE ENVIAR CUALQUIER CERTIFICADO (SON AUTOFIRMADOS)
        @Override
        public X509Certificate[] getAcceptedIssuers(){
            return new X509Certificate[0];
        }
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //EL CERTIFICADO QUE HA PRESENTADO EL CLIENTE EN ESTA CONEXION, O NULL SI NO HA PRESENTADO NINGUNO (POSTMAN, CURL...)
    public static X509Certificate de(HttpExchange peticion){
        if(!(peticion instanceof HttpsExchange https)){
            return null;
        }
        try{
            java.security.cert.Certificate[] cadena = https.getSSLSession().getPeerCertificates();
            if(cadena.length > 0 && cadena[0] instanceof X509Certificate cert){
                return cert;
            }
        }catch(SSLPeerUnverifiedException e){
            //NO HA ENVIADO CERTIFICADO
        }
        return null;
    }

    //HUELLA SHA-256 DEL CERTIFICADO ENTERO, EN HEXADECIMAL: LO QUE SE GUARDA EN LA BD
    public static String huella(X509Certificate cert){
        try{
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(cert.getEncoded()));
        }catch(GeneralSecurityException e){
            throw new IllegalStateException("NO SE PUEDE CALCULAR LA HUELLA DEL CERTIFICADO", e);
        }
    }

    //LOS PRIMEROS 16 CARACTERES DE LA HUELLA, PARA LOS MENSAJES Y LA AUDITORIA
    public static String corta(String huella){
        return huella == null ? null : huella.substring(0, Math.min(16, huella.length()));
    }

    //EL CN DEL SUJETO DEL CERTIFICADO ("CN=WS-01, OU=..." -> "WS-01"), O NULL SI NO TIENE
    public static String cn(X509Certificate cert){
        try{
            LdapName nombre = new LdapName(cert.getSubjectX500Principal().getName());
            for(Rdn rdn : nombre.getRdns()){
                if(rdn.getType().equalsIgnoreCase("CN")){
                    return rdn.getValue().toString();
                }
            }
        }catch(Exception e){
            //SUJETO MAL FORMADO
        }
        return null;
    }
}
