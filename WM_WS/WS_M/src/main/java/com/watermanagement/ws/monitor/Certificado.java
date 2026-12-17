package com.watermanagement.ws.monitor;

import java.io.*;
import java.security.KeyStore;
import java.security.cert.*;
import javax.net.ssl.*;

//EL CERTIFICADO DE LA NUBE (servidor.crt) ES EL UNICO EN EL QUE CONFIA EL MONITOR
//CON EL SE COMPRUEBA QUE AL OTRO LADO ESTAN DE VERDAD WM_Registry (HTTPS) Y WM_Central (SOCKET TLS):
//SI ALGUIEN SE HACE PASAR POR ELLOS CON OTRO CERTIFICADO, LA CONEXION FALLA
public class Certificado{

    //SSLContext QUE SOLO CONFIA EN ESE CERTIFICADO (NI SIQUIERA EN LOS DE LAS AUTORIDADES DE INTERNET)
    public static SSLContext confianza(String ruta) throws Exception{
        return confianza(ruta, null);
    }

    //EXTRA: ADEMAS, CON EL CERTIFICADO DE LA ESTACION (CertificadoEstacion) PARA PRESENTARLO CUANDO EL SERVIDOR LO PIDA
    //EL REGISTRY LO PIDE; CENTRAL NO, ASI QUE EN EL SOCKET CON CENTRAL NO SE ENVIA
    //claves NULL: SIN CERTIFICADO DE LA ESTACION
    public static SSLContext confianza(String ruta, KeyManager[] claves) throws Exception{
        X509Certificate cert;
        try(InputStream entrada = new FileInputStream(ruta)){
            cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(entrada);
        }
        KeyStore confianza = KeyStore.getInstance(KeyStore.getDefaultType());
        confianza.load(null, null);
        confianza.setCertificateEntry("watermanagement", cert);

        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(confianza);
        SSLContext ssl = SSLContext.getInstance("TLS");
        ssl.init(claves, tmf.getTrustManagers(), null);
        return ssl;
    }
}
