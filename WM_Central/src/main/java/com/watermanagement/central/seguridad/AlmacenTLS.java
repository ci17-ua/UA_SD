package com.watermanagement.central.seguridad;

import java.io.*;
import java.security.KeyStore;
import javax.net.ssl.*;

//SSLContext DEL SERVIDOR CON EL CERTIFICADO DE LA NUBE (servidor.p12, EL MISMO QUE USA WM_Registry)
//CON EL, EL SOCKET DE CENTRAL CON LOS MONITORS (PUERTO 9090) VA CIFRADO CON TLS
public class AlmacenTLS{

    //ruta: EL ALMACEN PKCS12 CON EL CERTIFICADO Y SU CLAVE PRIVADA. clave: SU CONTRASEÑA (WM_KEYSTORE_PASSWORD)
    public static SSLContext crear(String ruta, char[] clave) throws Exception{
        KeyStore almacen = KeyStore.getInstance("PKCS12");
        try(InputStream entrada = new FileInputStream(ruta)){
            almacen.load(entrada, clave);
        }

        KeyManagerFactory claves = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        claves.init(almacen, clave);

        SSLContext ssl = SSLContext.getInstance("TLS");
        ssl.init(claves.getKeyManagers(), null, null);
        return ssl;
    }
}
