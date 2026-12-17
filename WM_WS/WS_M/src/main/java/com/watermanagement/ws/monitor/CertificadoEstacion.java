package com.watermanagement.ws.monitor;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.cert.X509Certificate;
import java.util.*;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.*;

//EXTRA: CERTIFICADO AUTOFIRMADO DE LA ESTACION, CON SU DATO IDENTIFICATIVO: CN = ID DE LA ESTACION
//LA UBICACION NO VA EN EL CERTIFICADO: SE PUEDE CAMBIAR (BAJA Y ALTA EN EL REGISTRY) Y EL CERTIFICADO SE QUEDARIA ANTIGUO;
//EL ID NO CAMBIA NUNCA
//SE GENERA LA PRIMERA VEZ QUE ARRANCA EL MONITOR Y SE GUARDA EN <WM_SECRETOS_DIR>/certificado-<ID>.p12 (EN DOCKER, EL VOLUMEN):
//LA CLAVE PRIVADA NO SALE NUNCA DEL PC DE LA ESTACION. LA CONTRASEÑA DEL ALMACEN ES ALEATORIA Y VA EN certificado-<ID>.clave
//EL MONITOR LO PRESENTA AL REGISTRY EN EL HANDSHAKE HTTPS (TLS MUTUO). EN EL ALTA EL REGISTRY FIJA SU HUELLA Y DESDE
//ENTONCES EXIGE ESE MISMO CERTIFICADO ADEMAS DEL SECRETO
//LO GENERA keytool (VIENE CON EL JRE), CON UNA CLAVE DE CURVA ELIPTICA P-256 Y FIRMA SHA256withECDSA, VALIDO 10 AÑOS
//SI NO SE PUEDE GENERAR, EL MONITOR SIGUE SIN CERTIFICADO (EL REGISTRY LO ADMITE SALVO CON WM_CERTIFICADO_OBLIGATORIO=true)
public class CertificadoEstacion{

    public static final String ALIAS = "estacion";

    public File almacen;          //certificado-<ID>.p12
    public File fichero_clave;    //certificado-<ID>.clave
    public X509Certificate cert;  //NULL SI NO SE HA PODIDO CARGAR NI GENERAR
    public KeyManager[] claves;   //PARA EL SSLContext (NULL: SIN CERTIFICADO)
    public String error;          //POR QUE NO HAY CERTIFICADO

    public CertificadoEstacion(String carpeta, String id){
        almacen = new File(carpeta, "certificado-" + id + ".p12");
        fichero_clave = new File(carpeta, "certificado-" + id + ".clave");
    }

    //CARGA EL CERTIFICADO, O LO GENERA SI TODAVIA NO EXISTE. TRUE SI LA ESTACION TIENE CERTIFICADO
    public boolean preparar(String id){
        try{
            if(!almacen.exists() || !fichero_clave.exists()){
                generar(id);
                System.out.println("CERTIFICADO DE LA ESTACION GENERADO EN " + almacen.getPath());
            }
            cargar();
            return true;
        }catch(Exception e){
            error = e.getMessage();
            cert = null;
            claves = null;
            return false;
        }
    }

    //keytool -genkeypair ... (UN PROCESO APARTE: JAVA NO TIENE UNA API PUBLICA PARA CREAR CERTIFICADOS)
    public void generar(String id) throws Exception{
        File carpeta = almacen.getAbsoluteFile().getParentFile();
        if(carpeta != null){
            carpeta.mkdirs();
        }
        //SI QUEDO A MEDIAS DE UNA VEZ ANTERIOR, SE EMPIEZA DE CERO
        almacen.delete();
        fichero_clave.delete();

        String clave = aleatorio();
        String sujeto = "CN=" + escapar(id) + ", OU=Estaciones de riego, O=WaterManagement";

        List<String> orden = List.of(keytool(), "-genkeypair", "-noprompt",
            "-alias", ALIAS, "-keyalg", "EC", "-groupname", "secp256r1", "-sigalg", "SHA256withECDSA",
            "-dname", sujeto, "-validity", "3650",
            "-storetype", "PKCS12", "-keystore", almacen.getPath(), "-storepass:env", "WM_CLAVE_ALMACEN");

        ProcessBuilder pb = new ProcessBuilder(orden).redirectErrorStream(true);
        pb.environment().put("WM_CLAVE_ALMACEN", clave);   //POR VARIABLE DE ENTORNO: NO APARECE EN LA LISTA DE PROCESOS
        Process proceso = pb.start();
        String salida = new String(proceso.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
        if(!proceso.waitFor(30, TimeUnit.SECONDS) || proceso.exitValue() != 0){
            proceso.destroyForcibly();
            almacen.delete();
            throw new IOException("keytool HA FALLADO: " + salida);
        }

        Files.writeString(fichero_clave.toPath(), clave, StandardCharsets.UTF_8);
    }

    public void cargar() throws Exception{
        char[] clave = Files.readString(fichero_clave.toPath(), StandardCharsets.UTF_8).trim().toCharArray();
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try(InputStream entrada = new FileInputStream(almacen)){
            ks.load(entrada, clave);
        }
        cert = (X509Certificate) ks.getCertificate(ALIAS);
        if(cert == null){
            throw new IOException("EL ALMACEN " + almacen.getPath() + " NO TIENE EL CERTIFICADO " + ALIAS);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, clave);
        claves = kmf.getKeyManagers();
    }

    //LOS PRIMEROS 16 CARACTERES DE LA HUELLA SHA-256 (LOS MISMOS QUE ENSEÑA EL REGISTRY)
    public String huella(){
        if(cert == null){
            return null;
        }
        try{
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(cert.getEncoded())).substring(0, 16);
        }catch(Exception e){
            return "?";
        }
    }

    public String descripcion(){
        if(cert == null){
            return "NINGUNO (" + error + ")";
        }
        return cert.getSubjectX500Principal().getName() + ", SHA-256 " + huella() + ", HASTA " + cert.getNotAfter().toInstant();
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //AUXILIARES

    //EL keytool DEL MISMO JAVA QUE EJECUTA EL MONITOR (EN DOCKER, /opt/java/openjdk/bin/keytool)
    public static String keytool(){
        String nombre = System.getProperty("os.name").toLowerCase().contains("win") ? "keytool.exe" : "keytool";
        File junto_a_java = new File(new File(System.getProperty("java.home"), "bin"), nombre);
        return junto_a_java.exists() ? junto_a_java.getPath() : "keytool";
    }

    //LAS COMAS, SIGNOS + Y COMILLAS DE UN NOMBRE DISTINTIVO SE ESCAPAN CON \ (EL ID NO DEBERIA TENERLAS, PERO POR SI ACASO)
    public static String escapar(String texto){
        StringBuilder sb = new StringBuilder();
        for(char c : texto.toCharArray()){
            if(",+\"\\<>;=".indexOf(c) >= 0){
                sb.append('\\');
            }
            sb.append(c);
        }
        return sb.toString();
    }

    public static String aleatorio(){
        byte[] bytes = new byte[24];
        new SecureRandom().nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
