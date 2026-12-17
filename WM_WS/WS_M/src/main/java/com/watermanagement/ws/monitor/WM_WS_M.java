package com.watermanagement.ws.monitor;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import javax.net.ssl.SSLContext;

//MONITOR DE UNA ESTACION
//  - VIGILA AL MOTOR (Hilo_Motor): LE DA SU ID Y LE PREGUNTA SALUD CADA SEGUNDO
//  - SE DA DE ALTA, PIDE TOKENS Y SE DA DE BAJA EN WM_Registry POR HTTPS (ClienteRegistry)
//  - SE AUTENTICA EN CENTRAL CON EL TOKEN POR UN SOCKET TLS Y LE ENVIA VIDA CADA SEGUNDO (Hilo_Conexion)
//  - RECIBE DE CENTRAL LA CLAVE AES DE LA ESTACION Y SE LA PASA A SU MOTOR (Hilo_Motor)
//
//USO: /puerto_escucha_motor /IP_central /puerto_central /ID_estacion [/ubicacion]
//  CON UBICACION: MODO AUTOMATICO. SI NO TIENE SECRETO SE DA DE ALTA SOLO, Y SE CONECTA A CENTRAL SIN TOCAR NADA
//                 (ASI SE LANZAN LAS 20 ESTACIONES DEL docker-compose.yml)
//  SIN UBICACION: SE DA DE ALTA DESDE EL MENU. SI YA TENIA SECRETO DE ANTES, SE CONECTA SOLO
//EN LOS DOS CASOS, SI HAY TECLADO (docker attach), EL MENU PERMITE ALTA, CONECTAR, DESCONECTAR, BAJA Y VER EL ESTADO
//
//CONFIGURACION (NADA FIJO EN EL CODIGO):
//  WM_REGISTRY_URL    DIRECCION DEL REGISTRY: https://<IP>:8443 (OBLIGATORIA)
//  WM_CERTIFICADO     CERTIFICADO DE LA NUBE EN EL QUE SE CONFIA (POR DEFECTO servidor.crt; EN DOCKER /certificados/servidor.crt)
//  WM_SECRETOS_DIR    CARPETA DEL FICHERO secreto-<ID>.txt (POR DEFECTO LA ACTUAL; EN DOCKER EL VOLUMEN /data)
//                     Y DEL CERTIFICADO DE LA ESTACION certificado-<ID>.p12 (EXTRA: CertificadoEstacion)
public class WM_WS_M{

    //------------------------------------------------------------------------------------------------------------------------------------
    //ESTADO COMPARTIDO ENTRE HILOS

    //ESTADO DEL MOTOR: TRUE SI ESTA CONECTADO Y SU ULTIMA RESPUESTA A SALUD FUE OK
    //LO ACTUALIZA Hilo_Motor Y LO LEE EL BUCLE DE VIDA DE Hilo_Conexion
    //MIENTRAS NO HAYA MOTOR ES FALSE: SE ENVIA VIDA CON KO Y CENTRAL VE LA ESTACION AVERIADA (ROJO), COMO PIDE LA GUIA
    public static volatile boolean engine_ok = false;

    public static String id_estacion;
    public static String ubicacion;                       //NULL SI NO SE PASO (MODO MANUAL)
    public static String ip_central;
    public static int puerto_central;
    public static SSLContext ssl;                         //SOLO CONFIA EN EL CERTIFICADO DE LA NUBE (REGISTRY Y CENTRAL)
    public static ClienteRegistry registry;
    public static File fichero_secreto;                   //<WM_SECRETOS_DIR>/secreto-<ID>.txt
    public static CertificadoEstacion certificado_estacion;   //EXTRA: SU CERTIFICADO AUTOFIRMADO PARA EL REGISTRY

    //EL TOKEN SOLO SE GUARDA EN MEMORIA: DURA 5 MINUTOS Y SE PIDE OTRO CUANDO HACE FALTA
    private static String token = null;
    private static Instant token_caduca = null;

    //LA CLAVE AES DE LA ESTACION: LLEGA DE CENTRAL EN LA RESPUESTA A AUTENTICAR (OK#<clave>) Y Hilo_Motor SE LA PASA AL MOTOR
    //SOLO EN MEMORIA: EN CADA AUTENTICACION CENTRAL LA VUELVE A ENTREGAR
    public static volatile String clave = null;

    //TRUE SI CENTRAL HA REVOCADO LAS CLAVES (RESPONDE KO#CLAVES_REVOCADAS A LOS VIDA) HASTA QUE EL MONITOR SE REAUTENTICA
    public static volatile boolean claves_revocadas = false;

    //EL HILO DE LA CONEXION CON CENTRAL (NULL SI NUNCA SE HA LANZADO)
    public static volatile Hilo_Conexion conexion = null;

    //CADA MENSAJE VIAJA EN UNA TRAMA <STX><DATOS><ETX><LRC> Y SE CONFIRMA CON ACK O NACK (CLASE Trama)
    //LOS USAN EL BUCLE DE VIDA (CON CENTRAL) Y Hilo_Motor (CON EL MOTOR)
    public static void escribeSocket(Socket socket, String cadena) throws IOException{
        Trama.enviar(socket, cadena);
    }

    public static String leeSocket(Socket socket) throws IOException{
        return Trama.recibir(socket);
    }

    //====================================================================================================================================
    //CREDENCIALES: EL SECRETO (PERMANENTE, EN UN FICHERO) Y EL TOKEN (5 MINUTOS, EN MEMORIA)
    //SON static synchronized: LAS USAN EL MENU Y Hilo_Conexion A LA VEZ

    public static synchronized boolean tieneSecreto(){
        return leerSecreto() != null;
    }

    //EL SECRETO GUARDADO, O NULL SI NO HAY
    public static synchronized String leerSecreto(){
        try{
            if(!fichero_secreto.exists()){
                return null;
            }
            String secreto = Files.readString(fichero_secreto.toPath(), StandardCharsets.UTF_8).trim();
            return secreto.isEmpty() ? null : secreto;
        }catch(IOException e){
            System.err.println("NO SE PUEDE LEER EL SECRETO DE " + fichero_secreto + ": " + e.toString());
            return null;
        }
    }

    public static synchronized void guardarSecreto(String secreto) throws IOException{
        Files.writeString(fichero_secreto.toPath(), secreto, StandardCharsets.UTF_8);
    }

    //TRUE SI HAY TOKEN Y LE QUEDAN AL MENOS 15 SEGUNDOS (MARGEN POR SI LOS RELOJES NO VAN IGUAL)
    public static synchronized boolean tokenVigente(){
        return token != null && token_caduca != null && token_caduca.minusSeconds(15).isAfter(Instant.now());
    }

    public static synchronized String getToken(){
        return token;
    }

    public static synchronized void olvidarToken(){
        token = null;
        token_caduca = null;
    }

    //LA ESTACION YA NO ESTA REGISTRADA: EL SECRETO, EL TOKEN Y LA CLAVE YA NO SIRVEN
    public static synchronized void olvidarCredenciales(){
        olvidarToken();
        clave = null;
        if(fichero_secreto.exists() && !fichero_secreto.delete()){
            System.err.println("NO SE HA PODIDO BORRAR EL SECRETO " + fichero_secreto);
        }
    }

    public static synchronized void guardarToken(String nuevo, String caduca){
        token = nuevo;
        try{
            token_caduca = Instant.parse(caduca);
        }catch(RuntimeException e){
            token_caduca = null;
        }
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //OPERACIONES CON EL REGISTRY. DEVUELVEN NULL SI VA BIEN O EL ERROR
    //SI EL REGISTRY NO RESPONDE, LANZAN IOException

    //ALTA: SE GUARDAN EL SECRETO (EN EL FICHERO) Y EL PRIMER TOKEN
    //"YA_REGISTRADA": EL REGISTRY YA TIENE ESA ESTACION (Y ESTE MONITOR NO TIENE SU SECRETO)
    public static synchronized String darDeAlta(String ubic) throws IOException{
        ClienteRegistry.Respuesta r = registry.alta(id_estacion, ubic);
        if(r.codigo == 409){
            return "YA_REGISTRADA";
        }
        if(r.codigo != 201 || r.campo("secreto") == null){
            return r.error();
        }
        guardarSecreto(r.campo("secreto"));
        guardarToken(r.campo("token"), r.campo("caduca"));
        ubicacion = ubic;
        System.out.println("ALTA CORRECTA EN WM_REGISTRY: " + id_estacion + " EN " + ubic + " (TOKEN HASTA " + r.campo("caduca") + ")");
        return null;
    }

    //TOKEN NUEVO CON EL SECRETO
    //"NO_REGISTRADA": EL REGISTRY NO RECONOCE LA ESTACION O EL SECRETO (SE HA DADO DE BAJA): SE OLVIDA EL SECRETO
    public static synchronized String pedirToken() throws IOException{
        String secreto = leerSecreto();
        if(secreto == null){
            return "NO_REGISTRADA";
        }
        ClienteRegistry.Respuesta r = registry.token(id_estacion, secreto);
        if(r.codigo == 401 || r.codigo == 404){
            olvidarCredenciales();
            return "NO_REGISTRADA";
        }
        if(r.codigo != 200 || r.campo("token") == null){
            return r.error();
        }
        guardarToken(r.campo("token"), r.campo("caduca"));
        System.out.println("TOKEN NUEVO DE WM_REGISTRY (HASTA " + r.campo("caduca") + ")");
        return null;
    }

    //BAJA: SI VA BIEN (O LA ESTACION YA NO EXISTIA), SE OLVIDAN EL SECRETO Y EL TOKEN
    public static synchronized String darDeBaja() throws IOException{
        String secreto = leerSecreto();
        if(secreto == null){
            return "LA ESTACION NO ESTA DADA DE ALTA";
        }
        ClienteRegistry.Respuesta r = registry.baja(id_estacion, secreto);
        if(r.codigo == 204 || r.codigo == 404){
            olvidarCredenciales();
            return null;
        }
        return r.error();
    }

    //====================================================================================================================================
    //CONEXION CON CENTRAL

    public static boolean conexionActiva(){
        Hilo_Conexion c = conexion;
        return c != null && c.activo;
    }

    //LANZA EL HILO DE LA CONEXION (SI NO HAY OTRO EN MARCHA). ubic: NULL PARA NO DAR DE ALTA AUTOMATICAMENTE
    public static synchronized void conectar(String ubic){
        if(conexionActiva()){
            System.out.println("YA ESTA CONECTADA (O CONECTANDOSE) CON CENTRAL");
            return;
        }
        conexion = new Hilo_Conexion(ip_central, puerto_central, ubic);
        conexion.start();
    }

    //NO ES synchronized: ESPERA A QUE TERMINE EL HILO, Y EL HILO PUEDE NECESITAR LAS CREDENCIALES PARA TERMINAR
    public static void desconectar(){
        Hilo_Conexion c = conexion;
        if(c == null || !c.activo){
            System.out.println("NO ESTA CONECTADA CON CENTRAL");
            return;
        }
        c.parar();
        try{
            c.join(5000);
        }catch(InterruptedException e){
            Thread.currentThread().interrupt();
        }
    }

    //====================================================================================================================================
    //MENU (TECLADO). SI NO HAY TECLADO (DOCKER SIN -it), EL MONITOR SIGUE FUNCIONANDO SIN MENU
    public static void menu(BufferedReader buffer){
        String opcion;

        try{
            while(true){
                System.out.println();
                System.out.println("----- MONITOR " + id_estacion + ": " + estado() + " -----");
                System.out.println("1. DAR DE ALTA EN WM_REGISTRY");
                System.out.println("2. CONECTAR CON CENTRAL (AUTENTICAR)");
                System.out.println("3. DESCONECTAR DE CENTRAL");
                System.out.println("4. DAR DE BAJA EN WM_REGISTRY");
                System.out.println("5. VER EL ESTADO");
                System.out.println("6. REAUTENTICAR EN CENTRAL (CLAVE NUEVA)");
                System.out.println("OPCION: ");

                opcion = buffer.readLine();
                if(opcion == null){
                    System.out.println("NO HAY TECLADO: EL MONITOR SIGUE FUNCIONANDO SIN MENU");
                    return;
                }

                switch(opcion.trim()){
                    case "1":
                        alta(buffer);
                    break;

                    case "2":
                        if(!tieneSecreto()){
                            System.out.println("LA ESTACION NO ESTA DADA DE ALTA: USA PRIMERO LA OPCION 1");
                        }else{
                            conectar(null);
                        }
                    break;

                    case "3":
                        desconectar();
                    break;

                    case "4":
                        baja(buffer);
                    break;

                    case "5":
                        verEstado();
                    break;

                    case "6":
                        reautenticar();
                    break;

                    default:
                        System.out.println("OPCION INCORRECTA!!");
                }
            }
        }catch(IOException e){
            System.err.println("Error: " + e.toString());
        }
    }

    //OPCION 1: ALTA. LA UBICACION SE PIDE SIEMPRE POR TECLADO: ASI SE PUEDE CAMBIAR CON BAJA (OPCION 4) Y ALTA
    //SI SE PASO AL LANZAR EL MONITOR, CON ENTER SE DEJA ESA
    public static void alta(BufferedReader buffer) throws IOException{
        if(tieneSecreto()){
            System.out.println("LA ESTACION YA ESTA DADA DE ALTA (ESTE MONITOR TIENE SU SECRETO)");
            return;
        }

        System.out.println("UBICACION DE LA ESTACION" + (ubicacion != null ? " (ENTER PARA DEJAR " + ubicacion + ")" : "") + ": ");
        String ubic = buffer.readLine();
        if(ubic == null){
            return;
        }
        ubic = ubic.trim();
        if(ubic.isEmpty() && ubicacion != null){
            ubic = ubicacion;
        }
        if(ubic.isEmpty() || ubic.contains("#")){
            System.out.println("LA UBICACION NO PUEDE ESTAR VACIA NI CONTENER #!!");
            return;
        }

        try{
            String error = darDeAlta(ubic);
            if("YA_REGISTRADA".equals(error)){
                System.out.println("LA ESTACION " + id_estacion + " YA ESTA REGISTRADA EN WM_REGISTRY Y ESTE MONITOR NO TIENE SU SECRETO");
            }else if(error != null){
                System.out.println("NO SE HA PODIDO DAR DE ALTA: " + error);
            }else{
                System.out.println("YA SE PUEDE CONECTAR CON CENTRAL (OPCION 2)");
            }
        }catch(IOException e){
            System.out.println("WM_REGISTRY NO RESPONDE (" + e.getMessage() + "): VUELVE A INTENTARLO MAS TARDE");
        }
    }

    //OPCION 4: BAJA. PRIMERO SE CORTA LA CONEXION CON CENTRAL
    public static void baja(BufferedReader buffer) throws IOException{
        if(!tieneSecreto()){
            System.out.println("LA ESTACION NO ESTA DADA DE ALTA");
            return;
        }
        System.out.println("SEGURO QUE QUIERES DAR DE BAJA LA ESTACION " + id_estacion + "? (S/N): ");
        String respuesta = buffer.readLine();
        if(respuesta == null || !respuesta.trim().equalsIgnoreCase("S")){
            System.out.println("NO SE HA DADO DE BAJA");
            return;
        }

        if(conexionActiva()){
            desconectar();
        }
        try{
            String error = darDeBaja();
            if(error != null){
                System.out.println("NO SE HA PODIDO DAR DE BAJA: " + error);
            }else{
                System.out.println("BAJA CORRECTA EN WM_REGISTRY: LA ESTACION " + id_estacion + " YA NO EXISTE");
            }
        }catch(IOException e){
            System.out.println("WM_REGISTRY NO RESPONDE (" + e.getMessage() + "): NO SE HA DADO DE BAJA");
        }
    }

    //OPCION 6: REAUTENTICAR. SE CIERRA LA CONEXION CON CENTRAL Y SE VUELVE A ABRIR CON UN AUTENTICAR NUEVO
    //SI CENTRAL HABIA REVOCADO LAS CLAVES, LA RESPUESTA TRAE UNA CLAVE NUEVA Y LA ESTACION VUELVE A ESTAR EN SERVICIO
    //(CENTRAL TARDA HASTA 3 SEGUNDOS EN VER QUE LA CONEXION ANTERIOR SE HA CERRADO: PUEDE RESPONDER YA_CONECTADA Y SE REINTENTA)
    public static void reautenticar(){
        if(!tieneSecreto()){
            System.out.println("LA ESTACION NO ESTA DADA DE ALTA: USA PRIMERO LA OPCION 1");
            return;
        }
        if(conexionActiva()){
            desconectar();
        }
        System.out.println("REAUTENTICANDO EN CENTRAL...");
        conectar(null);
    }

    //OPCION 5: LO QUE SABE EL MONITOR Y LO QUE DICE EL REGISTRY
    public static void verEstado(){
        System.out.println("ESTACION:  " + id_estacion + (ubicacion != null ? " (" + ubicacion + ")" : ""));
        System.out.println("ALTA:      " + (tieneSecreto() ? "SI (SECRETO GUARDADO EN " + fichero_secreto + ")" : "NO"));
        synchronized(WM_WS_M.class){
            System.out.println("CERTIF.:   " + certificado_estacion.descripcion());
        System.out.println("TOKEN:     " + (token == null ? "NINGUNO" : (tokenVigente() ? "VIGENTE" : "CADUCADO") + " (HASTA " + token_caduca + ")"));
        }
        System.out.println("CENTRAL:   " + estado());
        System.out.println("CLAVE AES: " + (clave != null ? "RECIBIDA DE CENTRAL (NO SE MUESTRA)" : (claves_revocadas ? "REVOCADA POR CENTRAL (OPCION 6)" : "NINGUNA")));
        System.out.println("MOTOR:     " + (engine_ok ? "OK" : "KO (CAIDO O AVERIADO)"));

        String secreto = leerSecreto();
        if(secreto != null){
            try{
                ClienteRegistry.Respuesta r = registry.consulta(id_estacion, secreto);
                if(r.codigo == 200){
                    System.out.println("REGISTRY:  " + r.campo("ubicacion") + ", ALTA " + r.campo("fecha_alta") + ", TOKEN HASTA " + r.campo("token_caduca")
                                       + ", CERTIFICADO " + r.campo("certificado"));
                }else{
                    System.out.println("REGISTRY:  " + r.error());
                }
            }catch(IOException e){
                System.out.println("REGISTRY:  WM_REGISTRY NO RESPONDE (" + e.getMessage() + ")");
            }
        }
    }

    public static String estado(){
        Hilo_Conexion c = conexion;
        if(c == null || !c.activo){
            return "DESCONECTADA DE CENTRAL";
        }
        if(c.conectada && claves_revocadas){
            return "CONECTADA A CENTRAL, CON LAS CLAVES REVOCADAS (OPCION 6)";
        }
        if(c.conectada){
            return "CONECTADA A CENTRAL";
        }
        return "CONECTANDO CON CENTRAL...";
    }

    //====================================================================================================================================
    public static void main(String args[]){

        //--------------------------------------------------------------------------------------------------------------------------------
        //VALIDAR ARGUMENTOS
        if(args.length < 4 || args.length > 5){
            System.err.println("ARGUMENTOS INCORRECTOS!!");
            System.err.println("USO: /puerto_escucha_motor /IP_central /puerto_escucha_central /ID_estacion [/ubicacion (entre comillas: alta automatica)]");
            System.exit(1);
        }

        //VALIDACION DE PUERTOS
        int puerto_motor;
        try{
            puerto_motor = Integer.parseInt(args[0]);
            puerto_central = Integer.parseInt(args[2]);
        }catch(NumberFormatException e){
            System.err.println("LOS PUERTOS TIENEN QUE SER NUMEROS!!");
            System.exit(1);
            return;
        }

        //VALIDACION CARACTER #
        if(args[3].contains("#") || (args.length == 5 && args[4].contains("#"))){
            System.err.println("NI EL ID NI LA UBICACION PUEDEN CONTENER #!!");
            System.exit(1);
        }

        ip_central = args[1];
        id_estacion = args[3];
        if(args.length == 5){
            ubicacion = args[4];
        }

        //--------------------------------------------------------------------------------------------------------------------------------
        //CONFIGURACION DEL REGISTRY
        String url_registry = System.getenv("WM_REGISTRY_URL");
        String certificado = System.getenv().getOrDefault("WM_CERTIFICADO", "servidor.crt");
        String carpeta = System.getenv().getOrDefault("WM_SECRETOS_DIR", ".");
        if(url_registry == null || url_registry.isBlank()){
            System.err.println("FALTA LA VARIABLE WM_REGISTRY_URL CON LA DIRECCION DEL REGISTRY (https://<IP>:8443)!!");
            System.exit(1);
        }
        //EXTRA: CERTIFICADO DE LA ESTACION (SE GENERA LA PRIMERA VEZ). SIN EL, EL MONITOR SIGUE FUNCIONANDO COMO ANTES
        certificado_estacion = new CertificadoEstacion(carpeta, id_estacion);
        if(!certificado_estacion.preparar(id_estacion)){
            System.err.println("NO SE HA PODIDO PREPARAR EL CERTIFICADO DE LA ESTACION: SE SIGUE SIN EL");
            System.err.println("Error: " + certificado_estacion.error);
        }
        try{
            ssl = Certificado.confianza(certificado, certificado_estacion.claves);
            registry = new ClienteRegistry(url_registry, ssl);
        }catch(Exception e){
            System.err.println("NO SE HA PODIDO CARGAR EL CERTIFICADO " + certificado + "!!");
            System.err.println("Error: " + e.toString());
            System.exit(1);
        }
        fichero_secreto = new File(carpeta, "secreto-" + id_estacion + ".txt");

        System.out.println("El monitor escucha al motor por el puerto: " + puerto_motor);
        System.out.println("El sistema central se encuentra en: " + ip_central + ":" + puerto_central);
        System.out.println("WM_Registry se encuentra en: " + registry.url);
        System.out.println("El identificador de la estacion es: " + id_estacion);
        System.out.println("El secreto se guarda en: " + fichero_secreto.getPath());
        System.out.println("Certificado de la estacion: " + certificado_estacion.descripcion());

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO DEL MOTOR: SE LANZA UNA SOLA VEZ, AQUI, ANTES DE CONECTAR CON CENTRAL
        //ASI EL MOTOR SE PUEDE CONECTAR AUNQUE CENTRAL NO ESTE, Y AL RECONECTAR CON CENTRAL NO SE VUELVE A ABRIR EL PUERTO
        Thread hilo_motor = new Hilo_Motor(puerto_motor, id_estacion);
        hilo_motor.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //CONEXION CON CENTRAL:
        //  - CON UBICACION (MODO AUTOMATICO): ALTA SI HACE FALTA Y CONEXION, SIN TOCAR NADA
        //  - SIN UBICACION PERO CON SECRETO DE ANTES (EL MONITOR SE HA REINICIADO): CONEXION
        //  - SIN NINGUNO DE LOS DOS: HAY QUE DARSE DE ALTA DESDE EL MENU
        if(ubicacion != null){
            System.out.println("MODO AUTOMATICO: ALTA (SI HACE FALTA) Y CONEXION CON CENTRAL");
            conectar(ubicacion);
        }else if(tieneSecreto()){
            System.out.println("LA ESTACION YA ESTABA DADA DE ALTA: CONECTANDO CON CENTRAL");
            conectar(null);
        }else{
            System.out.println("LA ESTACION NO ESTA DADA DE ALTA: USA LA OPCION 1 DEL MENU");
        }

        //--------------------------------------------------------------------------------------------------------------------------------
        //MENU. SI NO HAY TECLADO, menu() TERMINA Y EL MONITOR SIGUE CON SUS HILOS
        menu(new BufferedReader(new InputStreamReader(System.in)));
    }
}
