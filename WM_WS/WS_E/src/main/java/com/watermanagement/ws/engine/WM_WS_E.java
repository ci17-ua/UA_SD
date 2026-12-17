package com.watermanagement.ws.engine;

import java.io.*;
import java.net.*;
import java.util.*;

import com.watermanagement.ws.engine.kafka.ProductorKafka;

public class WM_WS_E{

    //------------------------------------------------------------------------------------------------------------------------------------
    //ESTADO DEL MOTOR, COMPARTIDO ENTRE HILOS (POR ESO SON volatile)

    //ID DE LA ESTACION: NULL HASTA QUE LO ENVIA EL MONITOR. SIN ID NO SE ARRANCA KAFKA NI SE RIEGA
    public static volatile String id_estacion = null;

    //TRUE MIENTRAS NO HAY MONITOR (AL ARRANCAR Y TRAS 3 SEGUNDOS SIN SALUD): ESTACION "AVERIADA", NO SE ADMITEN RIEGOS
    public static volatile boolean sin_monitor = true;

    //AVERIA SIMULADA (FUGA): LA CAMBIA EL MENU. CON TRUE SE RESPONDE KO A SALUD
    public static volatile boolean averia = false;

    //LA CAMBIAN LAS ORDENES BLOQUEAR Y ACTIVAR DE CENTRAL. CON TRUE LA ESTACION ESTA "FUERA DE SERVICIO"
    public static volatile boolean bloqueada = false;

    //LAS CAMBIAN LAS ORDENES ALERTA_CLIMA Y FIN_ALERTA DE CENTRAL. CON ALERTA NO SE ADMITEN RIEGOS NUEVOS,
    //PERO EL QUE ESTA EN MARCHA TERMINA CON NORMALIDAD. ES INDEPENDIENTE DEL BLOQUEO
    public static volatile boolean alerta_clima = false;
    public static volatile String motivo_alerta = null;

    //CLAVE AES DE LA ESTACION (BASE64): LA GENERA CENTRAL, VIAJA AL MONITOR POR EL SOCKET TLS Y EL MONITOR NOS LA PASA (CLAVE#)
    //SOLO EN MEMORIA: SI EL ENGINE SE REINICIA, EL MONITOR SE LA VUELVE A ENVIAR. CON ELLA SE CIFRA TODO LO QUE VA POR KAFKA
    public static volatile String clave = null;

    //CLAVE CAMBIADA SIMULADA DESDE EL MENU (NULL: SE USA LA BUENA). PARA DEMOSTRAR QUE CON CLAVES DISTINTAS NO HAY COMUNICACION
    //VA APARTE DE clave PARA QUE UN CLAVE# DEL MONITOR NO DESHAGA LA SIMULACION, Y PARA PODER RESTAURAR LA BUENA
    public static volatile String clave_simulada = null;

    //TRUE MIENTRAS LO QUE LLEGA DE CENTRAL NO SE PUEDE DESCIFRAR (LO CAMBIA Hilo_Kafka_Engine)
    public static volatile boolean error_cifrado = false;

    //TRUE DESDE QUE CENTRAL REVOCA LAS CLAVES HASTA QUE EL MONITOR SE VUELVE A AUTENTICAR Y LLEGA UNA CLAVE NUEVA
    public static volatile boolean claves_revocadas = false;

    //RIEGO EN MARCHA (NULL = VALVULA CERRADA). SOLO SE TOCA DENTRO DE LOS METODOS synchronized DE ESTA CLASE,
    //PORQUE LO USAN VARIOS HILOS: EL CONSUMIDOR DE ORDENES, EL HILO DEL RIEGO, EL MENU Y EL HILO DEL MONITOR
    public static Riego riego_actual = null;

    //PRODUCTOR DE KAFKA COMPARTIDO Y HILO CONSUMIDOR DE ordenes-ws
    public static ProductorKafka productor = null;
    public static volatile Hilo_Kafka_Engine hilo_kafka = null;

    //CARPETA DEL FICHERO riego-<ID_ESTACION>.txt (VARIABLE DE ENTORNO WM_RIEGO_DIR; EN DOCKER, EL VOLUMEN /data)
    public static String carpeta_riegos = ".";

    //------------------------------------------------------------------------------------------------------------------------------------
    //TRUE CUANDO EL MOTOR YA PUEDE RECIBIR ORDENES DE CENTRAL
    //HASTA ENTONCES SE RESPONDE KO A SALUD: SI NO, CENTRAL PODRIA ENVIAR UN INICIAR QUE NUNCA SE LEERIA
    public static boolean kafkaListo(){
        Hilo_Kafka_Engine h = hilo_kafka;
        return h != null && h.estaListo();
    }

    //CADA MENSAJE VIAJA EN UNA TRAMA <STX><DATOS><ETX><LRC> Y SE CONFIRMA CON ACK O NACK (CLASE Trama)
    //LOS USA Hilo_Monitor PARA EL ID Y LOS SALUD
    public static void escribeSocket(Socket socket, String cadena) throws IOException{
        Trama.enviar(socket, cadena);
    }

    public static String leeSocket(Socket socket) throws IOException{
        return Trama.recibir(socket);
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //CANAL CIFRADO CON CENTRAL POR KAFKA

    //LA CLAVE CON LA QUE SE CIFRA Y DESCIFRA AHORA: LA SIMULADA SI HAY, SI NO LA BUENA
    public static String claveEnUso(){
        String simulada = clave_simulada;
        return simulada != null ? simulada : clave;
    }

    //ENVIA UN MENSAJE CIFRADO A CENTRAL POR telemetria-ws (CLAVE DEL MENSAJE DE KAFKA: EL ID, EN CLARO)
    //FALSE SI NO SE HA PODIDO: SIN CLAVE, ERROR DE CIFRADO O KAFKA NO RESPONDE
    public static boolean enviarCentral(String mensaje){
        String c = claveEnUso();
        if(c == null || productor == null){
            System.out.println("NO SE PUEDE ENVIAR " + mensaje.split("#")[0] + " A CENTRAL: TODAVIA NO HAY CLAVE AES");
            return false;
        }
        try{
            return productor.enviar("telemetria-ws", id_estacion, Cifrado.cifrar(mensaje, c, id_estacion));
        }catch(java.security.GeneralSecurityException e){
            System.err.println("NO SE HA PODIDO CIFRAR EL MENSAJE: " + e.getMessage());
            return false;
        }
    }

    //REVOCAR (ORDEN DE CENTRAL): SE PARA EL RIEGO SI LO HAY (SU FIN SALE TODAVIA CON LA CLAVE ANTIGUA), SE CONFIRMA CON
    //REVOCADA#ID (TAMBIEN CON LA ANTIGUA) Y SE BORRA LA CLAVE. SIN CLAVE NO SE PUEDE REGAR NI HABLAR CON CENTRAL HASTA QUE
    //EL MONITOR SE VUELVA A AUTENTICAR Y NOS PASE LA NUEVA
    public static synchronized void revocar(){
        terminarRiego("CLAVES_REVOCADAS");
        enviarCentral("REVOCADA#" + id_estacion);
        clave = null;
        clave_simulada = null;
        error_cifrado = false;
        claves_revocadas = true;
        System.out.println("CENTRAL HA REVOCADO LAS CLAVES: ESTACION FUERA DE SERVICIO HASTA QUE EL MONITOR SE VUELVA A AUTENTICAR");
    }

    //MENU: SIMULA UNA CLAVE CAMBIADA EN ESTE EXTREMO (O RESTAURA LA BUENA)
    //CON LA CLAVE CAMBIADA NI CENTRAL ENTIENDE AL ENGINE NI EL ENGINE A CENTRAL: LOS DOS LO MUESTRAN, Y EL FRONT TAMBIEN
    //AL RESTAURARLA, EL SIGUIENTE LATIDO YA SE ENTIENDE Y TODO SE RECUPERA SOLO
    public static void cambiarClaveSimulada(){
        if(clave_simulada == null){
            if(clave == null){
                System.out.println("TODAVIA NO HAY CLAVE AES: NO HAY NADA QUE CAMBIAR");
                return;
            }
            clave_simulada = Cifrado.claveAleatoria();
            System.out.println("CLAVE CAMBIADA (SIMULADA): A PARTIR DE AHORA CENTRAL Y ESTE ENGINE NO SE ENTIENDEN");
        }else{
            clave_simulada = null;
            System.out.println("CLAVE RESTAURADA: EN EL SIGUIENTE LATIDO LA COMUNICACION SE RECUPERA SOLA");
        }
    }

    //DECIMALES SIEMPRE CON PUNTO (CENTRAL LOS LEE CON Double.parseDouble): CON EL FORMATO POR DEFECTO, UN WINDOWS EN ESPAÑOL PONDRIA COMA
    public static String numero(double valor){
        return String.format(Locale.ROOT, "%.2f", valor);
    }

    //====================================================================================================================================
    //RIEGOS. TODOS LOS METODOS QUE TOCAN riego_actual SON static synchronized: SE EJECUTAN DE UNO EN UNO

    //MOTIVO POR EL QUE NO SE PUEDE REGAR AHORA, O NULL SI SE PUEDE
    public static synchronized String motivoNoRegar(){
        if(sin_monitor){
            return "ESTACION_SIN_MONITOR";
        }
        if(averia){
            return "ESTACION_AVERIADA";
        }
        if(bloqueada){
            return "ESTACION_FUERA_DE_SERVICIO";
        }
        if(alerta_clima){
            return "ALERTA_DE_CLIMA";
        }
        if(clave == null){
            return "SIN_CLAVE_AES";
        }
        if(riego_actual != null){
            return "ESTACION_OCUPADA";
        }
        return null;
    }

    //INICIAR: SI SE PUEDE REGAR, ABRE LA VALVULA, ENVIA INICIADO Y ARRANCA EL HILO DEL RIEGO. SI NO, ENVIA RECHAZADO
    public static synchronized void iniciarRiego(String id_peticion, String id_operario, int duracion){
        String motivo = motivoNoRegar();
        if(motivo == null && duracion <= 0){
            motivo = "DURACION_INCORRECTA";
        }

        if(motivo != null){
            System.out.println("RIEGO RECHAZADO POR: " + motivo);
            //RECHAZADO#ID_ESTACION#ID_PETICION#MOTIVO
            enviarCentral("RECHAZADO#" + id_estacion + "#" + id_peticion + "#" + motivo);
            return;
        }

        riego_actual = new Riego(id_peticion, id_operario, duracion);
        System.out.println("VALVULA ABIERTA: RIEGO DE " + duracion + " SEGUNDOS PARA " + id_operario);
        //INICIADO#ID_ESTACION#ID_PETICION
        enviarCentral("INICIADO#" + id_estacion + "#" + id_peticion);
        guardarFichero(riego_actual);

        Thread hilo_riego = new Hilo_Riego(riego_actual);
        hilo_riego.start();
    }

    //UN SEGUNDO DE RIEGO (LO LLAMA Hilo_Riego): CAUDAL Y VOLUMEN, DATOS Y FICHERO. SI SE LLEGA AL TIEMPO, FIN
    //DEVUELVE FALSE CUANDO ESE RIEGO YA NO ESTA EN MARCHA, PARA QUE EL HILO TERMINE
    public static synchronized boolean segundoDeRiego(Riego riego){
        //LO HAN PARADO MIENTRAS EL HILO DORMIA (CENTRAL, EL MENU, UNA AVERIA, SIN MONITOR...)
        if(riego_actual != riego){
            return false;
        }

        riego.segundosRegados++;
        riego.caudal = 8 + Math.random() * 4;
        riego.volumen = riego.volumen + riego.caudal / 60;

        System.out.println("REGANDO: " + riego.segundosRegados + " DE " + riego.duracionMaxima + " SEGUNDOS, "
                           + numero(riego.caudal) + " L/MIN, " + numero(riego.volumen) + " LITROS");

        //DATOS#ID_ESTACION#ID_PETICION#ID_OPERARIO#CAUDAL#VOLUMEN
        enviarCentral("DATOS#" + id_estacion + "#" + riego.idPeticion + "#" + riego.idOperario
                                                       + "#" + numero(riego.caudal) + "#" + numero(riego.volumen));
        guardarFichero(riego);

        if(riego.segundosRegados >= riego.duracionMaxima){
            terminarRiego("TIEMPO");
            return false;
        }
        return true;
    }

    //CIERRA LA VALVULA Y ENVIA EL FIN CON EL MOTIVO. SI EL FIN SE HA ENVIADO, BORRA EL FICHERO
    //DEVUELVE FALSE SI NO HABIA NINGUN RIEGO EN MARCHA
    public static synchronized boolean terminarRiego(String motivo){
        if(riego_actual == null){
            return false;
        }

        Riego riego = riego_actual;
        riego_actual = null;
        System.out.println("VALVULA CERRADA (" + motivo + "): " + numero(riego.volumen) + " LITROS EN " + riego.segundosRegados + " SEGUNDOS");

        //FIN#ID_ESTACION#ID_PETICION#ID_OPERARIO#VOLUMEN#DURACION#MOTIVO
        if(enviarCentral("FIN#" + id_estacion + "#" + riego.idPeticion + "#" + riego.idOperario
                                                          + "#" + numero(riego.volumen) + "#" + riego.segundosRegados + "#" + motivo)){
            borrarFichero();
        }else{
            System.out.println("NO SE HA PODIDO ENVIAR EL FIN: SE QUEDA EN EL FICHERO Y SE ENVIARA AL VOLVER A ARRANCAR");
        }
        return true;
    }

    //BLOQUEAR (ORDEN DE CENTRAL): FUERA DE SERVICIO. SI ESTABA REGANDO, PARA CON MOTIVO BLOQUEO
    public static synchronized void bloquear(){
        bloqueada = true;
        System.out.println("ESTACION FUERA DE SERVICIO");
        terminarRiego("BLOQUEO");
    }

    //ACTIVAR (ORDEN DE CENTRAL): VUELVE A ESTAR DISPONIBLE
    public static synchronized void activar(){
        bloqueada = false;
        System.out.println("ESTACION ACTIVADA");
    }

    //ALERTA_CLIMA (ORDEN DE CENTRAL): NO SE ADMITEN RIEGOS NUEVOS
    //A DIFERENCIA DE BLOQUEAR, NO PARA EL RIEGO EN MARCHA: TERMINA CON NORMALIDAD Y DESPUES LA ESTACION QUEDA FUERA DE SERVICIO
    public static synchronized void alertaClima(String motivo){
        boolean nueva = !alerta_clima;
        alerta_clima = true;
        motivo_alerta = motivo;
        if(!nueva){
            //CENTRAL LA REPITE AL VOLVER A CONECTAR: NO HACE FALTA AVISAR OTRA VEZ
            return;
        }
        if(riego_actual != null){
            System.out.println("ALERTA DE CLIMA (" + motivo + "): EL RIEGO EN MARCHA TERMINA Y DESPUES LA ESTACION QUEDA FUERA DE SERVICIO");
        }else{
            System.out.println("ALERTA DE CLIMA (" + motivo + "): ESTACION FUERA DE SERVICIO");
        }
    }

    //FIN_ALERTA (ORDEN DE CENTRAL): SE PUEDE VOLVER A REGAR (SI NO HAY OTRO MOTIVO, COMO UN BLOQUEO)
    public static synchronized void finAlerta(){
        if(!alerta_clima){
            return;
        }
        alerta_clima = false;
        motivo_alerta = null;
        System.out.println("FIN DE LA ALERTA DE CLIMA: " + estado());
    }

    //MENU: SIMULA O REPARA UNA AVERIA (FUGA). SI ESTABA REGANDO, PARA EN EL ACTO CON MOTIVO FUGA
    //EL MONITOR LO NOTA EN EL SIGUIENTE SALUD (KO) Y AVISA A CENTRAL
    public static synchronized void cambiarAveria(){
        averia = !averia;
        if(averia){
            System.out.println("AVERIA (FUGA) SIMULADA!!");
            terminarRiego("FUGA");
        }else{
            System.out.println("AVERIA REPARADA");
        }
    }

    //HILO DEL MONITOR: SIN MONITOR LA ESTACION QUEDA AVERIADA Y NO ADMITE RIEGOS NUEVOS, NI SIQUIERA MANUALES
    //EL RIEGO EN CURSO, SI LO HAY, TERMINA CON NORMALIDAD (GUIA DE LA RELEASE 1: "SI HUBIERA UN RIEGO EN MARCHA ESTE FINALIZARA
    //SALVO QUE EL ENGINE TAMBIEN HUBIERA CAIDO"): LAS ORDENES, LA TELEMETRIA Y EL FIN VAN POR KAFKA Y NO NECESITAN AL MONITOR
    public static synchronized void monitorCaido(){
        if(riego_actual != null){
            System.out.println("EL RIEGO EN CURSO SIGUE HASTA SU FIN. DESPUES NO SE ADMITEN RIEGOS HASTA QUE VUELVA EL MONITOR");
        }
    }

    //ESTADO PARA MOSTRAR EN PANTALLA
    public static synchronized String estado(){
        if(sin_monitor){
            return "AVERIADA (SIN MONITOR)";
        }
        if(averia){
            return "AVERIADA (FUGA)";
        }
        if(bloqueada){
            return "FUERA DE SERVICIO";
        }
        if(riego_actual != null){
            String texto = "REGANDO (" + riego_actual.segundosRegados + " DE " + riego_actual.duracionMaxima + " SEGUNDOS, "
                           + numero(riego_actual.volumen) + " LITROS, " + riego_actual.idOperario + ")";
            if(alerta_clima){
                texto = texto + " - ALERTA DE CLIMA (" + motivo_alerta + "): AL TERMINAR QUEDA FUERA DE SERVICIO";
            }
            return texto;
        }
        if(alerta_clima){
            return "FUERA DE SERVICIO (ALERTA DE CLIMA: " + motivo_alerta + ")";
        }
        return "DISPONIBLE";
    }

    //TRUE SI ESTA EN MARCHA EL RIEGO DE ESA PETICION (PARA EL RIEGO MANUAL)
    public static synchronized boolean regando(String id_peticion){
        return riego_actual != null && riego_actual.idPeticion.equals(id_peticion);
    }

    //====================================================================================================================================
    //FICHERO riego-<ID_ESTACION>.txt: UNA LINEA ID_PETICION#ID_OPERARIO#SEGUNDOS_REGADOS#VOLUMEN
    //SE REESCRIBE CADA SEGUNDO MIENTRAS RIEGA Y SE BORRA AL ENVIAR EL FIN. SI EL MOTOR SE CAE, AL VOLVER SE ENVIA EL FIN (CAIDA)
    //EL ID VA EN EL NOMBRE PORQUE PUEDE HABER VARIAS ESTACIONES EN EL MISMO PC (O EN EL MISMO VOLUMEN DE DOCKER)

    public static File fichero(){
        return new File(carpeta_riegos, "riego-" + id_estacion + ".txt");
    }

    public static void guardarFichero(Riego riego){
        //false: SE SOBREESCRIBE ENTERO
        try(PrintWriter fichero = new PrintWriter(new FileWriter(fichero(), false))){
            fichero.println(riego.idPeticion + "#" + riego.idOperario + "#" + riego.segundosRegados + "#" + numero(riego.volumen));
        }catch(IOException e){
            System.err.println("NO SE HA PODIDO GUARDAR EL FICHERO DEL RIEGO!!");
            System.err.println("Error: " + e.toString());
        }
    }

    public static void borrarFichero(){
        File f = fichero();
        if(f.exists() && !f.delete()){
            System.err.println("NO SE HA PODIDO BORRAR EL FICHERO DEL RIEGO: " + f.getPath());
        }
    }

    //AL ARRANCAR: SI QUEDO UN RIEGO A MEDIAS (EL MOTOR SE CAYO REGANDO), SE ENVIA SU FIN CON MOTIVO CAIDA Y SE BORRA EL FICHERO
    //ASI LA ESTACION NO PIERDE LO QUE YA HABIA REGADO, COMO PIDE LA GUIA
    public static void recuperarRiego(){
        File f = fichero();
        if(!f.exists()){
            return;
        }

        String linea = null;
        try(BufferedReader fichero = new BufferedReader(new FileReader(f))){
            linea = fichero.readLine();
        }catch(IOException e){
            System.err.println("NO SE HA PODIDO LEER EL FICHERO DEL RIEGO!!");
            System.err.println("Error: " + e.toString());
            return;
        }
        //EL FICHERO YA ESTA CERRADO: EN WINDOWS NO SE PUEDE BORRAR UN FICHERO ABIERTO

        String[] split;
        if(linea == null || (split = linea.split("#")).length != 4){
            System.out.println("EL FICHERO DEL RIEGO ESTA MAL, SE BORRA: " + linea);
            borrarFichero();
            return;
        }

        System.out.println("QUEDO UN RIEGO A MEDIAS: " + split[3] + " LITROS EN " + split[2] + " SEGUNDOS PARA " + split[1] + ". SE ENVIA SU FIN");
        //FIN#ID_ESTACION#ID_PETICION#ID_OPERARIO#VOLUMEN#DURACION#CAIDA
        if(enviarCentral("FIN#" + id_estacion + "#" + split[0] + "#" + split[1] + "#" + split[3] + "#" + split[2] + "#CAIDA")){
            borrarFichero();
        }else{
            System.out.println("NO SE HA PODIDO ENVIAR EL FIN: SE INTENTARA EN EL PROXIMO ARRANQUE");
        }
    }

    //====================================================================================================================================
    //MENU (TECLADO): AVERIA, RIEGO MANUAL Y PARAR. SI NO HAY TECLADO (DOCKER SIN -it), EL MOTOR SIGUE FUNCIONANDO SIN MENU
    public static void menu(BufferedReader buffer){
        String opcion;

        try{
            while(true){
                System.out.println();
                String texto_clave;
                if(clave == null && claves_revocadas){
                    texto_clave = " [SIN CLAVE AES: REVOCADA POR CENTRAL]";
                }else if(clave == null){
                    texto_clave = " [SIN CLAVE AES]";
                }else if(clave_simulada != null){
                    texto_clave = " [CLAVE CAMBIADA (SIMULADA)]";
                }else{
                    texto_clave = " [CON CLAVE AES]";
                }
                if(error_cifrado){
                    texto_clave = texto_clave + " [MENSAJES CON WM_CENTRAL NO COMPRENSIBLES]";
                }
                System.out.println("----- ESTACION " + id_estacion + ": " + estado() + texto_clave + " -----");
                if(averia){
                    System.out.println("1. REPARAR LA AVERIA");
                }else{
                    System.out.println("1. SIMULAR UNA AVERIA (FUGA)");
                }
                System.out.println("2. PEDIR UN RIEGO MANUAL");
                System.out.println("3. PARAR EL RIEGO");
                System.out.println("4. VER EL ESTADO");
                if(clave_simulada == null){
                    System.out.println("5. SIMULAR UNA CLAVE CAMBIADA");
                }else{
                    System.out.println("5. RESTAURAR LA CLAVE BUENA");
                }
                System.out.println("OPCION: ");

                opcion = buffer.readLine();
                if(opcion == null){
                    System.out.println("NO HAY TECLADO: EL MOTOR SIGUE FUNCIONANDO SIN MENU");
                    return;
                }

                switch(opcion.trim()){
                    case "1":
                        cambiarAveria();
                    break;

                    case "2":
                        riegoManual(buffer);
                    break;

                    case "3":
                        //PARADA DESDE EL MENU: LA HACE EL MOTOR DIRECTAMENTE
                        if(!terminarRiego("PARADA_MANUAL")){
                            System.out.println("NO HAY NINGUN RIEGO EN MARCHA");
                        }
                    break;

                    case "4":
                        //EL ESTADO YA SE MUESTRA AL VOLVER AL MENU
                    break;

                    case "5":
                        cambiarClaveSimulada();
                    break;

                    default:
                        System.out.println("OPCION INCORRECTA!!");
                }
            }
        }catch(IOException e){
            System.err.println("Error: " + e.toString());
        }
    }

    //RIEGO MANUAL: TAMBIEN PASA POR CENTRAL, QUE ES QUIEN DECIDE. SE PUBLICA UNA PETICION CON WS COMO OPERARIO
    //Y SE ESPERA HASTA 10 SEGUNDOS A QUE LLEGUE EL INICIAR (CENTRAL NO RESPONDE A LA ESTACION SI DENIEGA)
    public static void riegoManual(BufferedReader buffer) throws IOException{
        //SIN MONITOR NO SE ADMITEN RIEGOS, NI SIQUIERA MANUALES. TAMPOCO AVERIADA, BLOQUEADA, CON ALERTA DE CLIMA O YA REGANDO
        String motivo = motivoNoRegar();
        if(motivo != null){
            System.out.println("NO SE PUEDE REGAR AHORA: " + motivo);
            return;
        }

        System.out.println("DURACION EN SEGUNDOS: ");
        String texto = buffer.readLine();
        if(texto == null){
            return;
        }
        int duracion;
        try{
            duracion = Integer.parseInt(texto.trim());
        }catch(NumberFormatException e){
            System.out.println("LA DURACION TIENE QUE SER UN NUMERO!!");
            return;
        }
        if(duracion <= 0){
            System.out.println("LA DURACION TIENE QUE SER MAYOR QUE 0!!");
            return;
        }

        String id_peticion = UUID.randomUUID().toString();
        //PETICION#ID_PETICION#WS#ID_ESTACION#DURACION, CIFRADA POR telemetria-ws (YA NO POR peticiones-riego, QUE VA EN CLARO)
        if(!enviarCentral("PETICION#" + id_peticion + "#WS#" + id_estacion + "#" + duracion)){
            System.out.println("IMPOSIBLE CONECTAR CON WM_CENTRAL!! (NO SE HA PODIDO ENVIAR LA PETICION A KAFKA)");
            return;
        }
        System.out.println("PETICION ENVIADA A CENTRAL, ESPERANDO AUTORIZACION...");

        try{
            for(int i = 0; i < 50; i++){
                if(regando(id_peticion)){
                    System.out.println("RIEGO MANUAL AUTORIZADO!!");
                    return;
                }
                Thread.sleep(200);
            }
        }catch(InterruptedException e){
            return;
        }
        System.out.println("CENTRAL NO HA AUTORIZADO EL RIEGO (ESTACION NO DISPONIBLE O IMPOSIBLE CONECTAR CON WM_CENTRAL)");
    }

    public static void main(String args[]){

        //--------------------------------------------------------------------------------------------------------------------------------
        //VALIDAR ARGUMENTOS
        if(args.length != 4){
            System.err.println("ARGUMENTOS INCORRECTOS!!");
            System.err.println("USO: /IP_kafka /puerto_kafka /IP_monitor /puerto_monitor");
            System.exit(1);
        }

        //VALIDACION DE PUERTOS
        int puerto_kafka;
        int puerto_monitor;
        try{
            puerto_kafka = Integer.parseInt(args[1]);
            puerto_monitor = Integer.parseInt(args[3]);
        }catch(NumberFormatException e){
            System.err.println("LOS PUERTOS TIENEN QUE SER NUMEROS!!");
            System.exit(1);
            return;
        }

        System.out.println("Kafka se encuentra en: " + args[0] + ":" + puerto_kafka);
        System.out.println("El monitor se encuentra en: " + args[2] + ":" + puerto_monitor);

        //CARPETA DEL FICHERO DEL RIEGO (EN DOCKER LA FIJA EL Dockerfile: /data)
        carpeta_riegos = System.getenv().getOrDefault("WM_RIEGO_DIR", ".");

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO DEL MONITOR: SE LANZA LO PRIMERO Y DURA TODO EL PROGRAMA
        //SE CONECTA AL MONITOR, RECIBE EL ID Y RESPONDE A SALUD. SI EL MONITOR SE CAE, SE VUELVE A CONECTAR
        //TIENE QUE ESTAR RESPONDIENDO A SALUD MIENTRAS SE PREPARA KAFKA: SI NO, EL MONITOR NOS DARIA POR CAIDOS
        Thread hilo_monitor = new Hilo_Monitor(args[2], puerto_monitor);
        hilo_monitor.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //ESPERAR EL ID: SIN EL NO SE SABE QUE ORDENES SON NUESTRAS NI COMO SE LLAMA EL FICHERO DEL RIEGO
        try{
            while(id_estacion == null){
                Thread.sleep(200);
            }
        }catch(InterruptedException e){
            return;
        }

        //--------------------------------------------------------------------------------------------------------------------------------
        //ESPERAR LA CLAVE AES: SIN ELLA NO SE PUEDE HABLAR CON CENTRAL (TODO LO DE KAFKA VA CIFRADO)
        //LLEGA DEL MONITOR EN CUANTO ESTE SE AUTENTICA EN CENTRAL. MIENTRAS, SE RESPONDE KO A SALUD (KAFKA NO ESTA LISTO)
        //ASI EL FIN DE UN RIEGO A MEDIAS SE ENVIA YA CIFRADO Y CENTRAL LO ENTIENDE
        if(clave == null){
            System.out.println("ESPERANDO LA CLAVE AES (LLEGA CUANDO EL MONITOR SE AUTENTICA EN CENTRAL)...");
        }
        try{
            while(clave == null){
                Thread.sleep(200);
            }
        }catch(InterruptedException e){
            return;
        }

        //--------------------------------------------------------------------------------------------------------------------------------
        //CREAR UN PRODUCTOR DE KAFKA COMPARTIDO
        String servidor_kafka = args[0] + ":" + puerto_kafka;
        productor = new ProductorKafka(servidor_kafka);

        //--------------------------------------------------------------------------------------------------------------------------------
        //REVISAR SI QUEDO UN RIEGO A MEDIAS (ANTES DE ACEPTAR ORDENES NUEVAS)
        recuperarRiego();

        //--------------------------------------------------------------------------------------------------------------------------------
        //LATIDO CIFRADO A CENTRAL CADA 2 SEGUNDOS: SI CENTRAL NO LO PUEDE DESCIFRAR, SABE QUE LAS CLAVES NO COINCIDEN
        Thread latido = new Hilo_Latido();
        latido.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO CONSUMIDOR DE ORDENES (ordenes-ws)
        //MIENTRAS NO TENGA PARTICIONES ASIGNADAS, kafkaListo() DEVUELVE FALSE Y SE RESPONDE KO A SALUD
        hilo_kafka = new Hilo_Kafka_Engine(servidor_kafka, id_estacion);
        hilo_kafka.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //MENU: AVERIA, RIEGO MANUAL Y PARAR EL RIEGO
        menu(new BufferedReader(new InputStreamReader(System.in)));
    }
}
