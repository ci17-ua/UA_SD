package com.watermanagement.central;

import java.io.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.SSLContext;

import com.watermanagement.central.auditoria.Auditoria;
import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.db.EsquemaBD;
import com.watermanagement.central.seguridad.AlmacenTLS;
import com.watermanagement.central.kafka.ProductorKafka;
import com.watermanagement.central.web.Consola;
import com.watermanagement.central.web.DashboardServer;

public class WM_Central{

    //PUERTO DEL PANEL WEB SI NO SE PASA EL CUARTO ARGUMENTO
    public static final int PUERTO_WEB = 8080;

    public static void main(String args[]){

        //--------------------------------------------------------------------------------------------------------------------------------
        //A PARTIR DE AQUI, TODO LO QUE SE ESCRIBE EN PANTALLA SE GUARDA TAMBIEN PARA LA ACTIVIDAD DEL PANEL WEB
        Consola.instalar();

        //--------------------------------------------------------------------------------------------------------------------------------
        //VALIDAR ARGUMENTOS (EL PUERTO DEL PANEL WEB ES OPCIONAL)
        //EL PANEL WEB ES LA INTERFAZ GRAFICA DE CENTRAL (ESTADO CON COLORES Y ORDENES). EL FRONT ES EL PANEL PUBLICO, SOLO DE CONSULTA
        if(args.length != 3 && args.length != 4){
            System.err.println("ARGUMENTOS INCORRECTOS!!");
            System.err.println("USO: /puerto_escucha_monitor /IP_kafka /puerto_escucha_kafka [/puerto_panel_web (por defecto " + PUERTO_WEB + ")]");
            System.exit(1);
        }

        //VALIDACION DE PUERTOS
        int puerto_monitor;
        int puerto_web = PUERTO_WEB;
        try{
            puerto_monitor = Integer.parseInt(args[0]);
            Integer.parseInt(args[2]);
            if(args.length == 4){
                puerto_web = Integer.parseInt(args[3]);
            }
        }catch(NumberFormatException e){
            System.err.println("LOS PUERTOS TIENEN QUE SER NUMEROS!!");
            System.exit(1);
            return;
        }

        System.out.println("El sistema central escucha al monitor por el puerto: " + puerto_monitor);
        System.out.println("El Kafka se encuentra en: " + args[1] + ":" + args[2]);
        System.out.println("El panel web escucha por el puerto: " + puerto_web);

        //--------------------------------------------------------------------------------------------------------------------------------
        //ABRIR LA BASE DE DATOS COMPARTIDA, CREAR LAS TABLAS QUE FALTEN Y PREPARAR LA AUDITORIA
        //(LOS OPERARIOS NO SE INSERTAN AQUI: CADA UNO SE DA DE ALTA CON SU PRIMERA PETICION)
        String rutaDB = System.getenv().getOrDefault("WM_DB_PATH", "watermanagement.db");
        String rutaAuditoria = System.getenv().getOrDefault("WM_AUDITORIA_PATH", "auditoria.jsonl");
        DatabaseManager dbmg = new DatabaseManager(rutaDB);
        System.out.println("Base de datos: " + rutaDB);
        System.out.println("Fichero de auditoria: " + rutaAuditoria);

        //--------------------------------------------------------------------------------------------------------------------------------
        //CERTIFICADO DEL SOCKET TLS CON LOS MONITORS (EL MISMO QUE WM_Registry). SIN EL, CENTRAL NO ARRANCA
        //  WM_KEYSTORE           ALMACEN PKCS12 (POR DEFECTO servidor.p12; EN DOCKER /certificados/servidor.p12)
        //  WM_KEYSTORE_PASSWORD  SU CONTRASEÑA (EN secretos.env, QUE NO SE SUBE A GITHUB)
        String rutaAlmacen = System.getenv().getOrDefault("WM_KEYSTORE", "servidor.p12");
        String claveAlmacen = System.getenv("WM_KEYSTORE_PASSWORD");
        SSLContext ssl = null;
        if(claveAlmacen == null || claveAlmacen.isEmpty()){
            System.err.println("FALTA LA VARIABLE WM_KEYSTORE_PASSWORD CON LA CONTRASEÑA DEL CERTIFICADO!! (VA EN secretos.env)");
            System.exit(1);
        }
        try{
            ssl = AlmacenTLS.crear(rutaAlmacen, claveAlmacen.toCharArray());
            System.out.println("Certificado del socket TLS: " + rutaAlmacen);
        }catch(Exception e){
            System.err.println("NO SE HA PODIDO CARGAR EL CERTIFICADO " + rutaAlmacen + "!! (¿EXISTE? ¿ES CORRECTA LA CONTRASEÑA?)");
            System.err.println("Error: " + e.toString());
            System.exit(1);
        }

        //--------------------------------------------------------------------------------------------------------------------------------
        //CARGAR LAS ESTACIONES DE LA BBDD A MEMORIA
        //TODAS EMPIEZAN DESCONECTADAS (TAMBIEN EN LA BD) Y CON SUS INDICADORES: BLOQUEADA, ALERTA DE CLIMA Y CLAVES REVOCADAS
        Map<String, Estacion> registro = new ConcurrentHashMap<>();

        try{
            dbmg.crearTablas();
            Auditoria.iniciar(rutaDB, rutaAuditoria);
            dbmg.prepararArranque();
            List<Estacion> estaciones = dbmg.cargarEstaciones();

            for(Estacion e : estaciones){
                registro.put(e.idEstacion, e);
            }
            dbmg.guardarSistema("central_arranque", EsquemaBD.ahora());
            System.out.println("SE HA CARGADO LA BASE DE DATOS CORRECTAMENTE!!");
            //LAS ESTACIONES YA REGISTRADAS, CON SU UBICACION. HASTA QUE CONECTE SU MONITOR, TODAS ESTAN DESCONECTADAS
            mostrarEstaciones(registro);
        }catch(Exception e){
            System.err.println("ERROR AL INICIAR LA BASE DE DATOS!!");
            System.err.println("Error: " + e.toString());
            System.exit(1);
        }

        //--------------------------------------------------------------------------------------------------------------------------------
        //ANOTAR HORA DE ARRANQUE, COMPROBAR PARA CADA RIEGO QUE EL TIEMPO ES POSTERIOR
        long horaArranque = System.currentTimeMillis();

        //--------------------------------------------------------------------------------------------------------------------------------
        //CREAR UN PRODUCTOR DE KAFKA COMPARTIDO (LO USAN TODOS LOS HILOS)
        String servidor_kafka = args[1] + ":" + args[2];
        ProductorKafka productor = new ProductorKafka(servidor_kafka);

        //CANAL CIFRADO CON LOS ENGINES (ordenes-ws): CADA ORDEN SE CIFRA CON LA CLAVE AES DE SU ESTACION
        CanalWS.iniciar(productor, dbmg);

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO QUE ACEPTA CONEXIONES DE ESTACIONES
        Thread aceptador = new Hilo_Acept_Sock(puerto_monitor, dbmg, registro, productor, ssl);
        System.out.println("SE ACABA DE DELEGAR LA ACEPTACION DE ESTACIONES A OTRO HILO!!");
        aceptador.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO CONSUMIDOR DE KAFKA: PETICIONES DE RIEGO Y TELEMETRIA DE LAS ESTACIONES
        Thread consumidor = new Hilo_Kafka_Central(servidor_kafka, dbmg, registro, productor, horaArranque);
        consumidor.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO DEL LATIDO: ESTADO DE LAS ESTACIONES PARA LOS FO CADA 2 SEGUNDOS Y RESERVAS SIN RESPUESTA DEL ENGINE
        Thread latido = new Hilo_Latido(registro, productor, dbmg);
        latido.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO DEL CLIMA: CADA SEGUNDO MIRA EN LA BD LAS ALERTAS QUE HA ESCRITO API_Central (CON LO QUE LE ENVIA WM_W)
        //Y PARA O RESTAURA LAS ESTACIONES AFECTADAS
        Thread clima = new Hilo_Clima(registro, productor, dbmg);
        clima.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO DE ALTAS Y BAJAS: CADA 2 SEGUNDOS MIRA EN LA BD LAS ESTACIONES QUE HA DADO DE ALTA O DE BAJA WM_Registry
        Thread altas_bajas = new Hilo_Registro(registro, productor, dbmg);
        altas_bajas.start();

        //--------------------------------------------------------------------------------------------------------------------------------
        //ORDENES A UNA ESTACION O A TODAS (INICIAR RIEGO, BLOQUEAR, ACTIVAR Y REVOCAR LAS CLAVES): LAS USAN EL PANEL WEB Y EL MENU
        Ordenes ordenes = new Ordenes(registro, dbmg, productor);

        //--------------------------------------------------------------------------------------------------------------------------------
        //PANEL WEB POR HTTPS (SUS PROPIOS HILOS ATIENDEN A LOS NAVEGADORES). SI NO ARRANCA, CENTRAL SIGUE CON EL MENU
        DashboardServer panel = new DashboardServer(puerto_web, registro, ordenes, ssl);
        panel.arrancar();

        //--------------------------------------------------------------------------------------------------------------------------------
        //HILO PRINCIPAL: MENU DE CENTRAL
        menu(ordenes, registro);
    }

    //====================================================================================================================================
    //MENU (TECLADO). SI NO HAY TECLADO (DOCKER SIN -it), CENTRAL SIGUE FUNCIONANDO SIN MENU
    //PARA USARLO EN DOCKER: docker attach central (SALIR SIN PARARLO: Ctrl+P Y DESPUES Ctrl+Q)
    public static void menu(Ordenes ordenes, Map<String, Estacion> registro){
        InputStreamReader reader = new InputStreamReader(System.in);
        BufferedReader buffer = new BufferedReader(reader);

        String opcion;
        String id_estacion;
        String texto;
        int duracion;

        try{
            while(true){
                System.out.println();
                System.out.println("----- WM_CENTRAL -----");
                System.out.println("1. VER ESTACIONES");
                System.out.println("2. INICIAR UN RIEGO");
                System.out.println("3. BLOQUEAR (FUERA DE SERVICIO)");
                System.out.println("4. ACTIVAR");
                System.out.println("5. RESTAURAR (REVOCAR) LAS CLAVES DE UNA WS");
                System.out.println("OPCION: ");

                opcion = buffer.readLine();
                if(opcion == null){
                    System.out.println("NO HAY TECLADO: CENTRAL SIGUE FUNCIONANDO SIN MENU");
                    return;
                }

                switch(opcion.trim()){
                    case "1":
                        mostrarEstaciones(registro);
                    break;

                    case "2":
                        id_estacion = pedirEstacion(buffer);
                        if(id_estacion == null){
                            break;
                        }
                        System.out.println("DURACION EN SEGUNDOS: ");
                        texto = buffer.readLine();
                        if(texto == null){
                            break;
                        }
                        try{
                            duracion = Integer.parseInt(texto.trim());
                        }catch(NumberFormatException e){
                            System.out.println("LA DURACION TIENE QUE SER UN NUMERO!!");
                            break;
                        }
                        ordenes.iniciarRiego(id_estacion, duracion);
                    break;

                    case "3":
                        id_estacion = pedirEstacion(buffer);
                        if(id_estacion != null){
                            ordenes.bloquear(id_estacion);
                        }
                    break;

                    case "4":
                        id_estacion = pedirEstacion(buffer);
                        if(id_estacion != null){
                            ordenes.activar(id_estacion);
                        }
                    break;

                    case "5":
                        id_estacion = pedirEstacion(buffer);
                        if(id_estacion != null){
                            ordenes.revocar(id_estacion);
                        }
                    break;

                    default:
                        System.out.println("OPCION INCORRECTA!!");
                }
            }
        }catch(IOException e){
            System.err.println("Error: " + e.toString());
        }
    }

    //PIDE EL ID DE LA ESTACION, O TODAS. DEVUELVE NULL SI NO SE HA ESCRITO NADA VALIDO
    public static String pedirEstacion(BufferedReader buffer) throws IOException{
        System.out.println("ID DE LA ESTACION (" + Ordenes.TODAS + " PARA TODAS): ");
        String id_estacion = buffer.readLine();
        if(id_estacion == null){
            return null;
        }
        id_estacion = id_estacion.trim();
        if(id_estacion.isEmpty() || id_estacion.contains("#")){
            System.out.println("EL ID DE LA ESTACION NO PUEDE ESTAR VACIO NI CONTENER #!!");
            return null;
        }
        return id_estacion;
    }

    //MUESTRA TODAS LAS ESTACIONES ORDENADAS POR ID: UBICACION, ESTADO Y, SI ESTA REGANDO, OPERARIO, CAUDAL Y VOLUMEN
    public static void mostrarEstaciones(Map<String, Estacion> registro){
        System.out.println("CLIMA: " + Hilo_Clima.texto_servicio);
        if(registro.isEmpty()){
            System.out.println("NO HAY NINGUNA ESTACION REGISTRADA TODAVIA");
            return;
        }

        Estacion e;
        EstadoWS estado;
        Riego riego;
        String linea;

        System.out.println("ESTACIONES REGISTRADAS: " + registro.size());
        for(String id : new TreeSet<>(registro.keySet())){
            e = registro.get(id);
            estado = e.getEstado();
            riego = e.getRiego();

            linea = "  " + e.idEstacion + " - " + e.ubicacion + " - " + estado + motivos(e);
            if(estado == EstadoWS.REGANDO && riego != null){
                linea = linea + " (" + riego.idOperario + ": " + String.format(Locale.ROOT, "%.2f", riego.caudal) + " L/MIN, "
                        + String.format(Locale.ROOT, "%.2f", riego.volumen) + " LITROS)";
            }
            System.out.println(linea);
        }
    }

    //LOS INDICADORES ACTIVOS DE UNA ESTACION, ENTRE CORCHETES: EL MOTIVO DE QUE ESTE FUERA DE SERVICIO
    //(O DE QUE LO VAYA A ESTAR AL RESOLVERSE LA FUGA O AL CONECTARSE)
    public static String motivos(Estacion e){
        List<String> lista = new ArrayList<>();
        synchronized(e){
            if(e.bloqueada){
                lista.add("BLOQUEADA");
            }
            if(e.alertaClima){
                lista.add("ALERTA DE CLIMA");
            }
            if(e.clavesRevocadas){
                lista.add("CLAVES REVOCADAS");
            }
            if(e.errorCifrado){
                lista.add("MENSAJES NO COMPRENSIBLES");
            }
        }
        if(lista.isEmpty()){
            return "";
        }
        return " [" + String.join(", ", lista) + "]";
    }
}
