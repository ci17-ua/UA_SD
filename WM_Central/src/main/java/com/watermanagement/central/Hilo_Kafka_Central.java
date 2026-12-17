package com.watermanagement.central;

import java.sql.SQLException;
import java.util.*;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.security.GeneralSecurityException;

import com.watermanagement.central.auditoria.Auditoria;
import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.kafka.ConsumidorKafka;
import com.watermanagement.central.kafka.IpOperarios;
import com.watermanagement.central.kafka.ProductorKafka;

//HILO QUE LEE DE KAFKA LAS PETICIONES DE RIEGO (peticiones-riego) Y LO QUE PASA EN LAS ESTACIONES (telemetria-ws)
//CONTESTA AL OPERARIO POR respuestas-fo (TAMBIEN LE REENVIA LOS DATOS DE SU RIEGO) Y DA LAS ORDENES A LOS ENGINES POR ordenes-ws
//GUARDA EN LA BD EL RIEGO EN CURSO DE CADA ESTACION, LOS OPERARIOS Y EL ESTADO DE LAS ESTACIONES, Y AUDITA CADA PASO
public class Hilo_Kafka_Central extends Thread{

    //ULTIMA IP CONOCIDA DE CADA OPERARIO (LA DE SU ULTIMA PETICION). LA USA avisar(), QUE ES static, PARA AUDITAR LOS DENEGADOS
    //CON LA IP DEL OPERARIO SIN TENER QUE PREGUNTARLE OTRA VEZ A KAFKA
    public static final Map<String, String> ip_conocida = new java.util.concurrent.ConcurrentHashMap<>();

    public String servidor_kafka;
    public DatabaseManager dbmg;
    public Map<String, Estacion> registro;
    public ProductorKafka productor;
    public long horaArranque;
    public IpOperarios ip_operarios;   //PREGUNTA A KAFKA LA IP DE CADA OPERARIO (SE CREA EN run())

    public Hilo_Kafka_Central(String servidor_kafka, DatabaseManager dbmg, Map<String, Estacion> registro, ProductorKafka productor, long horaArranque){
        this.servidor_kafka = servidor_kafka;
        this.dbmg = dbmg;
        this.registro = registro;
        this.productor = productor;
        this.horaArranque = horaArranque;
    }

    public void run(){
        //EL CONSUMIDOR SE CREA Y SE USA SOLO EN ESTE HILO
        //GRUPO FIJO: TRAS UNA CAIDA, CENTRAL SIGUE DONDE LO DEJO Y NO PIERDE LOS FIN QUE LLEGARON MIENTRAS TANTO
        ConsumidorKafka consumidor = new ConsumidorKafka(servidor_kafka, "central", List.of("peticiones-riego", "telemetria-ws"));
        ip_operarios = new IpOperarios(servidor_kafka);
        System.out.println("SE HA CREADO EL HILO CONSUMIDOR DE KAFKA CORRECTAMENTE");

        while(true){
            for(ConsumerRecord<String, String> mensaje : consumidor.recibir()){
                procesar(mensaje);
            }
        }
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //UN MENSAJE DE KAFKA (peticiones-riego EN CLARO, telemetria-ws CIFRADO)
    public void procesar(ConsumerRecord<String, String> mensaje){
        String cadena;
        String[] split;
        Estacion e;

        cadena = mensaje.value();

        //peticiones-riego: LAS PETICIONES DE LOS FO Y DEL MENU DE CENTRAL, EN CLARO (EL FO NO CIFRA)
        if(mensaje.topic().equals("peticiones-riego")){
            split = cadena.split("#");
            try{
                if(split[0].equals("PETICION")){
                    peticion(split, mensaje.timestamp());
                }else{
                    System.out.println("MENSAJE DE KAFKA DESCONOCIDO: " + cadena);
                }
            }catch(Exception ex){
                System.err.println("ERROR AL PROCESAR LA PETICION: " + cadena);
                System.err.println("Error: " + ex.toString());
            }
            return;
        }

        //telemetria-ws: CIFRADO CON LA CLAVE DE LA ESTACION. LA CLAVE DEL MENSAJE (EN CLARO) DICE DE QUE ESTACION ES
        e = (mensaje.key() == null) ? null : registro.get(mensaje.key());
        if(e == null){
            System.out.println("MENSAJE DE UNA ESTACION DESCONOCIDA IGNORADO (" + mensaje.key() + ")");
            return;
        }
        //SIN NINGUNA CLAVE (REVOCADA Y YA CONFIRMADA) NO SE PUEDE DESCIFRAR, PERO NO ES UN ERROR DE CIFRADO: SE IGNORA
        if(CanalWS.clave(e) == null && e.claveAnterior == null){
            System.out.println("MENSAJE DE " + e.idEstacion + " IGNORADO: LA ESTACION NO TIENE CLAVE AES (REVOCADA O SIN AUTENTICAR)");
            return;
        }
        try{
            cadena = CanalWS.descifrar(e, mensaje.value());
        }catch(GeneralSecurityException ex){
            errorCifrado(e, true, ex.getMessage());
            return;
        }
        errorCifrado(e, false, null);
        split = cadena.split("#");

        //EL ID DE DENTRO TIENE QUE SER EL DE LA ESTACION CUYA CLAVE LO HA DESCIFRADO
        String id_dentro = split[0].equals("PETICION") ? (split.length > 3 ? split[3] : "") : (split.length > 1 ? split[1] : "");
        if(!id_dentro.equals(e.idEstacion)){
            System.out.println("MENSAJE DE " + e.idEstacion + " CON OTRO ID DENTRO IGNORADO: " + split[0]);
            return;
        }

        //UN MENSAJE MAL FORMADO NO PUEDE MATAR EL HILO
        try{
            switch(split[0]){
                case "LATIDO":
                    //LATIDO#ID_ESTACION CADA 2 SEGUNDOS: SOLO SIRVE PARA COMPROBAR QUE NOS SEGUIMOS ENTENDIENDO (YA HECHO ARRIBA)
                break;

                case "REVOCADA":
                    //REVOCADA#ID_ESTACION: EL ENGINE HA BORRADO SU CLAVE. YA NO HACE FALTA LA ANTERIOR
                    e.claveAnterior = null;
                    System.out.println("EL ENGINE DE " + e.idEstacion + " HA CONFIRMADO LA REVOCACION DE SUS CLAVES");
                    Auditoria.registrar(e.idEstacion, e.getIp(), "REVOCACION_CONFIRMADA", Auditoria.INFO, null);
                break;

                case "PETICION":
                    //RIEGO MANUAL DESDE EL MENU DEL ENGINE: PETICION#ID_PETICION#WS#ID_ESTACION#DURACION
                    //(telemetria-ws TIENE LA HORA DE KAFKA, COMO peticiones-riego: VER docker-compose.yml)
                    peticion(split, mensaje.timestamp());
                break;

                case "INICIADO":
                    iniciado(split);
                break;

                case "RECHAZADO":
                    rechazado(split);
                break;

                case "DATOS":
                    datos(split);
                break;

                case "FIN":
                    fin(split);
                break;

                default:
                    System.out.println("MENSAJE DE KAFKA DESCONOCIDO: " + cadena);
            }
        }catch(Exception ex){
            System.err.println("ERROR AL PROCESAR EL MENSAJE DE KAFKA: " + cadena);
            System.err.println("Error: " + ex.toString());
        }
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //ERROR DE CIFRADO: UN MENSAJE DE LA ESTACION NO SE HA PODIDO DESCIFRAR (CLAVE CAMBIADA EN UN EXTREMO, MENSAJE MANIPULADO...)
    //SOLO SE AVISA, SE GUARDA EN LA BD (error_cifrado, QUE ENSEÑA EL FRONT) Y SE AUDITA CUANDO CAMBIA, NO CON CADA MENSAJE
    //SE RECUPERA SOLO: EN CUANTO LLEGA UN MENSAJE QUE SI SE ENTIENDE (EL LATIDO DEL ENGINE, CADA 2 SEGUNDOS)
    public void errorCifrado(Estacion e, boolean error, String detalle){
        if(!e.cambiarErrorCifrado(error)){
            return;
        }
        if(error){
            System.out.println("IMPOSIBLE CONECTAR CON " + e.idEstacion + ". MENSAJES NO COMPRENSIBLES (" + detalle + ")");
            Auditoria.registrar(e.idEstacion, e.getIp(), "ERROR_CIFRADO", Auditoria.ERROR, "MENSAJES NO COMPRENSIBLES: " + detalle);
        }else{
            System.out.println("COMUNICACION CON " + e.idEstacion + " RESTABLECIDA: SUS MENSAJES VUELVEN A SER COMPRENSIBLES");
            Auditoria.registrar(e.idEstacion, e.getIp(), "CIFRADO_RESTABLECIDO", Auditoria.INFO, null);
        }
        guardarEstado(e);
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //PETICION#ID_PETICION#ID_OPERARIO#ID_ESTACION#DURACION
    public void peticion(String[] split, long hora){
        if(split.length != 5){
            System.out.println("PETICION MAL FORMADA: " + String.join("#", split));
            return;
        }
        String id_peticion = split[1];
        String id_operario = split[2];
        String id_estacion = split[3];

        //ENVIADA ANTES DE QUE ARRANCARA CENTRAL: LLEGO CON CENTRAL CAIDA Y EL OPERARIO YA DEJO DE ESPERAR
        if(hora < horaArranque){
            System.out.println("PETICION ANTERIOR AL ARRANQUE DE CENTRAL IGNORADA: " + String.join("#", split));
            return;
        }

        //IP DEL OPERARIO: LA DE SU CONEXION A KAFKA (LAS PETICIONES DE CENTRAL Y DEL RIEGO MANUAL DEL ENGINE NO TIENEN)
        String ip = null;
        if(esOperario(id_operario)){
            ip = ip_operarios.ip(id_operario);
            if(ip != null){
                ip_conocida.put(id_operario, ip);
            }
        }

        System.out.println();
        System.out.println("NUEVA PETICION " + corto(id_peticion) + ": " + id_operario + " PIDE " + split[4] + " SEGUNDOS EN " + id_estacion
                           + (ip != null ? " (DESDE " + ip + ")" : ""));
        Auditoria.registrar(id_operario, ip, "PETICION", Auditoria.INFO,
                            id_estacion + ", " + split[4] + " SEGUNDOS (PETICION " + corto(id_peticion) + ")");

        int duracion;
        try{
            duracion = Integer.parseInt(split[4]);
        }catch(NumberFormatException e){
            duracion = 0;
        }
        //ALTA DEL OPERARIO CON SU PRIMERA PETICION, Y SU IP SI SE CONOCE (CENTRAL Y WS NO SON OPERARIOS)
        //VA ANTES DE CUALQUIER RESPUESTA: avisar() GUARDA EN SU FILA EL ULTIMO MENSAJE QUE SE LE ENVIA
        //UN FALLO DE LA BBDD AQUI NO IMPIDE EL RIEGO
        if(esOperario(id_operario)){
            try{
                if(dbmg.registrarOperario(id_operario, ip)){
                    System.out.println("NUEVO OPERARIO DADO DE ALTA: " + id_operario);
                }
            }catch(SQLException e){
                System.err.println("NO SE HA PODIDO DAR DE ALTA AL OPERARIO " + id_operario + " EN LA BBDD!!");
                System.err.println("Error: " + e.toString());
            }
        }

        if(duracion <= 0){
            avisar(productor, dbmg, "DENEGADO", id_peticion, id_operario, "DURACION_INCORRECTA");
            return;
        }

        avisar(productor, dbmg, "PASO", id_peticion, id_operario, "COMPROBANDO LA ESTACION " + id_estacion);

        Estacion e = registro.get(id_estacion);
        if(e == null){
            avisar(productor, dbmg, "DENEGADO", id_peticion, id_operario, "ESTACION_NO_REGISTRADA");
            return;
        }

        //reservar() COMPRUEBA Y RESERVA A LA VEZ: DEVUELVE NULL SI LA HA RESERVADO O EL MOTIVO SI NO
        Riego riego = new Riego(id_peticion, id_operario, duracion);
        String motivo = e.reservar(riego);
        if(motivo != null){
            avisar(productor, dbmg, "DENEGADO", id_peticion, id_operario, motivo);
            return;
        }
        guardarRiego(e, riego);

        avisar(productor, dbmg, "PASO", id_peticion, id_operario, "ESTACION " + id_estacion + " DISPONIBLE: SOLICITANDO AUTORIZACION A LA ESTACION");

        //INICIAR#ID_ESTACION#ID_PETICION#ID_OPERARIO#DURACION (CLAVE: LA ESTACION, PARA QUE SUS ORDENES LLEGUEN EN ORDEN)
        if(!CanalWS.enviar(e, "INICIAR#" + id_estacion + "#" + id_peticion + "#" + id_operario + "#" + duracion)){
            e.terminarRiego(id_peticion);
            borrarRiego(e.idEstacion, id_peticion);
            avisar(productor, dbmg, "DENEGADO", id_peticion, id_operario, "ERROR_KAFKA");
            return;
        }
        System.out.println("ORDEN INICIAR ENVIADA A " + id_estacion);

        //EL AUTORIZADO SE ENVIA CUANDO LLEGUE EL INICIADO. SI EN 5 SEGUNDOS NO LLEGA, Hilo_Latido DENIEGA LA PETICION
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //INICIADO#ID_ESTACION#ID_PETICION
    public void iniciado(String[] split){
        Estacion e = registro.get(split[1]);
        if(e == null){
            System.out.println("INICIADO DE UNA ESTACION QUE NO EXISTE: " + split[1]);
            return;
        }

        Riego riego = e.confirmarRiego(split[2]);
        if(riego == null){
            //POR EJEMPLO, YA SE HABIA DENEGADO POR TARDAR MAS DE 5 SEGUNDOS
            //SI EL ENGINE RIEGA DE TODAS FORMAS, SUS DATOS RECONSTRUYEN EL RIEGO Y SU FIN ENVIA EL RESUMEN
            System.out.println("INICIADO DE " + split[1] + " PARA UNA PETICION QUE NO ESTABA RESERVADA: " + corto(split[2]));
            return;
        }

        guardarEstado(e);
        guardarRiego(e, riego);
        estacionOperario(riego.idOperario, e.idEstacion);
        System.out.println("RIEGO INICIADO EN " + split[1] + " (" + riego.idOperario + ", " + riego.duracion + " SEGUNDOS)");
        Auditoria.registrar(e.idEstacion, e.getIp(), "RIEGO_INICIO", Auditoria.INFO,
                            riego.idOperario + ", " + riego.duracion + " SEGUNDOS (PETICION " + corto(riego.idPeticion) + ")");
        avisar(productor, dbmg, "AUTORIZADO", riego.idPeticion, riego.idOperario, null);
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //RECHAZADO#ID_ESTACION#ID_PETICION#MOTIVO
    public void rechazado(String[] split){
        Estacion e = registro.get(split[1]);
        if(e == null){
            System.out.println("RECHAZADO DE UNA ESTACION QUE NO EXISTE: " + split[1]);
            return;
        }

        Riego riego = e.terminarRiego(split[2]);
        if(riego == null){
            System.out.println("RECHAZADO DE " + split[1] + " PARA UNA PETICION QUE NO ESTABA RESERVADA: " + corto(split[2]));
            return;
        }

        borrarRiego(e.idEstacion, riego.idPeticion);
        System.out.println("LA ESTACION " + split[1] + " HA RECHAZADO EL RIEGO POR: " + split[3]);
        avisar(productor, dbmg, "DENEGADO", riego.idPeticion, riego.idOperario, split[3]);
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //DATOS#ID_ESTACION#ID_PETICION#ID_OPERARIO#CAUDAL#VOLUMEN (CADA SEGUNDO MIENTRAS RIEGA)
    public void datos(String[] split){
        //SE REENVIAN TAL CUAL AL OPERARIO POR respuestas-fo: EL FO YA NO LEE telemetria-ws
        //ASI, SI EL FO SE CAE Y SE RELANZA, SU GRUPO DE KAFKA LE ENTREGA TAMBIEN EL RIEGO EN CURSO, NO SOLO EL RESUMEN
        //(LOS RIEGOS DE CENTRAL O DE LA PROPIA ESTACION NO TIENEN NINGUN FO QUE LOS ESPERE)
        if(split.length == 6 && !split[3].equals("CENTRAL") && !split[3].equals("WS")){
            productor.enviar("respuestas-fo", null, String.join("#", split));
        }

        Estacion e = registro.get(split[1]);
        if(e == null){
            return;
        }

        double caudal = Double.parseDouble(split[4]);
        double volumen = Double.parseDouble(split[5]);

        //SI CENTRAL NO CONOCIA EL RIEGO (SE HA REINICIADO EN MITAD), actualizarTelemetria LO RECONSTRUYE
        if(e.actualizarTelemetria(split[2], split[3], caudal, volumen)){
            guardarEstado(e);
        }

        //EL RIEGO EN CURSO SE GUARDA EN LA BD CON CADA DATOS (CADA SEGUNDO): ASI API_Central ENSEÑA EL CAUDAL Y EL VOLUMEN
        //SOLO SI ES EL RIEGO DE LA ESTACION (LOS DATOS DE OTRO RIEGO LOS HA IGNORADO actualizarTelemetria)
        Riego riego = e.getRiego();
        if(riego != null && riego.idPeticion.equals(split[2])){
            guardarRiego(e, riego);
        }

        //EL CAUDAL Y EL VOLUMEN NO SE ESCRIBEN EN LA TERMINAL (CON VARIAS ESTACIONES REGANDO LA LLENARIAN CADA SEGUNDO):
        //LOS ENSEÑA EL FRONT (API_Central LOS LEE DE riegos_en_curso)
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //FIN#ID_ESTACION#ID_PETICION#ID_OPERARIO#VOLUMEN#DURACION#MOTIVO
    //EL RESUMEN SALE DE LOS DATOS DEL PROPIO FIN: FUNCIONA AUNQUE CENTRAL SE HAYA REINICIADO EN MITAD DEL RIEGO
    public void fin(String[] split){
        if(split.length != 7){
            System.out.println("FIN MAL FORMADO: " + String.join("#", split));
            return;
        }

        //SE QUITA EL RIEGO Y LOS LITROS SE SUMAN AL TOTAL DE LA ESTACION. SE GUARDA TODO JUNTO (ESTADO Y LITROS)
        Estacion e = registro.get(split[1]);
        if(e != null){
            e.terminarRiego(split[2]);
            e.sumarLitros(Double.parseDouble(split[4]));
            guardarEstado(e);
            borrarRiego(e.idEstacion, split[2]);
            Auditoria.registrar(e.idEstacion, e.getIp(), "RIEGO_FIN", Auditoria.INFO,
                                split[3] + ": " + split[4] + " LITROS EN " + split[5] + " SEGUNDOS, " + split[6] + " (PETICION " + corto(split[2]) + ")");
        }
        estacionOperario(split[3], null);

        System.out.println("RIEGO TERMINADO EN " + split[1] + " (" + split[3] + "): " + split[4] + " LITROS EN " + split[5] + " SEGUNDOS (" + split[6] + ")");
        avisar(productor, dbmg, "RESUMEN", split[2], split[3], split[4] + "#" + split[5] + "#" + split[6]);
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //GUARDAR EN LA BBDD. UN FALLO AL GUARDAR NO PARA NADA: SE AVISA POR PANTALLA Y SE SIGUE

    //ESTADO, INDICADORES, IP Y LITROS DE UNA ESTACION
    public void guardarEstado(Estacion e){
        try{
            dbmg.guardarEstacion(e);
        }catch(SQLException ex){
            System.err.println("NO SE HA PODIDO GUARDAR EL ESTADO DE LA ESTACION " + e.idEstacion + " EN LA BBDD!!");
            System.err.println("Error: " + ex.toString());
        }
    }

    //RIEGO EN CURSO DE UNA ESTACION (RESERVA, INICIADO Y CADA DATOS)
    public void guardarRiego(Estacion e, Riego riego){
        try{
            dbmg.guardarRiego(e.idEstacion, riego);
        }catch(SQLException ex){
            System.err.println("NO SE HA PODIDO GUARDAR EL RIEGO DE LA ESTACION " + e.idEstacion + " EN LA BBDD!!");
            System.err.println("Error: " + ex.toString());
        }
    }

    public void borrarRiego(String id_estacion, String id_peticion){
        try{
            dbmg.borrarRiego(id_estacion, id_peticion);
        }catch(SQLException ex){
            System.err.println("NO SE HA PODIDO BORRAR EL RIEGO DE LA ESTACION " + id_estacion + " DE LA BBDD!!");
            System.err.println("Error: " + ex.toString());
        }
    }

    //ESTACION QUE LE ESTA REGANDO AL OPERARIO (NULL: NINGUNA). CENTRAL Y WS NO SON OPERARIOS
    public void estacionOperario(String id_operario, String id_estacion){
        if(!esOperario(id_operario)){
            return;
        }
        try{
            dbmg.estacionOperario(id_operario, id_estacion);
        }catch(SQLException ex){
            System.err.println("NO SE HA PODIDO GUARDAR LA ESTACION DEL OPERARIO " + id_operario + " EN LA BBDD!!");
            System.err.println("Error: " + ex.toString());
        }
    }

    //CENTRAL (SU MENU) Y WS (RIEGO MANUAL DEL ENGINE) PIDEN RIEGOS, PERO NO SON OPERARIOS: NO SE GUARDAN EN operarios
    public static boolean esOperario(String id_operario){
        return !id_operario.equals("CENTRAL") && !id_operario.equals("WS");
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //ENVIA UNA RESPUESTA AL OPERARIO POR respuestas-fo Y LA MUESTRA EN CENTRAL (LA GUIA PIDE VER LOS PASOS EN LOS DOS SITIOS)
    //ADEMAS LA GUARDA COMO ULTIMO MENSAJE DEL OPERARIO EN LA BD, Y SI ES UN DENEGADO, LO AUDITA
    //  tipo:  PASO, AUTORIZADO, DENEGADO O RESUMEN
    //  resto: EL TEXTO DEL PASO, EL MOTIVO DEL DENEGADO O "VOLUMEN#DURACION#MOTIVO" DEL RESUMEN (NULL EN EL AUTORIZADO)
    //ES static PARA QUE LO USEN TAMBIEN Hilo_Central, Hilo_Latido Y Ordenes
    public static void avisar(ProductorKafka productor, DatabaseManager dbmg, String tipo, String id_peticion, String id_operario, String resto){
        String cadena = tipo + "#" + id_peticion + "#" + id_operario;
        if(resto != null){
            cadena = cadena + "#" + resto;
        }

        if(resto == null){
            System.out.println("  -> " + id_operario + " [" + corto(id_peticion) + "] " + tipo);
        }else{
            System.out.println("  -> " + id_operario + " [" + corto(id_peticion) + "] " + tipo + ": " + resto);
        }

        productor.enviar("respuestas-fo", null, cadena);

        //LOS DENEGADOS SE AUDITAN AQUI: SALEN DE VARIOS SITIOS (PETICION, RECHAZADO DEL ENGINE, RESERVA SIN INICIADO...)
        //CON LA IP DEL OPERARIO, LA ULTIMA QUE SE LE CONOCIO EN UNA PETICION (NULL PARA CENTRAL Y WS)
        if(tipo.equals("DENEGADO")){
            Auditoria.registrar(id_operario, ip_conocida.get(id_operario), "PETICION_DENEGADA", Auditoria.AVISO,
                                resto + " (PETICION " + corto(id_peticion) + ")");
        }

        //EL MISMO TEXTO QUE ENSEÑA EL FO, PARA LA COLUMNA ultimo_mensaje
        if(esOperario(id_operario)){
            String mensaje;
            switch(tipo){
                case "AUTORIZADO":
                    mensaje = "RIEGO AUTORIZADO";
                break;
                case "DENEGADO":
                    mensaje = "RIEGO DENEGADO POR: " + resto;
                break;
                case "RESUMEN":
                    String[] r = resto.split("#");
                    mensaje = "RIEGO TERMINADO: " + r[0] + " LITROS EN " + r[1] + " SEGUNDOS (" + r[2] + ")";
                break;
                default:
                    mensaje = resto;
            }
            try{
                dbmg.mensajeOperario(id_operario, mensaje);
            }catch(SQLException e){
                System.err.println("NO SE HA PODIDO GUARDAR EL ULTIMO MENSAJE DEL OPERARIO " + id_operario + " EN LA BBDD!!");
                System.err.println("Error: " + e.toString());
            }
        }
    }

    //LOS 8 PRIMEROS CARACTERES DEL ID DE LA PETICION, PARA QUE LOS MENSAJES DE CENTRAL SE LEAN MEJOR
    public static String corto(String id_peticion){
        if(id_peticion.length() > 8){
            return id_peticion.substring(0, 8);
        }
        return id_peticion;
    }
}