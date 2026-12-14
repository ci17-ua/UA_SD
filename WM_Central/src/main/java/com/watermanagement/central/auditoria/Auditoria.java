package com.watermanagement.central.auditoria;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;

import com.watermanagement.central.db.EsquemaBD;

//AUDITORIA DE CENTRAL: CADA EVENTO IMPORTANTE SE GUARDA EN DOS SITIOS
//  - LA TABLA auditoria DE LA BD COMPARTIDA (LA LEE API_Central PARA EL FRONT)
//  - EL FICHERO auditoria.jsonl: UNA LINEA JSON POR EVENTO (SI LA BD FALLA, EL EVENTO QUEDA AL MENOS AQUI)
//CADA EVENTO LLEVA FECHA, MODULO, ORIGEN (QUIEN LO PRODUCE), IP (DESDE DONDE), ACCION, NIVEL Y DETALLE
//LOS CODIGOS DE ACCION ESTAN EN docs/DB.md
//ES static COMO Consola: LA USAN TODOS LOS HILOS DE CENTRAL SIN TENER QUE PASARLA DE UNO A OTRO
//UN FALLO AL AUDITAR NUNCA PARA A CENTRAL: SE AVISA POR PANTALLA Y SE SIGUE
public class Auditoria{

    public static final String MODULO = "WM_Central";

    public static final String INFO = "INFO";
    public static final String AVISO = "AVISO";
    public static final String ERROR = "ERROR";

    private static String ruta_bd = null;
    private static String ruta_fichero = null;

    //SE LLAMA AL PRINCIPIO DEL main, DESPUES DE CREAR LAS TABLAS
    public static void iniciar(String bd, String fichero){
        ruta_bd = bd;
        ruta_fichero = fichero;
    }

    //REGISTRA UN EVENTO
    //  origen:  UNA ESTACION (WS-03), UN OPERARIO (OP02) O CENTRAL (SU MENU O SU PANEL WEB)
    //  ip:      DESDE DONDE (LA DE LA ESTACION O LA DEL OPERARIO). NULL SI ES UNA ACCION DE CENTRAL
    //  accion:  CODIGO DEL EVENTO (PETICION, RIEGO_INICIO, FUGA...)
    //  nivel:   INFO, AVISO O ERROR
    //  detalle: PARAMETROS O DESCRIPCION (PUEDE SER NULL)
    //synchronized: DOS HILOS NO PUEDEN MEZCLAR SUS LINEAS EN EL FICHERO
    public static synchronized void registrar(String origen, String ip, String accion, String nivel, String detalle){
        String fecha = EsquemaBD.ahora();

        //TABLA auditoria
        if(ruta_bd != null){
            String consulta = "INSERT INTO auditoria (fecha, modulo, origen, ip, accion, nivel, detalle) VALUES (?, ?, ?, ?, ?, ?, ?)";
            try(Connection conn = EsquemaBD.conectar(ruta_bd);
                PreparedStatement ps = conn.prepareStatement(consulta)){
                ps.setString(1, fecha);
                ps.setString(2, MODULO);
                ps.setString(3, origen);
                ps.setString(4, ip);
                ps.setString(5, accion);
                ps.setString(6, nivel);
                ps.setString(7, detalle);
                ps.executeUpdate();
            }catch(SQLException e){
                System.err.println("NO SE HA PODIDO GUARDAR EL EVENTO " + accion + " EN LA AUDITORIA DE LA BBDD!!");
                System.err.println("Error: " + e.toString());
            }
        }

        //FICHERO auditoria.jsonl (true: SE AÑADE AL FINAL, NO SE BORRA LO ANTERIOR)
        if(ruta_fichero != null){
            String json = "{\"fecha\":" + texto(fecha)
                        + ",\"modulo\":" + texto(MODULO)
                        + ",\"origen\":" + texto(origen)
                        + ",\"ip\":" + texto(ip)
                        + ",\"accion\":" + texto(accion)
                        + ",\"nivel\":" + texto(nivel)
                        + ",\"detalle\":" + texto(detalle) + "}";
            try(Writer w = new OutputStreamWriter(new FileOutputStream(ruta_fichero, true), StandardCharsets.UTF_8)){
                w.write(json + "\n");
            }catch(IOException e){
                System.err.println("NO SE HA PODIDO ESCRIBIR EL EVENTO " + accion + " EN " + ruta_fichero + "!!");
                System.err.println("Error: " + e.toString());
            }
        }
    }

    //TEXTO JSON ENTRE COMILLAS, CON LAS COMILLAS, LAS BARRAS Y LOS CARACTERES DE CONTROL ESCAPADOS (null SIN COMILLAS)
    public static String texto(String s){
        if(s == null){
            return "null";
        }
        StringBuilder sb = new StringBuilder("\"");
        for(char c : s.toCharArray()){
            switch(c){
                case '"':  sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n");  break;
                case '\r': sb.append("\\r");  break;
                case '\t': sb.append("\\t");  break;
                default:
                    if(c < 0x20){
                        sb.append(String.format("\\u%04x", (int) c));
                    }else{
                        sb.append(c);
                    }
            }
        }
        return sb.append("\"").toString();
    }
}
