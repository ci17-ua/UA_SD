package com.watermanagement.api;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.sql.SQLException;

import org.json.JSONObject;

import com.watermanagement.api.db.EsquemaBD;

//REGISTRO DE AUDITORIA DE API_Central (docs/DB.md, TABLA auditoria)
//CADA EVENTO VA A DOS SITIOS: LA TABLA auditoria DE LA BD COMPARTIDA (LA QUE ENSEÑA EL FRONT)
//Y EL FICHERO auditoria_API_Central.jsonl (UNA LINEA JSON POR EVENTO). SI LA BD FALLA, QUEDA AL MENOS EN EL FICHERO
//CAMPOS: FECHA Y HORA, QUIEN (origen) Y DESDE DONDE (ip), QUE ACCION, NIVEL Y DETALLE
public class Auditoria{

    public ConsultasBD bd;
    public String ruta_fichero;

    public Auditoria(ConsultasBD bd, String ruta_fichero){
        this.bd = bd;
        this.ruta_fichero = ruta_fichero;
    }

    //synchronized: VARIOS HILOS DEL SERVIDOR PUEDEN AUDITAR A LA VEZ Y LAS LINEAS DEL FICHERO NO SE PUEDEN MEZCLAR
    public synchronized void registrar(String origen, String ip, String accion, String nivel, String detalle){
        String fecha = EsquemaBD.ahora();

        JSONObject evento = new JSONObject();
        evento.put("fecha", fecha);
        evento.put("modulo", "API_Central");
        evento.put("origen", origen);
        evento.put("ip", ConsultasBD.nulo(ip));
        evento.put("accion", accion);
        evento.put("nivel", nivel);
        evento.put("detalle", ConsultasBD.nulo(detalle));

        try{
            bd.insertarAuditoria(fecha, origen, ip, accion, nivel, detalle);
        }catch(SQLException e){
            System.err.println("NO SE HA PODIDO GUARDAR EL EVENTO EN LA BD: " + e.getMessage());
        }

        try(PrintWriter salida = new PrintWriter(new FileWriter(ruta_fichero, true))){
            salida.println(evento.toString());
        }catch(IOException e){
            System.err.println("NO SE HA PODIDO ESCRIBIR EN " + ruta_fichero + ": " + e.getMessage());
        }

        System.out.println("[AUDITORIA] " + fecha + " " + nivel + " " + accion + " " + origen + (ip == null ? "" : " (" + ip + ")")
            + (detalle == null ? "" : ": " + detalle));
    }
}
