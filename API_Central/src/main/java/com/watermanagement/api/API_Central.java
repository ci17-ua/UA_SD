package com.watermanagement.api;

import java.sql.SQLException;

import com.watermanagement.api.db.EsquemaBD;

//API_Central: API REST DE SOLO CONSULTA DEL ESTADO DE WM_Central Y PUNTO DE ENTRADA DE LAS ALERTAS DE WM_W
//NO HABLA CON WM_Central: LEE Y ESCRIBE LA BD COMPARTIDA (docs/DB.md), QUE ES EL UNICO PUNTO DE CONTACTO
//SI API_Central SE CAE, CENTRAL Y LOS RIEGOS SIGUEN FUNCIONANDO: SOLO SE PIERDEN EL FRONT Y LAS ALERTAS DE CLIMA
//
//USO: java -jar API_Central.jar [puerto]
//  puerto              SI NO SE INDICA, LA VARIABLE PORT; SI TAMPOCO ESTA, 8081
//VARIABLES DE ENTORNO:
//  WM_DB_PATH          RUTA DE LA BD COMPARTIDA (POR DEFECTO watermanagement.db)
//  WM_AUDITORIA_PATH   FICHERO JSONL DE AUDITORIA DE ESTE MODULO (POR DEFECTO auditoria_API_Central.jsonl)
//  API_CENTRAL_CLAVE   SI SE DEFINE, PUT/POST/DELETE EXIGEN LA CABECERA X-Clave-WMW CON ESE VALOR (LA USA WM_W)
public class API_Central{

    public static void main(String[] args){
        int puerto = leerPuerto(args);
        String ruta_bd = entorno("WM_DB_PATH", "watermanagement.db");
        String ruta_auditoria = entorno("WM_AUDITORIA_PATH", "auditoria_API_Central.jsonl");
        String clave = System.getenv("API_CENTRAL_CLAVE");
        if(clave != null && clave.isBlank()){
            clave = null;
        }

        System.out.println("=====================================================");
        System.out.println("                    API_Central");
        System.out.println("=====================================================");
        System.out.println("PUERTO:        " + puerto);
        System.out.println("BD:            " + ruta_bd);
        System.out.println("AUDITORIA:     " + ruta_auditoria);
        System.out.println("ESCRITURAS:    " + (clave == null ? "SIN CLAVE (API_CENTRAL_CLAVE NO DEFINIDA)" : "PROTEGIDAS CON X-Clave-WMW"));

        //CREA LAS TABLAS QUE FALTEN. SI LA BD NO SE PUEDE ABRIR, LA API ARRANCA IGUAL Y RESPONDE 503 HASTA QUE SE PUEDA
        try{
            EsquemaBD.crear(ruta_bd);
            System.out.println("BASE DE DATOS LISTA");
        }catch(SQLException e){
            System.err.println("NO SE HA PODIDO PREPARAR LA BASE DE DATOS!! SE REINTENTA CON CADA PETICION");
            System.err.println("Error: " + e.getMessage());
        }

        ConsultasBD bd = new ConsultasBD(ruta_bd);
        Auditoria auditoria = new Auditoria(bd, ruta_auditoria);
        ServidorAPI servidor = new ServidorAPI(puerto, bd, auditoria, clave);
        if(!servidor.arrancar()){
            System.exit(1);
        }
    }

    //EL PUERTO SALE DEL PRIMER ARGUMENTO, O DE PORT (COMO EN RAILWAY), O 8081
    public static int leerPuerto(String[] args){
        String texto = args.length > 0 ? args[0] : entorno("PORT", "8081");
        try{
            return Integer.parseInt(texto.trim());
        }catch(NumberFormatException e){
            System.err.println("PUERTO NO VALIDO: " + texto + ". SE USA 8081");
            return 8081;
        }
    }

    public static String entorno(String nombre, String por_defecto){
        String valor = System.getenv(nombre);
        return (valor == null || valor.isBlank()) ? por_defecto : valor.trim();
    }
}
