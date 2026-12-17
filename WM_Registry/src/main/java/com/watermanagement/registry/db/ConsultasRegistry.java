package com.watermanagement.registry.db;

import java.sql.*;

//LO QUE EL REGISTRY LEE Y ESCRIBE EN LA BASE DE DATOS COMPARTIDA (TABLAS EXPLICADAS EN docs/DB.md)
//EL REGISTRY ES EL UNICO QUE DA DE ALTA Y DE BAJA LAS ESTACIONES Y EL UNICO QUE ESCRIBE LA TABLA credenciales
//DE LAS CREDENCIALES SOLO SE GUARDA EL SHA-256 (NUNCA EL SECRETO NI EL TOKEN): LOS HASHES LOS CALCULA QUIEN LLAMA
//CADA METODO ABRE SU PROPIA CONEXION Y LA CIERRA AL TERMINAR: LA USAN A LA VEZ LOS HILOS QUE ATIENDEN PETICIONES
public class ConsultasRegistry{

    private final String ruta;
    private volatile boolean tabla_certificados = false;

    public ConsultasRegistry(String ruta){
        this.ruta = ruta;
    }

    //busy_timeout INCLUIDO: CENTRAL Y API_Central ESCRIBEN EN LA MISMA BD
    //LA PRIMERA VEZ CREA LA TABLA DEL EXTRA DE CERTIFICADOS (SOLO LA USA EL REGISTRY: NO CAMBIA EL ESQUEMA DE LOS DEMAS)
    private Connection conectar() throws SQLException{
        Connection conn = EsquemaBD.conectar(ruta);
        if(!tabla_certificados){
            try(Statement st = conn.createStatement()){
                st.execute("""
                    CREATE TABLE IF NOT EXISTS certificados_ws(
                        id_estacion  TEXT PRIMARY KEY,
                        huella       TEXT NOT NULL,
                        sujeto       TEXT NOT NULL,
                        fijado       TEXT NOT NULL
                    ) STRICT""");
                tabla_certificados = true;
            }catch(SQLException e){
                conn.close();
                throw e;
            }
        }
        return conn;
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //ALTA: LA ESTACION (DESCONECTADA HASTA QUE SE AUTENTIQUE SU MONITOR) Y SUS CREDENCIALES, EN UNA MISMA TRANSACCION:
    //O SE GUARDAN LAS DOS COSAS O NINGUNA
    //TRUE: DADA DE ALTA
    //FALSE: YA ESTABA REGISTRADA (LA CLAVE PRIMARIA id YA EXISTE)
    //huella Y sujeto: EL CERTIFICADO DE LA ESTACION (EXTRA), O NULL SI SE DA DE ALTA SIN CERTIFICADO
    public boolean alta(String id, String ubicacion, String secreto_hash, String token_hash, String emitido, String caduca,
                        String huella, String sujeto) throws SQLException{
        try(Connection conn = conectar()){
            conn.setAutoCommit(false);
            try(PreparedStatement ps = conn.prepareStatement("INSERT INTO estaciones (id, ubicacion) VALUES (?, ?)");
                PreparedStatement ps2 = conn.prepareStatement("INSERT OR REPLACE INTO credenciales (id_estacion, secreto_hash, token_hash, token_emitido, token_caduca) VALUES (?, ?, ?, ?, ?)");
                PreparedStatement ps3 = conn.prepareStatement("INSERT OR REPLACE INTO certificados_ws (id_estacion, huella, sujeto, fijado) VALUES (?, ?, ?, ?)");
                PreparedStatement ps4 = conn.prepareStatement("DELETE FROM certificados_ws WHERE id_estacion = ?")){
                ps.setString(1, id);
                ps.setString(2, ubicacion);
                ps.executeUpdate();

                ps2.setString(1, id);
                ps2.setString(2, secreto_hash);
                ps2.setString(3, token_hash);
                ps2.setString(4, emitido);
                ps2.setString(5, caduca);
                ps2.executeUpdate();

                if(huella != null){
                    ps3.setString(1, id);
                    ps3.setString(2, huella);
                    ps3.setString(3, sujeto);
                    ps3.setString(4, emitido);
                    ps3.executeUpdate();
                }else{
                    ps4.setString(1, id);
                    ps4.executeUpdate();
                }

                conn.commit();
                return true;
            }catch(SQLException e){
                conn.rollback();
                //CODIGO 19 DE SQLITE: SE HA VIOLADO UNA RESTRICCION. AQUI SOLO PUEDE SER LA CLAVE PRIMARIA: YA REGISTRADA
                if(e.getErrorCode() == 19){
                    return false;
                }
                throw e;
            }
        }
    }

    //SHA-256 DEL SECRETO DE UNA ESTACION, PARA COMPROBAR LA CABECERA Authorization
    //NULL SI LA ESTACION NO ESTA REGISTRADA O NO TIENE CREDENCIALES
    //(UNA ESTACION DADA DE ALTA POR EL SOCKET DE LA RELEASE 1 NO TIENE CREDENCIALES: SOLO SE PUEDE DAR DE ALTA OTRA VEZ)
    public String secretoHash(String id) throws SQLException{
        String consulta = "SELECT c.secreto_hash FROM credenciales c JOIN estaciones e ON e.id = c.id_estacion WHERE c.id_estacion = ?";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, id);
            try(ResultSet rs = ps.executeQuery()){
                if(rs.next()){
                    return rs.getString(1);
                }
                return null;
            }
        }
    }

    //HUELLA DEL CERTIFICADO FIJADO EN EL ALTA, O NULL SI LA ESTACION SE DIO DE ALTA SIN CERTIFICADO
    public String huellaCertificado(String id) throws SQLException{
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("SELECT huella FROM certificados_ws WHERE id_estacion = ?")){
            ps.setString(1, id);
            try(ResultSet rs = ps.executeQuery()){
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    //TOKEN NUEVO: SUSTITUYE AL ANTERIOR (EL ANTERIOR DEJA DE VALER EN EL ACTO)
    public void nuevoToken(String id, String token_hash, String emitido, String caduca) throws SQLException{
        String consulta = "UPDATE credenciales SET token_hash = ?, token_emitido = ?, token_caduca = ? WHERE id_estacion = ?";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, token_hash);
            ps.setString(2, emitido);
            ps.setString(3, caduca);
            ps.setString(4, id);
            ps.executeUpdate();
        }
    }

    //CONSULTA: {UBICACION, FECHA_ALTA, TOKEN_CADUCA}, O NULL SI NO ESTA REGISTRADA
    public String[] consulta(String id) throws SQLException{
        String consulta = "SELECT e.ubicacion, e.fecha_alta, c.token_caduca FROM estaciones e LEFT JOIN credenciales c ON c.id_estacion = e.id WHERE e.id = ?";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, id);
            try(ResultSet rs = ps.executeQuery()){
                if(rs.next()){
                    return new String[]{rs.getString(1), rs.getString(2), rs.getString(3)};
                }
                return null;
            }
        }
    }

    //BAJA: BORRA TODO LO DE LA ESTACION EN UNA MISMA TRANSACCION (NO HAY CLAVES FORANEAS: SE BORRA TABLA A TABLA)
    //LA AUDITORIA NO SE BORRA NUNCA
    //TRUE: BORRADA
    //FALSE: NO ESTABA REGISTRADA
    public boolean baja(String id) throws SQLException{
        String[] tablas = {"DELETE FROM claves WHERE id_estacion = ?",
                           "DELETE FROM certificados_ws WHERE id_estacion = ?",
                           "DELETE FROM credenciales WHERE id_estacion = ?",
                           "DELETE FROM riegos_en_curso WHERE id_estacion = ?",
                           "DELETE FROM clima WHERE id_estacion = ?"};
        try(Connection conn = conectar()){
            conn.setAutoCommit(false);
            try{
                for(String sql : tablas){
                    try(PreparedStatement ps = conn.prepareStatement(sql)){
                        ps.setString(1, id);
                        ps.executeUpdate();
                    }
                }
                int borradas;
                try(PreparedStatement ps = conn.prepareStatement("DELETE FROM estaciones WHERE id = ?")){
                    ps.setString(1, id);
                    borradas = ps.executeUpdate();
                }
                conn.commit();
                return borradas > 0;
            }catch(SQLException e){
                conn.rollback();
                throw e;
            }
        }
    }
}
