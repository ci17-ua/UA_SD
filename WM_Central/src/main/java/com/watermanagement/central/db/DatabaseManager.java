package com.watermanagement.central.db;

import java.sql.*;
import java.util.*;

import com.watermanagement.central.*;

//LO QUE CENTRAL LEE Y ESCRIBE EN LA BASE DE DATOS COMPARTIDA (TABLAS EXPLICADAS EN docs/DB.md)
//LAS TABLAS LAS CREA EsquemaBD, LA MISMA CLASE QUE USAN WM_Registry Y API_Central
//CENTRAL ESCRIBE: EL ESTADO DE LAS ESTACIONES, LOS RIEGOS EN CURSO, LOS OPERARIOS Y SUS CLAVES DE LA TABLA sistema
//Y LEE LAS ALERTAS DE CLIMA (TABLA clima), LAS ALTAS Y BAJAS (TABLA estaciones) Y LOS TOKENS (TABLA credenciales)
//(LA AUDITORIA LA ESCRIBE LA CLASE Auditoria)
//CADA METODO ABRE SU PROPIA CONEXION Y LA CIERRA AL TERMINAR (try-with-resources): ASI LA PUEDEN USAR VARIOS HILOS A LA VEZ
//LOS VALORES SIEMPRE VAN EN UN PreparedStatement, NUNCA PEGADOS AL TEXTO DE LA CONSULTA
public class DatabaseManager{

    private final String ruta;

    //ruta: EL FICHERO DE LA BASE DE DATOS (SI NO EXISTE, SQLITE LO CREA)
    public DatabaseManager(String ruta){
        this.ruta = ruta;
    }

    public String getRuta(){
        return ruta;
    }

    //busy_timeout INCLUIDO: OTRO MODULO PUEDE ESTAR ESCRIBIENDO EN LA MISMA BD
    private Connection conectar() throws SQLException{
        return EsquemaBD.conectar(ruta);
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //ARRANQUE

    //CREA LAS TABLAS QUE FALTEN Y COMPRUEBA QUE LA BD NO ES LA DE LA RELEASE 1
    //(CREATE TABLE IF NOT EXISTS NO AÑADE COLUMNAS A UNA TABLA QUE YA EXISTE: CON LA BD ANTIGUA, CADA UPDATE FALLARIA)
    public void crearTablas() throws SQLException{
        EsquemaBD.crear(ruta);

        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("SELECT bloqueada, alerta_clima, litros_totales FROM estaciones LIMIT 0")){
            ps.executeQuery().close();
        }catch(SQLException e){
            throw new SQLException("LA BASE DE DATOS " + ruta + " ES DE LA RELEASE 1: HAY QUE EMPEZAR CON UNA VACIA (" + e.getMessage() + ")");
        }
    }

    //AL ARRANCAR CENTRAL NINGUNA ESTACION ESTA CONECTADA TODAVIA Y NINGUN RIEGO ESTA CONFIRMADO:
    //  - TODAS LAS ESTACIONES PASAN A DESCONECTADA (Y SIN ERROR DE CIFRADO) HASTA QUE SE AUTENTIQUE SU MONITOR
    //  - SE BORRAN LOS RIEGOS EN CURSO: SI ALGUNO SIGUE, SUS DATOS LO RECONSTRUYEN (Estacion.actualizarTelemetria)
    public void prepararArranque() throws SQLException{
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("UPDATE estaciones SET estado = 'DESCONECTADA', error_cifrado = 0, actualizado = ?");
            PreparedStatement ps2 = conn.prepareStatement("DELETE FROM riegos_en_curso")){
            ps.setString(1, EsquemaBD.ahora());
            ps.executeUpdate();
            ps2.executeUpdate();
        }
    }

    //CARGA LAS ESTACIONES AL ARRANCAR CENTRAL, CON SUS INDICADORES Y SUS LITROS (TODAS DESCONECTADAS)
    public List<Estacion> cargarEstaciones() throws SQLException{
        List<Estacion> lista = new ArrayList<>();
        String consulta = "SELECT id, ubicacion, bloqueada, alerta_clima, claves_revocadas, ip, litros_totales FROM estaciones";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta);
            ResultSet rs = ps.executeQuery()){
            while(rs.next()){
                Estacion e = new Estacion(rs.getString("id"), rs.getString("ubicacion"));
                e.bloqueada = rs.getInt("bloqueada") == 1;
                e.alertaClima = rs.getInt("alerta_clima") == 1;
                e.clavesRevocadas = rs.getInt("claves_revocadas") == 1;
                e.ip = rs.getString("ip");
                e.litrosTotales = rs.getDouble("litros_totales");
                lista.add(e);
            }
        }
        return lista;
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //TABLA estaciones. LAS ALTAS Y LAS BAJAS LAS HACE WM_Registry: CENTRAL SOLO LAS LEE

    //UNA ESTACION DADA DE ALTA EN EL REGISTRY DESPUES DE ARRANCAR CENTRAL, CON SUS INDICADORES (NULL SI NO ESTA REGISTRADA)
    public Estacion cargarEstacion(String id) throws SQLException{
        String consulta = "SELECT id, ubicacion, bloqueada, alerta_clima, claves_revocadas, ip, litros_totales FROM estaciones WHERE id = ?";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, id);
            try(ResultSet rs = ps.executeQuery()){
                if(!rs.next()){
                    return null;
                }
                Estacion e = new Estacion(rs.getString("id"), rs.getString("ubicacion"));
                e.bloqueada = rs.getInt("bloqueada") == 1;
                e.alertaClima = rs.getInt("alerta_clima") == 1;
                e.clavesRevocadas = rs.getInt("claves_revocadas") == 1;
                e.ip = rs.getString("ip");
                e.litrosTotales = rs.getDouble("litros_totales");
                return e;
            }
        }
    }

    //LOS ID DE TODAS LAS ESTACIONES REGISTRADAS (PARA QUE Hilo_Registro DETECTE ALTAS Y BAJAS)
    public Set<String> idsEstaciones() throws SQLException{
        Set<String> ids = new HashSet<>();
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("SELECT id FROM estaciones");
            ResultSet rs = ps.executeQuery()){
            while(rs.next()){
                ids.add(rs.getString(1));
            }
        }
        return ids;
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //TABLA credenciales (LA ESCRIBE WM_Registry): {SHA-256 DEL TOKEN, CADUCIDAD DEL TOKEN}
    //NULL SI LA ESTACION NO ESTA REGISTRADA O NO TIENE CREDENCIALES
    public String[] credenciales(String id) throws SQLException{
        String consulta = "SELECT c.token_hash, c.token_caduca FROM credenciales c JOIN estaciones e ON e.id = c.id_estacion WHERE c.id_estacion = ?";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, id);
            try(ResultSet rs = ps.executeQuery()){
                if(!rs.next()){
                    return null;
                }
                return new String[]{rs.getString(1), rs.getString(2)};
            }
        }
    }

    //GUARDA TODO LO QUE CENTRAL SABE DE UNA ESTACION: ESTADO REAL, LOS CUATRO INDICADORES, LA IP Y LOS LITROS
    //SE HACE CON LA ESTACION BLOQUEADA (synchronized): ASI LOS DATOS SON DE UN MISMO MOMENTO
    //Y SI DOS HILOS LA GUARDAN A LA VEZ, LO ULTIMO QUE QUEDA EN LA BD ES EL ESTADO MAS RECIENTE
    public void guardarEstacion(Estacion e) throws SQLException{
        String consulta = "UPDATE estaciones SET estado = ?, bloqueada = ?, alerta_clima = ?, claves_revocadas = ?, error_cifrado = ?, "
                        + "ip = ?, litros_totales = ?, actualizado = ? WHERE id = ?";
        synchronized(e){
            try(Connection conn = conectar();
                PreparedStatement ps = conn.prepareStatement(consulta)){
                ps.setString(1, e.estado.name());
                ps.setInt(2, e.bloqueada ? 1 : 0);
                ps.setInt(3, e.alertaClima ? 1 : 0);
                ps.setInt(4, e.clavesRevocadas ? 1 : 0);
                ps.setInt(5, e.errorCifrado ? 1 : 0);
                ps.setString(6, e.ip);
                ps.setDouble(7, e.litrosTotales);
                ps.setString(8, EsquemaBD.ahora());
                ps.setString(9, e.idEstacion);
                ps.executeUpdate();
            }
        }
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //TABLA riegos_en_curso: UNA FILA POR ESTACION QUE TIENE UN RIEGO RESERVADO O EN MARCHA

    //CREA O ACTUALIZA LA FILA DEL RIEGO (RESERVA, INICIADO Y CADA DATOS)
    //ON CONFLICT: SI LA ESTACION YA TENIA FILA, SE SOBRESCRIBE CON ESTE RIEGO
    public void guardarRiego(String id_estacion, Riego riego) throws SQLException{
        String consulta = "INSERT INTO riegos_en_curso (id_estacion, id_peticion, id_operario, duracion, confirmado, caudal, volumen, inicio, actualizado) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                        + "ON CONFLICT(id_estacion) DO UPDATE SET id_peticion = excluded.id_peticion, id_operario = excluded.id_operario, "
                        + "duracion = excluded.duracion, confirmado = excluded.confirmado, caudal = excluded.caudal, volumen = excluded.volumen, "
                        + "inicio = excluded.inicio, actualizado = excluded.actualizado";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, id_estacion);
            ps.setString(2, riego.idPeticion);
            ps.setString(3, riego.idOperario);
            ps.setInt(4, riego.duracion);
            ps.setInt(5, riego.confirmado ? 1 : 0);
            ps.setDouble(6, riego.caudal);
            ps.setDouble(7, riego.volumen);
            ps.setString(8, riego.inicio);
            ps.setString(9, EsquemaBD.ahora());
            ps.executeUpdate();
        }
    }

    //BORRA EL RIEGO DE UNA ESTACION (FIN, RECHAZADO O RESERVA DENEGADA)
    //SOLO SI ES ESA PETICION: UN FIN ANTIGUO NO BORRA UN RIEGO NUEVO
    public void borrarRiego(String id_estacion, String id_peticion) throws SQLException{
        String consulta = "DELETE FROM riegos_en_curso WHERE id_estacion = ? AND id_peticion = ?";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, id_estacion);
            ps.setString(2, id_peticion);
            ps.executeUpdate();
        }
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //TABLA operarios (CENTRAL Y WS NO SON OPERARIOS: QUIEN LLAMA YA LOS HA DESCARTADO)

    //ALTA DEL OPERARIO CON SU PRIMERA PETICION Y, SI SE CONOCE SU IP, SE GUARDA (PUEDE CAMBIAR DE PC)
    //TRUE: ES UN OPERARIO NUEVO
    //FALSE: YA ESTABA DADO DE ALTA
    public boolean registrarOperario(String id, String ip) throws SQLException{
        boolean nuevo;
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("INSERT OR IGNORE INTO operarios (id) VALUES (?)");
            PreparedStatement ps2 = conn.prepareStatement("UPDATE operarios SET ip = ? WHERE id = ?")){
            ps.setString(1, id);
            nuevo = ps.executeUpdate() > 0;
            if(ip != null){
                ps2.setString(1, ip);
                ps2.setString(2, id);
                ps2.executeUpdate();
            }
        }
        return nuevo;
    }

    //ULTIMO MENSAJE QUE CENTRAL LE HA ENVIADO AL OPERARIO (PASO, AUTORIZADO, DENEGADO O RESUMEN) Y CUANDO
    public void mensajeOperario(String id, String mensaje) throws SQLException{
        String consulta = "UPDATE operarios SET ultimo_mensaje = ?, ultima_actividad = ? WHERE id = ?";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, mensaje);
            ps.setString(2, EsquemaBD.ahora());
            ps.setString(3, id);
            ps.executeUpdate();
        }
    }

    //ESTACION QUE LE ESTA REGANDO AHORA AL OPERARIO (NULL: NINGUNA)
    public void estacionOperario(String id, String id_estacion) throws SQLException{
        String consulta = "UPDATE operarios SET id_estacion = ? WHERE id = ?";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, id_estacion);
            ps.setString(2, id);
            ps.executeUpdate();
        }
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //TABLA claves: LA CLAVE AES DE CADA ESTACION (LA ESCRIBE CENTRAL; API_Central SOLO DICE SI EXISTE, NUNCA LA LEE)

    //LA CLAVE DE UNA ESTACION, O NULL SI TODAVIA NO TIENE
    public String clave(String id) throws SQLException{
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("SELECT clave FROM claves WHERE id_estacion = ?")){
            ps.setString(1, id);
            try(ResultSet rs = ps.executeQuery()){
                if(rs.next()){
                    return rs.getString(1);
                }
                return null;
            }
        }
    }

    //BORRA LA CLAVE DE UNA ESTACION (REVOCACION): LA SIGUIENTE VEZ QUE SE AUTENTIQUE SE LE GENERA UNA NUEVA
    public void borrarClave(String id) throws SQLException{
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement("DELETE FROM claves WHERE id_estacion = ?")){
            ps.setString(1, id);
            ps.executeUpdate();
        }
    }

    //GUARDA LA CLAVE DE UNA ESTACION (SI YA TENIA, LA SUSTITUYE)
    public void guardarClave(String id, String clave) throws SQLException{
        String consulta = "INSERT INTO claves (id_estacion, clave, creada) VALUES (?, ?, ?) "
                        + "ON CONFLICT(id_estacion) DO UPDATE SET clave = excluded.clave, creada = excluded.creada";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, id);
            ps.setString(2, clave);
            ps.setString(3, EsquemaBD.ahora());
            ps.executeUpdate();
        }
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //TABLA clima: LA ESCRIBE API_Central CON LO QUE LE ENVIA WM_W. CENTRAL SOLO LA LEE (CADA SEGUNDO, DESDE Hilo_Clima)

    //EL CLIMA DE UNA ESTACION QUE LE IMPORTA A CENTRAL: SI HAY ALERTA, POR QUE Y EN QUE CIUDAD
    public static class Clima{
        public boolean alerta;
        public String motivo;   //BAJO_CERO O LLUVIA (NULL SIN ALERTA)
        public String ciudad;

        public Clima(boolean alerta, String motivo, String ciudad){
            this.alerta = alerta;
            this.motivo = motivo;
            this.ciudad = ciudad;
        }
    }

    //ID_ESTACION -> SU CLIMA. UNA ESTACION SIN FILA EN clima NO TIENE ALERTA
    //(PUEDE HABER FILAS DE ESTACIONES QUE TODAVIA NO SE HAN DADO DE ALTA: WM_W YA VIGILA SU CIUDAD)
    public Map<String, Clima> leerClima() throws SQLException{
        Map<String, Clima> clima = new HashMap<>();
        String consulta = "SELECT id_estacion, alerta, motivo_alerta, ciudad FROM clima";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta);
            ResultSet rs = ps.executeQuery()){
            while(rs.next()){
                clima.put(rs.getString("id_estacion"),
                          new Clima(rs.getInt("alerta") == 1, rs.getString("motivo_alerta"), rs.getString("ciudad")));
            }
        }
        return clima;
    }

    //ESTADO DE WM_W Y DE OPENWEATHER, QUE ESCRIBE API_Central EN LA TABLA sistema CON LO QUE LE ENVIA WM_W:
    //  wm_w_latido: SU COLUMNA actualizado ES LA ULTIMA VEZ QUE WM_W ENVIO ALGO (CADA 4 SEGUNDOS SI ESTA VIVO)
    //  openweather: "OK" O EL TEXTO DEL ERROR CON EL QUE WM_W NO PUEDE CONSULTAR EL CLIMA
    public static class EstadoClima{
        public String latido_wmw;     //NULL SI WM_W NUNCA HA ENVIADO NADA
        public String openweather;    //NULL SI NO SE SABE
    }

    public EstadoClima leerEstadoClima() throws SQLException{
        EstadoClima estado = new EstadoClima();
        String consulta = "SELECT clave, valor, actualizado FROM sistema WHERE clave IN ('wm_w_latido', 'openweather')";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta);
            ResultSet rs = ps.executeQuery()){
            while(rs.next()){
                if(rs.getString("clave").equals("wm_w_latido")){
                    estado.latido_wmw = rs.getString("actualizado");
                }else{
                    estado.openweather = rs.getString("valor");
                }
            }
        }
        return estado;
    }

    //------------------------------------------------------------------------------------------------------------------------------------
    //TABLA sistema: central_arranque (AL ARRANCAR) Y central_latido (CADA 2 SEGUNDOS)
    //API_Central MIRA LA COLUMNA actualizado PARA SABER SI CENTRAL SIGUE VIVA
    public void guardarSistema(String clave, String valor) throws SQLException{
        String consulta = "INSERT INTO sistema (clave, valor, actualizado) VALUES (?, ?, ?) "
                        + "ON CONFLICT(clave) DO UPDATE SET valor = excluded.valor, actualizado = excluded.actualizado";
        try(Connection conn = conectar();
            PreparedStatement ps = conn.prepareStatement(consulta)){
            ps.setString(1, clave);
            ps.setString(2, valor);
            ps.setString(3, EsquemaBD.ahora());
            ps.executeUpdate();
        }
    }
}
