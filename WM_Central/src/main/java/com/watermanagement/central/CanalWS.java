package com.watermanagement.central;

import java.security.GeneralSecurityException;
import java.sql.SQLException;

import com.watermanagement.central.db.DatabaseManager;
import com.watermanagement.central.kafka.ProductorKafka;
import com.watermanagement.central.seguridad.Cifrado;

//CANAL CIFRADO ENTRE CENTRAL Y LOS ENGINES POR KAFKA (ordenes-ws HACIA EL ENGINE, telemetria-ws DESDE EL ENGINE)
//CADA ESTACION TIENE SU CLAVE AES (TABLA claves): CENTRAL CIFRA Y DESCIFRA CON LA DE ESA ESTACION
//ES static COMO Auditoria: LO USAN TODOS LOS HILOS DE CENTRAL QUE DAN ORDENES (KAFKA, SOCKETS, MENU, CLIMA, ALTAS Y BAJAS)
public class CanalWS{

    private static ProductorKafka productor;
    private static DatabaseManager dbmg;

    //SE LLAMA AL PRINCIPIO DEL main, AL CREAR EL PRODUCTOR
    public static void iniciar(ProductorKafka p, DatabaseManager d){
        productor = p;
        dbmg = d;
    }

    //LA CLAVE DE LA ESTACION: LA QUE ENTREGO AL AUTENTICARSE, O LA DE LA BD SI CENTRAL SE HA REINICIADO Y SU MONITOR
    //TODAVIA NO HA VUELTO A AUTENTICARSE (ASI CENTRAL ENTIENDE LOS FIN QUE LLEGARON MIENTRAS ESTABA CAIDA)
    //NULL SI LA ESTACION NO TIENE CLAVE (NUNCA SE HA AUTENTICADO, O SE LA HAN REVOCADO)
    public static String clave(Estacion e){
        String clave = e.clave;
        if(clave == null){
            try{
                clave = dbmg.clave(e.idEstacion);
                e.clave = clave;
            }catch(SQLException ex){
                System.err.println("NO SE PUEDE LEER LA CLAVE AES DE " + e.idEstacion + " DE LA BBDD: " + ex.getMessage());
            }
        }
        return clave;
    }

    //ENVIA UNA ORDEN CIFRADA AL ENGINE DE LA ESTACION POR ordenes-ws (CLAVE DEL MENSAJE: EL ID, EN CLARO)
    //FALSE SI NO SE HA PODIDO: SIN CLAVE, ERROR DE CIFRADO O KAFKA NO RESPONDE
    public static boolean enviar(Estacion e, String mensaje){
        String clave = clave(e);
        if(clave == null){
            System.out.println("NO SE PUEDE ENVIAR " + mensaje.split("#")[0] + " A " + e.idEstacion + ": LA ESTACION NO TIENE CLAVE AES");
            return false;
        }
        try{
            return productor.enviar("ordenes-ws", e.idEstacion, Cifrado.cifrar(mensaje, clave, e.idEstacion));
        }catch(GeneralSecurityException ex){
            System.err.println("NO SE HA PODIDO CIFRAR EL MENSAJE PARA " + e.idEstacion + ": " + ex.getMessage());
            return false;
        }
    }

    //DESCIFRA UN MENSAJE DE telemetria-ws DE LA ESTACION. LANZA GeneralSecurityException SI NO SE ENTIENDE
    //SI LA CLAVE SE ACABA DE REVOCAR, TAMBIEN SE PRUEBA LA ANTERIOR: EL FIN DEL RIEGO PARADO Y EL REVOCADA DEL ENGINE
    //SALEN CIFRADOS CON ELLA (EL ENGINE NO TIENE OTRA)
    public static String descifrar(Estacion e, String valor) throws GeneralSecurityException{
        String clave = clave(e);
        String anterior = e.claveAnterior;
        GeneralSecurityException error = new GeneralSecurityException("LA ESTACION NO TIENE CLAVE AES");

        if(clave != null){
            try{
                return Cifrado.descifrar(valor, clave, e.idEstacion);
            }catch(GeneralSecurityException ex){
                error = ex;
            }
        }
        if(anterior != null){
            return Cifrado.descifrar(valor, anterior, e.idEstacion);
        }
        throw error;
    }

    //REVOCAR LA CLAVE DE UNA ESTACION: SE BORRA DE LA BD Y DE MEMORIA (YA NO SE CIFRA NADA CON ELLA)
    //SE GUARDA APARTE SOLO PARA ENTENDER LO QUE EL ENGINE ENVIE HASTA CONFIRMAR LA REVOCACION
    public static void revocar(Estacion e) throws SQLException{
        e.claveAnterior = clave(e);
        e.clave = null;
        dbmg.borrarClave(e.idEstacion);
    }
}
