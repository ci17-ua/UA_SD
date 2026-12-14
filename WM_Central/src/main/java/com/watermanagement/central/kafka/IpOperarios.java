package com.watermanagement.central.kafka;

import java.util.*;
import java.util.concurrent.*;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;

//IP DE CADA OPERARIO, PARA LA BD Y LA AUDITORIA. EL FO NO LA ENVIA (SU FUNCIONALIDAD NO CAMBIA RESPECTO A LA RELEASE 1):
//SE LA PREGUNTA CENTRAL A KAFKA
//CADA FO LEE CON SU GRUPO fo-<ID>, Y KAFKA SABE DESDE QUE IP ESTA CONECTADO CADA MIEMBRO DE UN GRUPO
//ES LA IP TAL COMO LA VE EL SERVIDOR, IGUAL QUE LA DE LAS ESTACIONES (QUE SALE DEL SOCKET DEL MONITOR):
//DETRAS DE UN NAT SERA LA IP PUBLICA DE ESA RED, Y NO SE PUEDE FALSEAR DESDE EL FO
//SE GUARDA UN MINUTO POR OPERARIO, PARA NO PREGUNTAR A KAFKA EN CADA PETICION
public class IpOperarios{

    public static final long VALIDEZ = 60000;      //CUANTO SE REUTILIZA LA IP DE UN OPERARIO
    public static final long MAX_ESPERA = 2000;    //LO QUE SE ESPERA A KAFKA COMO MUCHO: SIN IP, LA PETICION SIGUE IGUAL

    public Admin admin;

    //OPERARIO -> {IP, HORA EN LA QUE SE PREGUNTO}
    public Map<String, String> ips;
    public Map<String, Long> horas;

    //CREAR EL Admin NO CONECTA TODAVIA: SI KAFKA NO ESTA, NO FALLA AQUI
    public IpOperarios(String servidor_kafka){
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, servidor_kafka);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) MAX_ESPERA);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) MAX_ESPERA);
        admin = Admin.create(props);
        ips = new ConcurrentHashMap<>();
        horas = new ConcurrentHashMap<>();
    }

    //LA IP DESDE LA QUE ESTA CONECTADO A KAFKA EL FO DE ESE OPERARIO, O NULL SI NO SE SABE
    //(EL FO YA NO ESTA CONECTADO, KAFKA NO RESPONDE A TIEMPO...). UN NULL NO IMPIDE EL RIEGO
    public String ip(String id_operario){
        Long hora = horas.get(id_operario);
        if(hora != null && System.currentTimeMillis() - hora < VALIDEZ){
            return ips.get(id_operario);
        }

        String grupo = "fo-" + id_operario;
        String ip = null;
        try{
            ConsumerGroupDescription descripcion = admin.describeConsumerGroups(List.of(grupo)).describedGroups().get(grupo)
                                                        .get(MAX_ESPERA, TimeUnit.MILLISECONDS);

            //UN FO POR OPERARIO: EL GRUPO TIENE UN SOLO MIEMBRO. host() DEVUELVE LA IP CON UNA BARRA DELANTE: /83.45.12.7
            for(MemberDescription miembro : descripcion.members()){
                ip = miembro.host();
                if(ip.startsWith("/")){
                    ip = ip.substring(1);
                }
                break;
            }
        }catch(ExecutionException | TimeoutException e){
            System.err.println("NO SE HA PODIDO AVERIGUAR LA IP DEL OPERARIO " + id_operario + ": " + e.toString());
        }catch(InterruptedException e){
            Thread.currentThread().interrupt();
        }

        //SOLO SE GUARDA SI SE HA CONSEGUIDO: SI NO, SE VUELVE A PREGUNTAR EN LA SIGUIENTE PETICION
        if(ip != null){
            ips.put(id_operario, ip);
            horas.put(id_operario, System.currentTimeMillis());
        }
        return ip;
    }
}
