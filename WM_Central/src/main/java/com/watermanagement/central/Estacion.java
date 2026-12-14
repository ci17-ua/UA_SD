
package com.watermanagement.central;

import com.watermanagement.central.db.EsquemaBD;

//ESTACION VISTA DESDE CENTRAL: SU ESTADO, SUS CUATRO INDICADORES Y SU RIEGO
//LA COMPARTEN TODOS LOS HILOS DE CENTRAL (UN Hilo_Central POR MONITOR, EL DE KAFKA, EL DEL LATIDO, EL MENU Y EL PANEL WEB):
//POR ESO TODOS LOS METODOS QUE LEEN O CAMBIAN SU ESTADO SON synchronized
//
//EL ESTADO ES EL ESTADO REAL (EL COLOR DEL FRONT). LOS INDICADORES SON INDEPENDIENTES Y EXPLICAN EL MOTIVO:
//  - bloqueada:       BLOQUEADA DESDE CENTRAL (MENU O PANEL)
//  - alertaClima:     PARADA POR UNA ALERTA DE CLIMA DE WM_W (CAPA 3)
//  - clavesRevocadas: CENTRAL LE HA REVOCADO LAS CLAVES Y ESPERA QUE SE VUELVA A AUTENTICAR (CAPA 8)
//  - errorCifrado:    CENTRAL NO ENTIENDE SUS MENSAJES (CAPA 7). NO CAMBIA EL ESTADO
//CON CUALQUIERA DE LOS TRES PRIMEROS ACTIVO, LA ESTACION ESTA FUERA DE SERVICIO (fueraDeServicio())
//TODO SE GUARDA EN LA BD CON DatabaseManager.guardarEstacion
public class Estacion{

    public final String idEstacion;
    public final String ubicacion;
    public EstadoWS estado;
    public boolean bloqueada;
    public boolean alertaClima;
    public boolean clavesRevocadas;
    public boolean errorCifrado;
    public String ip;              //IP DESDE LA QUE SE AUTENTICO SU MONITOR POR ULTIMA VEZ (NULL SI NUNCA)
    public Riego riegoActual;
    public double litrosTotales;   //AGUA SUMINISTRADA EN LOS RIEGOS TERMINADOS (SE GUARDA EN LA BD: SOBREVIVE A LOS REINICIOS)

    //ESTACION SIN INDICADORES Y DESCONECTADA: LA DE UN ALTA NUEVA. AL CARGARLAS DE LA BD, DatabaseManager RELLENA LO DEMAS
    public Estacion(String idEstacion, String ubicacion){
        this.idEstacion = idEstacion;
        this.ubicacion = ubicacion;
        this.estado = EstadoWS.DESCONECTADA;
        this.bloqueada = false;
        this.alertaClima = false;
        this.clavesRevocadas = false;
        this.errorCifrado = false;
        this.ip = null;
        this.riegoActual = null;
        this.litrosTotales = 0;
    }

    //TRUE SI ALGUN MOTIVO LA DEJA FUERA DE SERVICIO (BLOQUEO, CLIMA O CLAVES REVOCADAS)
    //AL AUTENTICARSE, AL RESOLVER UNA FUGA O AL TERMINAR UN RIEGO, PASA A FUERA_DE_SERVICIO EN VEZ DE A DISPONIBLE
    public synchronized boolean fueraDeServicio(){
        return bloqueada || alertaClima || clavesRevocadas;
    }

    //ESTADO AL QUE VUELVE CUANDO NO ESTA REGANDO NI EN FUGA
    private EstadoWS estadoLibre(){
        if(fueraDeServicio()){
            return EstadoWS.FUERA_DE_SERVICIO;
        }
        return EstadoWS.DISPONIBLE;
    }

    //AUTENTICAR: SI LA ESTACION NO ESTA YA CONECTADA, LA CONECTA (DISPONIBLE, O FUERA_DE_SERVICIO SI HAY ALGUN MOTIVO)
    //COMPRUEBA Y CAMBIA EL ESTADO A LA VEZ, ASI DOS MONITORS CON EL MISMO ID NO PUEDEN CONECTARSE A LA VEZ
    //ip: LA DEL MONITOR QUE SE ACABA DE AUTENTICAR
    //TRUE: AUTENTICACION CORRECTA
    //FALSE: YA HABIA UNA ESTACION CON ESE ID CONECTADA
    public synchronized boolean autenticar(String ip){
        if(estado != EstadoWS.DESCONECTADA){
            return false;
        }
        this.ip = ip;
        estado = estadoLibre();
        return true;
    }

    //SE HA CORTADO LA CONEXION CON SU MONITOR
    public synchronized void desconectar(){
        estado = EstadoWS.DESCONECTADA;
    }

    //VIDA CON KO: LA ESTACION PASA A FUGA
    //TRUE: HA PASADO A FUGA AHORA
    //FALSE: YA ESTABA EN FUGA
    public synchronized boolean marcarFuga(){
        if(estado == EstadoWS.FUGA){
            return false;
        }
        estado = EstadoWS.FUGA;
        return true;
    }

    //VIDA CON OK DESPUES DE UNA FUGA: VUELVE A DISPONIBLE (O A FUERA_DE_SERVICIO SI HAY ALGUN MOTIVO)
    //TRUE: SE HA RESUELTO LA FUGA
    //FALSE: NO HABIA FUGA QUE RESOLVER
    public synchronized boolean fugaResuelta(){
        if(estado != EstadoWS.FUGA){
            return false;
        }
        estado = estadoLibre();
        return true;
    }

    public synchronized EstadoWS getEstado(){
        return estado;
    }

    public synchronized boolean estaBloqueada(){
        return bloqueada;
    }

    public synchronized Riego getRiego(){
        return riegoActual;
    }

    //FIN: SUMA AL TOTAL DE LA ESTACION LOS LITROS DE UN RIEGO TERMINADO
    public synchronized void sumarLitros(double litros){
        litrosTotales = litrosTotales + litros;
    }

    public synchronized double getLitrosTotales(){
        return litrosTotales;
    }

    public synchronized String getIp(){
        return ip;
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //ORDENES DE CENTRAL (MENU Y PANEL WEB): BLOQUEAR Y ACTIVAR

    //BLOQUEAR: LA ESTACION QUEDA FUERA DE SERVICIO
    //SI ESTABA DISPONIBLE O REGANDO PASA A FUERA_DE_SERVICIO EN EL ACTO. EL RIEGO LO PARA EL ENGINE AL RECIBIR BLOQUEAR,
    //Y SU FIN YA NO LA DEVUELVE A DISPONIBLE (terminarRiego SOLO CAMBIA EL ESTADO SI ESTABA REGANDO)
    //SI ESTA EN FUGA O DESCONECTADA SE QUEDA COMO ESTA: PASA A FUERA_DE_SERVICIO AL RESOLVERSE LA FUGA O AL AUTENTICARSE
    //TRUE: SE HA BLOQUEADO
    //FALSE: YA ESTABA BLOQUEADA
    public synchronized boolean bloquear(){
        if(bloqueada){
            return false;
        }
        bloqueada = true;
        if(estado == EstadoWS.DISPONIBLE || estado == EstadoWS.REGANDO){
            estado = EstadoWS.FUERA_DE_SERVICIO;
        }
        return true;
    }

    //ACTIVAR: QUITA EL BLOQUEO. SI ESTABA FUERA_DE_SERVICIO VUELVE A DISPONIBLE, SALVO QUE SIGA HABIENDO OTRO MOTIVO (CLIMA O CLAVES)
    //SI ESTA EN FUGA O DESCONECTADA SE QUEDA COMO ESTA: CAMBIA AL RESOLVERSE LA FUGA O AL AUTENTICARSE
    //TRUE: SE HA ACTIVADO
    //FALSE: NO ESTABA BLOQUEADA
    public synchronized boolean activar(){
        if(!bloqueada){
            return false;
        }
        bloqueada = false;
        if(estado == EstadoWS.FUERA_DE_SERVICIO){
            estado = estadoLibre();
        }
        return true;
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //RIEGOS. EL ESTADO DE RIEGO (REGANDO) LO DECIDE EL ENGINE: SOLO CAMBIA CON INICIADO, DATOS Y FIN

    //PETICION: RESERVA LA ESTACION PARA UN RIEGO SI ESTA LIBRE (DISPONIBLE Y SIN OTRO RIEGO)
    //COMPRUEBA Y RESERVA A LA VEZ, ASI DOS PETICIONES NO PUEDEN QUEDARSE CON LA MISMA ESTACION
    //NULL: RESERVADA
    //TEXTO: EL MOTIVO POR EL QUE NO SE PUEDE REGAR (VA EN EL DENEGADO)
    public synchronized String reservar(Riego riego){
        switch(estado){
            case DESCONECTADA:
                return "ESTACION_DESCONECTADA";
            case FUGA:
                return "ESTACION_AVERIADA";
            case FUERA_DE_SERVICIO:
                return "ESTACION_FUERA_DE_SERVICIO";
            case REGANDO:
                return "ESTACION_OCUPADA";
            default:
                break;
        }
        if(riegoActual != null){
            return "ESTACION_OCUPADA";
        }
        riegoActual = riego;
        return null;
    }

    //INICIADO: EL RIEGO RESERVADO HA EMPEZADO
    //DEVUELVE EL RIEGO, O NULL SI ESA PETICION NO ERA LA RESERVADA (POR EJEMPLO, YA SE HABIA DENEGADO POR TARDAR)
    public synchronized Riego confirmarRiego(String idPeticion){
        if(riegoActual == null || riegoActual.confirmado || !riegoActual.idPeticion.equals(idPeticion)){
            return null;
        }
        riegoActual.confirmado = true;
        riegoActual.inicio = EsquemaBD.ahora();
        if(estado == EstadoWS.DISPONIBLE){
            estado = EstadoWS.REGANDO;
        }
        return riegoActual;
    }

    //DATOS: GUARDA EL CAUDAL Y EL VOLUMEN DEL RIEGO
    //SI CENTRAL NO CONOCIA EL RIEGO (SE HA REINICIADO EN MITAD), LO RECONSTRUYE CON LOS DATOS: POR ESO DATOS LLEVA PETICION Y OPERARIO
    //SOLO PASA A REGANDO SI ESTABA DISPONIBLE: UNA ESTACION DESCONECTADA SIGUE DESCONECTADA HASTA QUE SE AUTENTIQUE SU MONITOR
    //DEVUELVE TRUE SI HA CAMBIADO EL ESTADO (HAY QUE GUARDARLO)
    public synchronized boolean actualizarTelemetria(String idPeticion, String idOperario, double caudal, double volumen){
        if(riegoActual == null){
            riegoActual = new Riego(idPeticion, idOperario, 0);
        }else if(!riegoActual.idPeticion.equals(idPeticion)){
            //DATOS DE OTRO RIEGO: SE IGNORAN
            return false;
        }
        riegoActual.confirmado = true;
        riegoActual.caudal = caudal;
        riegoActual.volumen = volumen;
        if(estado == EstadoWS.DISPONIBLE){
            estado = EstadoWS.REGANDO;
            return true;
        }
        return false;
    }

    //FIN O RECHAZADO: QUITA EL RIEGO SI ES ESA PETICION (UN FIN ANTIGUO NO BORRA UN RIEGO NUEVO)
    //SOLO SI ESTABA REGANDO VUELVE A DISPONIBLE (O A FUERA_DE_SERVICIO SI HAY ALGUN MOTIVO). LA FUGA LA DECIDE EL MONITOR
    //DEVUELVE EL RIEGO QUITADO, O NULL SI NO ERA EL DE ESTA ESTACION
    public synchronized Riego terminarRiego(String idPeticion){
        if(riegoActual == null || !riegoActual.idPeticion.equals(idPeticion)){
            return null;
        }
        Riego riego = riegoActual;
        riegoActual = null;
        if(estado == EstadoWS.REGANDO){
            estado = estadoLibre();
        }
        return riego;
    }

    //RESERVA QUE LLEVA MAS DE max_ms SIN INICIADO: SE QUITA Y SE DEVUELVE PARA DENEGARLA (NULL SI NO HAY NINGUNA)
    public synchronized Riego reservaCaducada(long max_ms){
        if(riegoActual == null || riegoActual.confirmado){
            return null;
        }
        if(System.currentTimeMillis() - riegoActual.horaOrden <= max_ms){
            return null;
        }
        Riego riego = riegoActual;
        riegoActual = null;
        return riego;
    }
}
