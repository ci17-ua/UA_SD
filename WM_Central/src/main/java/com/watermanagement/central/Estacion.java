package com.watermanagement.central;

import com.watermanagement.central.db.EsquemaBD;

//ESTACION VISTA DESDE CENTRAL: SU ESTADO, SUS CUATRO INDICADORES Y SU RIEGO
//LA COMPARTEN TODOS LOS HILOS DE CENTRAL (UN Hilo_Central POR MONITOR, EL DE KAFKA, EL DEL LATIDO, EL DEL CLIMA, EL DE ALTAS Y BAJAS Y EL MENU):
//POR ESO TODOS LOS METODOS QUE LEEN O CAMBIAN SU ESTADO SON synchronized
//
//EL ESTADO ES EL ESTADO REAL (EL COLOR DEL FRONT). LOS INDICADORES SON INDEPENDIENTES Y EXPLICAN EL MOTIVO:
//  - bloqueada:       BLOQUEADA DESDE EL MENU DE CENTRAL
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
    public String motivoAlerta;    //BAJO_CERO O LLUVIA MIENTRAS HAY ALERTA DE CLIMA (LO LEE Hilo_Clima DE LA TABLA clima; NO SE GUARDA EN estaciones)
    public String ip;              //IP DESDE LA QUE SE AUTENTICO SU MONITOR POR ULTIMA VEZ (NULL SI NUNCA)
    public Riego riegoActual;
    public double litrosTotales;   //AGUA SUMINISTRADA EN LOS RIEGOS TERMINADOS (SE GUARDA EN LA BD: SOBREVIVE A LOS REINICIOS)
    public volatile boolean dadaDeBaja;   //LA HA DADO DE BAJA WM_Registry: SU Hilo_Central CORTA LA CONEXION EN EL SIGUIENTE VIDA
    public volatile String clave;         //CLAVE AES-256 EN BASE64 (NULL HASTA QUE SE AUTENTICA): LA DE LA TABLA claves
    public volatile String claveAnterior; //LA CLAVE REVOCADA: SOLO PARA DESCIFRAR LO QUE EL ENGINE ENVIE HASTA CONFIRMAR (FIN Y REVOCADA)

    //ESTACION SIN INDICADORES Y DESCONECTADA: LA DE UN ALTA NUEVA. AL CARGARLAS DE LA BD, DatabaseManager RELLENA LO DEMAS
    public Estacion(String idEstacion, String ubicacion){
        this.idEstacion = idEstacion;
        this.ubicacion = ubicacion;
        this.estado = EstadoWS.DESCONECTADA;
        this.bloqueada = false;
        this.alertaClima = false;
        this.clavesRevocadas = false;
        this.errorCifrado = false;
        this.motivoAlerta = null;
        this.ip = null;
        this.riegoActual = null;
        this.litrosTotales = 0;
        this.dadaDeBaja = false;
        this.clave = null;
        this.claveAnterior = null;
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
    //ORDENES DEL MENU DE CENTRAL: BLOQUEAR Y ACTIVAR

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
    //ALERTA DE CLIMA (LA DETECTA Hilo_Clima EN LA TABLA clima, QUE ESCRIBE API_Central CON LO QUE LE ENVIA WM_W)
    //ES INDEPENDIENTE DEL BLOQUEO: UNA ALERTA NO QUITA UN BLOQUEO NI UN BLOQUEO QUITA UNA ALERTA

    //EMPIEZA UNA ALERTA. SI ESTA DISPONIBLE PASA A FUERA_DE_SERVICIO EN EL ACTO
    //SI ESTA REGANDO NO CAMBIA: EL RIEGO TERMINA CON NORMALIDAD Y SU FIN LA DEJA FUERA_DE_SERVICIO (terminarRiego -> estadoLibre)
    //SI ESTA EN FUGA O DESCONECTADA SE QUEDA COMO ESTA: PASA A FUERA_DE_SERVICIO AL RESOLVERSE LA FUGA O AL AUTENTICARSE
    //TRUE: LA ALERTA ES NUEVA
    //FALSE: YA LA TENIA
    public synchronized boolean ponerAlertaClima(String motivo){
        motivoAlerta = motivo;
        if(alertaClima){
            return false;
        }
        alertaClima = true;
        if(estado == EstadoWS.DISPONIBLE){
            estado = EstadoWS.FUERA_DE_SERVICIO;
        }
        return true;
    }

    //TERMINA LA ALERTA. SI ESTABA FUERA_DE_SERVICIO VUELVE A DISPONIBLE, SALVO QUE SIGA HABIENDO OTRO MOTIVO (BLOQUEO O CLAVES)
    //TRUE: HABIA ALERTA Y SE HA QUITADO
    //FALSE: NO HABIA ALERTA
    public synchronized boolean quitarAlertaClima(){
        if(!alertaClima){
            return false;
        }
        alertaClima = false;
        motivoAlerta = null;
        if(estado == EstadoWS.FUERA_DE_SERVICIO){
            estado = estadoLibre();
        }
        return true;
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //REVOCACION DE CLAVES (CAPA 8). ES INDEPENDIENTE DEL BLOQUEO Y DEL CLIMA, COMO LOS DEMAS MOTIVOS

    //CENTRAL REVOCA LAS CLAVES: SI ESTA DISPONIBLE PASA A FUERA_DE_SERVICIO EN EL ACTO
    //SI ESTA REGANDO, EL ENGINE PARA EL RIEGO AL RECIBIR REVOCAR Y SU FIN LA DEJA FUERA_DE_SERVICIO
    //TRUE: REVOCADAS AHORA. FALSE: YA LO ESTABAN
    public synchronized boolean revocarClaves(){
        if(clavesRevocadas){
            return false;
        }
        clavesRevocadas = true;
        if(estado == EstadoWS.DISPONIBLE){
            estado = EstadoWS.FUERA_DE_SERVICIO;
        }
        return true;
    }

    //EL MONITOR SE HA VUELTO A AUTENTICAR Y LA ESTACION TIENE UNA CLAVE NUEVA: DEJA DE ESTAR REVOCADA
    //SI ESTABA FUERA_DE_SERVICIO VUELVE A DISPONIBLE, SALVO QUE SIGA HABIENDO OTRO MOTIVO (BLOQUEO O CLIMA)
    //TRUE: ESTABA REVOCADA
    public synchronized boolean claveNueva(){
        if(!clavesRevocadas){
            return false;
        }
        clavesRevocadas = false;
        if(estado == EstadoWS.FUERA_DE_SERVICIO){
            estado = estadoLibre();
        }
        return true;
    }

    public synchronized boolean tieneClavesRevocadas(){
        return clavesRevocadas;
    }

    //ERROR DE CIFRADO (CAPA 7): TRUE SI HA CAMBIADO (PARA AVISAR SOLO UNA VEZ)
    public synchronized boolean cambiarErrorCifrado(boolean error){
        if(errorCifrado == error){
            return false;
        }
        errorCifrado = error;
        return true;
    }

    public synchronized boolean tieneAlertaClima(){
        return alertaClima;
    }

    public synchronized String getMotivoAlerta(){
        return motivoAlerta;
    }

    //--------------------------------------------------------------------------------------------------------------------------------
    //RIEGOS. EL ESTADO DE RIEGO (REGANDO) LO DECIDE EL ENGINE: SOLO CAMBIA CON INICIADO, DATOS Y FIN

    //PETICION: RESERVA LA ESTACION PARA UN RIEGO SI ESTA LIBRE (DISPONIBLE Y SIN OTRO RIEGO)
    //COMPRUEBA Y RESERVA A LA VEZ, ASI DOS PETICIONES NO PUEDEN QUEDARSE CON LA MISMA ESTACION
    //NULL: RESERVADA
    //TEXTO: EL MOTIVO POR EL QUE NO SE PUEDE REGAR (VA EN EL DENEGADO)
    public synchronized String reservar(Riego riego){
        //CON LOS MENSAJES NO COMPRENSIBLES, LA ORDEN DE RIEGO NO LE LLEGARIA (O NO LA ENTENDERIA)
        if(errorCifrado && estado != EstadoWS.DESCONECTADA){
            return "MENSAJES_NO_COMPRENSIBLES";
        }
        switch(estado){
            case DESCONECTADA:
                return "ESTACION_DESCONECTADA";
            case FUGA:
                return "ESTACION_AVERIADA";
            case FUERA_DE_SERVICIO:
                //EL MOTIVO CONCRETO, PARA QUE EL OPERARIO SEPA POR QUE NO PUEDE REGAR
                if(bloqueada){
                    return "ESTACION_FUERA_DE_SERVICIO";
                }
                if(alertaClima){
                    return "ALERTA_DE_CLIMA";
                }
                if(clavesRevocadas){
                    return "CLAVES_REVOCADAS";
                }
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
