package com.watermanagement.ws.engine;

//HILO QUE CADA 2 SEGUNDOS ENVIA A CENTRAL LATIDO#ID_ESTACION, CIFRADO CON LA CLAVE DE LA ESTACION (telemetria-ws)
//NO LLEVA DATOS: SIRVE PARA QUE CENTRAL COMPRUEBE QUE ENTIENDE AL ENGINE AUNQUE NO HAYA NINGUN RIEGO
//SI LA CLAVE ESTA CAMBIADA EN UN EXTREMO, CENTRAL LO DETECTA EN EL SIGUIENTE LATIDO, Y AL RESTAURARLA, TAMBIEN
public class Hilo_Latido extends Thread{

    public static final long CADA_LATIDO = 2000;

    public void run(){
        while(true){
            //SIN CLAVE (REVOCADA) NO HAY LATIDO: SE VUELVE A ENVIAR EN CUANTO LLEGUE LA NUEVA
            if(WM_WS_E.claveEnUso() != null){
                WM_WS_E.enviarCentral("LATIDO#" + WM_WS_E.id_estacion);
            }
            try{
                Thread.sleep(CADA_LATIDO);
            }catch(InterruptedException e){
                return;
            }
        }
    }
}
