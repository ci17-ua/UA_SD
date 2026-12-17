package com.watermanagement.ws.engine;

//HILO QUE SOLO EXISTE MIENTRAS SE RIEGA: CADA SEGUNDO LLAMA A WM_WS_E.segundoDeRiego()
//(CALCULA EL CAUDAL Y EL VOLUMEN, ENVIA DATOS Y GUARDA EL FICHERO)
//TERMINA CUANDO ESE RIEGO YA NO ES EL ACTUAL: HA LLEGADO AL TIEMPO O LO HAN PARADO (CENTRAL, EL MENU, UNA AVERIA...)
//
//CADA SEGUNDO SE CUENTA DESDE EL INICIO DEL RIEGO, NO DESDE EL FINAL DEL ANTERIOR: ENVIAR LOS DATOS A KAFKA EN AWS TARDA
//UNOS 100 ms, Y CON UN sleep(1000) DETRAS DE CADA ENVIO, UN RIEGO DE 120 SEGUNDOS DURABA 132 SEGUNDOS REALES
//SI UN ENVIO TARDA MAS DE UN SEGUNDO (KAFKA LENTO O CAIDO UN RATO), NO SE RECUPERA EL TIEMPO PERDIDO DE GOLPE
//(SALDRIAN VARIOS DATOS SEGUIDOS): SE SIGUE CONTANDO DESDE ESE MOMENTO
public class Hilo_Riego extends Thread{

    public static final long UN_SEGUNDO = 1_000_000_000L;   //EN NANOSEGUNDOS

    public Riego riego;

    public Hilo_Riego(Riego riego){
        this.riego = riego;
    }

    public void run(){
        //nanoTime Y NO currentTimeMillis: NO CAMBIA SI SE AJUSTA EL RELOJ DEL PC EN MITAD DEL RIEGO
        long siguiente = System.nanoTime() + UN_SEGUNDO;
        long espera;
        try{
            do{
                espera = siguiente - System.nanoTime();
                if(espera > 0){
                    Thread.sleep(espera / 1_000_000, (int) (espera % 1_000_000));
                }else if(espera < -UN_SEGUNDO){
                    //VA MAS DE UN SEGUNDO TARDE: SE EMPIEZA A CONTAR DE NUEVO DESDE AHORA
                    siguiente = System.nanoTime();
                }
                siguiente = siguiente + UN_SEGUNDO;
            }while(WM_WS_E.segundoDeRiego(riego));
        }catch(InterruptedException e){
            return;
        }
    }
}
