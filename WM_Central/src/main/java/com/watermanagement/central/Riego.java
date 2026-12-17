package com.watermanagement.central;

import com.watermanagement.central.db.EsquemaBD;

//RIEGO DE UNA ESTACION, VISTO DESDE CENTRAL: LO QUE HACE FALTA PARA CONTESTAR AL OPERARIO, Y PARA LA TABLA riegos_en_curso (QUE ENSEÑA EL FRONT)
public class Riego {
    public String idPeticion;
    public String idOperario;
    public int duracion;        //SEGUNDOS PEDIDOS (0 SI SE HA RECONSTRUIDO A PARTIR DE LOS DATOS)
    public long horaOrden;      //CUANDO SE ENVIO INICIAR: SI PASAN 5 SEGUNDOS SIN INICIADO, SE DENIEGA
    public boolean confirmado;  //FALSE HASTA QUE LLEGA INICIADO (O EL PRIMER DATOS)
    public double caudal;       //L/MIN DEL ULTIMO DATOS
    public double volumen;      //LITROS ACUMULADOS DEL ULTIMO DATOS
    public String inicio;       //CUANDO SE RESERVO (O SE RECONSTRUYO), EN EL FORMATO DE LA BD: COLUMNA inicio DE riegos_en_curso

    public Riego(String idPeticion, String idOperario, int duracion){
        this.idPeticion = idPeticion;
        this.idOperario = idOperario;
        this.duracion = duracion;
        this.horaOrden = System.currentTimeMillis();
        this.confirmado = false;
        this.caudal = 0;
        this.volumen = 0;
        this.inicio = EsquemaBD.ahora();
    }
}
