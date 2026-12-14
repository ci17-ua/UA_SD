package com.watermanagement.weather;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

//LAS CIUDADES DONDE ESTA CADA ESTACION, EN UN FICHERO DE TEXTO (config/ciudades.txt):
//  # COMENTARIO
//  WS-01=Alicante,ES
//  WS-02=Yakutsk,RU
//SE PUEDEN CAMBIAR SIN REINICIAR NADA DE DOS FORMAS:
//  - DESDE EL MENU DE WM_W (QUE TAMBIEN GUARDA EL FICHERO)
//  - EDITANDO EL FICHERO: EN CADA CONSULTA SE MIRA SI HA CAMBIADO Y, SI ES ASI, SE VUELVE A LEER
//TODOS LOS METODOS SON synchronized: EL MENU Y EL HILO QUE CONSULTA EL CLIMA LOS USAN A LA VEZ
public class Ciudades{

    public Path fichero;
    public Map<String, String> ciudades = new TreeMap<>();   //ID_ESTACION -> CIUDAD, ORDENADAS POR ID
    public long modificado = -1;                              //FECHA DEL FICHERO LA ULTIMA VEZ QUE SE LEYO

    public Ciudades(String ruta){
        this.fichero = Paths.get(ruta);
    }

    //UNA COPIA DE LAS CIUDADES ACTUALES (EL HILO DEL CLIMA TRABAJA CON LA COPIA SIN BLOQUEAR AL MENU)
    public synchronized Map<String, String> copia(){
        return new TreeMap<>(ciudades);
    }

    //SI EL FICHERO HA CAMBIADO DESDE LA ULTIMA LECTURA, LO VUELVE A LEER. DEVUELVE TRUE SI LO HA LEIDO
    public synchronized boolean recargarSiCambia(){
        try{
            long fecha = Files.exists(fichero) ? Files.getLastModifiedTime(fichero).toMillis() : 0;
            if(fecha == modificado){
                return false;
            }
            leer();
            modificado = fecha;
            return true;
        }catch(IOException e){
            System.err.println("NO SE PUEDE LEER " + fichero + ": " + e.getMessage());
            return false;
        }
    }

    public synchronized void leer() throws IOException{
        Map<String, String> nuevas = new TreeMap<>();
        if(Files.exists(fichero)){
            int numero = 0;
            for(String linea : Files.readAllLines(fichero, StandardCharsets.UTF_8)){
                numero++;
                linea = linea.trim();
                if(linea.isEmpty() || linea.startsWith("#")){
                    continue;
                }
                String[] partes = linea.split("=", 2);
                if(partes.length != 2 || partes[0].isBlank() || partes[1].isBlank()){
                    System.err.println(fichero + ", LINEA " + numero + " IGNORADA (FORMATO ID=Ciudad,PAIS): " + linea);
                    continue;
                }
                nuevas.put(partes[0].trim(), partes[1].trim());
            }
        }
        ciudades = nuevas;
    }

    //AÑADE O CAMBIA LA CIUDAD DE UNA ESTACION Y GUARDA EL FICHERO. DEVUELVE LA CIUDAD QUE TENIA (O NULL)
    public synchronized String poner(String id, String ciudad) throws IOException{
        String anterior = ciudades.put(id, ciudad);
        guardar();
        return anterior;
    }

    //QUITA UNA ESTACION Y GUARDA EL FICHERO. DEVUELVE SU CIUDAD (O NULL SI NO ESTABA)
    public synchronized String quitar(String id) throws IOException{
        String anterior = ciudades.remove(id);
        if(anterior != null){
            guardar();
        }
        return anterior;
    }

    //ESCRIBE EL FICHERO ENTERO. PRIMERO EN UNO TEMPORAL Y LUEGO SE RENOMBRA: SI WM_W SE CAE A MEDIAS, EL FICHERO NO QUEDA CORTADO
    public synchronized void guardar() throws IOException{
        if(fichero.getParent() != null){
            Files.createDirectories(fichero.getParent());
        }
        Path temporal = fichero.resolveSibling(fichero.getFileName() + ".tmp");
        try(PrintWriter salida = new PrintWriter(Files.newBufferedWriter(temporal, StandardCharsets.UTF_8))){
            salida.println("# CIUDAD DE CADA ESTACION (ID=Ciudad,PAIS). SE PUEDE EDITAR CON WM_W EN MARCHA");
            for(Map.Entry<String, String> e : ciudades.entrySet()){
                salida.println(e.getKey() + "=" + e.getValue());
            }
        }
        try{
            Files.move(temporal, fichero, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        }catch(AtomicMoveNotSupportedException e){
            Files.move(temporal, fichero, StandardCopyOption.REPLACE_EXISTING);
        }
        modificado = Files.getLastModifiedTime(fichero).toMillis();
    }
}
